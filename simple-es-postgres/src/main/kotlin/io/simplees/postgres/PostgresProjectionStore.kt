package io.simplees.postgres

import io.simplees.core.EventTypes
import io.simplees.core.Instrumentation
import io.simplees.core.RecordedEvent
import io.simplees.core.StreamId
import io.simplees.core.UnknownEventException
import io.simplees.core.defaultJsonMapper
import io.simplees.core.projection.Projection
import io.simplees.core.projection.ProjectionFailure
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionState
import io.simplees.core.projection.ProjectionStatus
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.projection.Rollout
import org.slf4j.LoggerFactory
import org.springframework.transaction.PlatformTransactionManager
import tools.jackson.module.kotlin.readValue
import java.sql.ResultSet
import java.time.Duration
import java.time.OffsetDateTime
import java.util.UUID
import javax.sql.DataSource

/**
 * Projection progress and work queue in PostgreSQL.
 *
 * Any number of application instances may work on the same projection. A stream is handled by one worker at a
 * time, in the transaction that also records its progress.
 */
class PostgresProjectionStore(
    dataSource: DataSource,
    private val eventTypes: EventTypes,
    schema: PostgresSchema = PostgresSchema(),
    transactionManager: PlatformTransactionManager? = null,
    private val instrumentation: Instrumentation = Instrumentation.NONE,
) : ProjectionStore {
    private val log = LoggerFactory.getLogger(javaClass)
    private val db = Database(dataSource, transactionManager, schema)
    private val metadataMapper = defaultJsonMapper()

    override fun register(projection: Projection) {
        if (find(projection.id)?.also { it.requireSameAs(projection) } != null) return
        // Writers that started earlier do not know this projection. Once they are done, backfill sees their events.
        db.withoutWriters(before = { lockName(projection.id.name) }) {
            if (find(projection.id)?.also { it.requireSameAs(projection) } != null) return@withoutWriters

            val handover = projection.options.rollout == Rollout.HANDOVER
            val state = when {
                liveVersion(projection.id.name) == null -> ProjectionState.LIVE
                handover -> ProjectionState.STANDBY
                else -> ProjectionState.BUILDING
            }
            db.statement(
                """
                INSERT INTO {projection} (name, version, aggregate_types, rollout, state, paused, start_position,
                                          backfilled_at)
                VALUES (:name, :version, :types, :rollout, :state, :paused,
                        ${if (handover) "nextval('{position_seq}')" else "NULL"}, ${if (handover) "now()" else "NULL"})
                """,
            ).param("name", projection.id.name).param("version", projection.id.version)
                .param("types", projection.aggregateTypes.toTypedArray())
                .param("rollout", projection.options.rollout.name).param("state", state.name)
                .param("paused", projection.options.startPaused).update()
        }
    }

    private fun Registered.requireSameAs(projection: Projection) =
        check(aggregateTypes == projection.aggregateTypes && rollout == projection.options.rollout) {
            "Projection $id was registered with other aggregate types or rollout; use a new version"
        }

    override fun processNext(projection: Projection): Boolean {
        var claimed: Claim? = null
        try {
            return db.transaction {
                val registered = lockForWork(projection.id) ?: return@transaction false
                val claim = claim(registered.key) ?: return@transaction false
                claimed = claim
                process(projection, registered, claim)
                true
            }
        } catch (e: UnknownEventException) {
            defer(projection, claimed ?: throw e, e)
            return true
        } catch (e: Throwable) {
            recordFailure(projection, claimed ?: throw e, e)
            return true
        }
    }

    /** Holding the projection's lock shared keeps its state from changing until this transaction ends. */
    private fun lockForWork(id: ProjectionId): Registered? {
        val key = checkNotNull(find(id)) { "Projection $id is not registered" }.key
        db.lockShared("projection:$key")
        return find(id)?.takeIf { !it.paused && it.state != ProjectionState.STANDBY && it.state != ProjectionState.RETIRED }
    }

    private fun claim(projectionKey: Int): Claim? {
        val (first, streamId) = db.statement(
            """
            SELECT task_id, stream_id, priority, enqueued_at FROM {projection_queue}
             WHERE projection_id = :projection AND available_at <= clock_timestamp()
             ORDER BY priority, available_at, task_id
             LIMIT 1 FOR UPDATE SKIP LOCKED
            """,
        ).param("projection", projectionKey)
            .query { rs, _ -> rs.toTask() to rs.uuid("stream_id") }.optional().orElse(null) ?: return null
        lockStream(projectionKey, streamId)

        // Tasks another worker has claimed are skipped: it is waiting for this stream's lock and will find nothing left.
        val tasks = db.statement(
            """
            SELECT task_id, priority, enqueued_at FROM {projection_queue}
             WHERE projection_id = :projection AND stream_id = :stream
               FOR UPDATE SKIP LOCKED
            """,
        ).param("projection", projectionKey).param("stream", streamId).query { rs, _ -> rs.toTask() }.list()
        val progress = db.statement(
            """
            SELECT version, generation FROM {projection_progress}
             WHERE projection_id = :projection AND stream_id = :stream
            """,
        ).param("projection", projectionKey).param("stream", streamId)
            .query { rs, _ -> Progress(rs.getLong("version"), rs.getInt("generation")) }.optional().orElse(null)
        return Claim(projectionKey, streamId, (tasks + first).distinct(), progress)
    }

    private fun process(projection: Projection, registered: Registered, claim: Claim) {
        val started = System.nanoTime()
        // Deleted before reading events: every task removed here has its events visible to the read below.
        db.statement("DELETE FROM {projection_queue} WHERE task_id IN (:tasks)").param("tasks", claim.taskIds).update()

        val batch = readBatch(registered, claim, projection.options.batchSize)
        val replaced = claim.progress != null && claim.progress.generation != batch.generation
        if (replaced) projection.reset(batch.stream)
        if (batch.events.isNotEmpty()) projection.handle(batch.stream, batch.events)

        val done = batch.lastVersion ?: if (replaced) 0 else claim.progress?.version ?: 0
        db.statement(
            """
            INSERT INTO {projection_progress} (projection_id, stream_id, version, generation)
            VALUES (:projection, :stream, :version, :generation)
            ON CONFLICT (projection_id, stream_id) DO UPDATE
               SET version = EXCLUDED.version, generation = EXCLUDED.generation,
                   failures = 0, failed_at = NULL, last_error = NULL
            """,
        ).param("projection", claim.projectionKey).param("stream", claim.streamId)
            .param("version", done).param("generation", batch.generation).update()
        if (batch.rows == projection.options.batchSize) enqueueRest(claim)
        instrumentation.projected(projection.id, batch.events.size, Duration.ofNanos(System.nanoTime() - started))
    }

    private fun readBatch(registered: Registered, claim: Claim, limit: Int): Batch {
        // One statement, so that the generation and the events belong together.
        var generation = 0
        lateinit var stream: StreamId
        val events = mutableListOf<RecordedEvent<Any>>()
        // Counted apart from the events, which do not include retired ones.
        var rows = 0
        var lastVersion: Long? = null
        db.statement(
            """
            SELECT s.aggregate_type, s.generation, e.*
              FROM {stream} s
              LEFT JOIN {event} e
                ON e.stream_id = s.stream_id
               AND e.version > CASE WHEN s.generation = :generation THEN :version ELSE 0 END
               AND e.position >= :start AND e.position < :end
             WHERE s.stream_id = :stream
             ORDER BY e.version
             LIMIT :limit
            """,
        ).param("generation", claim.progress?.generation ?: -1).param("version", claim.progress?.version ?: 0L)
            .param("start", registered.startPosition ?: 0L).param("end", registered.endPosition ?: Long.MAX_VALUE)
            .param("stream", claim.streamId).param("limit", limit)
            .query { rs: ResultSet ->
                stream = StreamId(rs.getString("aggregate_type"), claim.streamId)
                generation = rs.getInt("generation")
                if (rs.getObject("position") != null) {
                    rows++
                    lastVersion = rs.getLong("version")
                    rs.toRecordedEvent(stream, eventTypes, metadataMapper::readValue)?.let { events += it }
                }
            }
        return Batch(stream, generation, events, rows, lastVersion)
    }

    private fun defer(projection: Projection, claim: Claim, cause: UnknownEventException) {
        db.transaction { postpone(claim, projection.options.deferral) }
        log.warn("Projection {} leaves stream {} to a newer instance: {}", projection.id, claim.streamId, cause.message)
    }

    private fun postpone(claim: Claim, delay: Duration) {
        db.statement(
            """
            UPDATE {projection_queue}
               SET available_at = clock_timestamp() + :millis * interval '1 millisecond'
             WHERE task_id IN (:tasks)
            """,
        ).param("millis", delay.toMillis()).param("tasks", claim.taskIds).update()
    }

    private fun recordFailure(projection: Projection, claim: Claim, cause: Throwable) = db.transaction {
        lockStream(claim.projectionKey, claim.streamId)
        instrumentation.projectionFailed(projection.id, streamIdOf(claim.streamId)!!, cause)
        val attempts = db.statement(
            """
            INSERT INTO {projection_progress} AS p
                   (projection_id, stream_id, version, generation, failures, failed_at, last_error)
            SELECT :projection, stream_id, 0, generation, 1, now(), :error FROM {stream} WHERE stream_id = :stream
            ON CONFLICT (projection_id, stream_id) DO UPDATE
               SET failures = p.failures + 1, failed_at = now(), last_error = EXCLUDED.last_error
             WHERE p.version = :version AND p.generation = :generation
            RETURNING failures
            """,
        ).param("projection", claim.projectionKey).param("stream", claim.streamId)
            .param("error", cause.toString().replace("\u0000", "").take(MAX_ERROR_LENGTH))
            .param("version", claim.progress?.version ?: 0L).param("generation", claim.progress?.generation ?: 0)
            .query(Int::class.java).optional().orElse(null)

        val description = "Projection ${projection.id} failed on stream ${claim.streamId}"
        if (attempts == null) {
            log.info("{}, but another worker has handled it since", description, cause)
        } else if (attempts >= projection.options.maxAttempts) {
            db.statement("DELETE FROM {projection_queue} WHERE task_id IN (:tasks)").param("tasks", claim.taskIds).update()
            log.error("{} {} times; parked until its next event or a manual retry", description, attempts, cause)
        } else {
            val delay = projection.options.backoff(attempts)
            postpone(claim, delay)
            log.warn("{}; retrying in {}", description, delay, cause)
        }
    }

    override fun backfillNext(projection: Projection): Boolean = db.transaction {
        val row = db.statement(
            """
            SELECT projection_id, backfill_cursor FROM {projection}
             WHERE name = :name AND version = :version
               AND backfilled_at IS NULL AND NOT paused AND state <> 'RETIRED'
               FOR UPDATE SKIP LOCKED
            """,
        ).param("name", projection.id.name).param("version", projection.id.version)
            .query { rs, _ -> rs.getInt("projection_id") to rs.getObject("backfill_cursor", UUID::class.java) }
            .optional().orElse(null) ?: return@transaction false
        val (key, cursor) = row

        val waiting = db.statement(
            """
            SELECT count(*) FROM (SELECT 1 FROM {projection_queue}
                                   WHERE projection_id = :projection AND priority = ${Database.PRIORITY_BACKFILL}
                                   LIMIT :limit) q
            """,
        ).param("projection", key).param("limit", projection.options.backfillBatchSize)
            .query(Int::class.java).single()
        if (waiting >= projection.options.backfillBatchSize) return@transaction false

        val conditions = listOfNotNull(
            "stream_id > :cursor".takeIf { cursor != null },
            "aggregate_type IN (:types)".takeIf { projection.aggregateTypes != Projection.ALL_AGGREGATES },
            "TRUE",
        ).joinToString(" AND ")
        val streams = db.statement("SELECT stream_id FROM {stream} WHERE $conditions ORDER BY stream_id LIMIT :limit")
            .param("cursor", cursor).param("types", projection.aggregateTypes)
            .param("limit", projection.options.backfillBatchSize)
            .query(UUID::class.java).list().filterNotNull()

        if (streams.isEmpty()) {
            db.statement("UPDATE {projection} SET backfilled_at = clock_timestamp() WHERE projection_id = :projection")
                .param("projection", key).update()
            return@transaction false
        }
        db.template.batchUpdate(
            db.sql("INSERT INTO {projection_queue} (projection_id, stream_id, priority) VALUES (?, ?, ?)"),
            streams.map { arrayOf<Any>(key, it, Database.PRIORITY_BACKFILL) },
        )
        db.statement("UPDATE {projection} SET backfill_cursor = :cursor WHERE projection_id = :projection")
            .param("cursor", streams.last()).param("projection", key).update()
        true
    }

    override fun promoteIfReady(id: ProjectionId): Boolean {
        if (find(id)?.state != ProjectionState.BUILDING) return false
        return db.transaction {
            lockName(id.name)
            val candidate = require(id)
            val live = liveVersion(id.name)
            val ready = candidate.state == ProjectionState.BUILDING &&
                (live == null || live < id.version) && hasCaughtUp(candidate)
            if (ready) makeLive(candidate)
            ready
        }
    }

    /** Work that arrived after the backfill is ordinary traffic, which the live version is behind on just as much. */
    private fun hasCaughtUp(projection: Registered): Boolean = db.statement(
        """
        SELECT p.backfilled_at IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM {projection_queue} q
                            WHERE q.projection_id = p.projection_id AND q.enqueued_at <= p.backfilled_at)
           AND NOT EXISTS (SELECT 1 FROM {projection_progress} g
                            WHERE g.projection_id = p.projection_id AND g.failures > 0)
          FROM {projection} p
         WHERE p.projection_id = :projection
        """,
    ).param("projection", projection.key).query(Boolean::class.java).single()

    override fun promote(id: ProjectionId) = db.transaction {
        lockName(id.name)
        val candidate = require(id)
        check(candidate.rollout == Rollout.REBUILD) { "Projection $id takes over with handover()" }
        check(candidate.state != ProjectionState.RETIRED) { "Projection $id is retired" }
        check(candidate.state != ProjectionState.BUILDING || hasCaughtUp(candidate)) { "Projection $id has not caught up" }
        makeLive(candidate)
    }

    private fun makeLive(projection: Registered) {
        db.statement("UPDATE {projection} SET state = 'SUPERSEDED' WHERE name = :name AND state = 'LIVE'")
            .param("name", projection.id.name).update()
        setState(projection, ProjectionState.LIVE)
    }

    override fun handover(to: ProjectionId): Long = db.transaction {
        lockName(to.name)
        val next = require(to)
        check(next.state == ProjectionState.STANDBY) { "Projection $to is not waiting for a handover" }
        val previous = liveVersion(to.name)?.let { require(ProjectionId(to.name, it)) }
        // Waits for running handlers. Everything they have seen has a lower position than the marker.
        listOfNotNull(previous, next).sortedBy { it.key }.forEach { db.lock("projection:${it.key}") }
        val marker = db.statement("SELECT nextval('{position_seq}')").query(Long::class.java).single()
        if (previous != null) {
            db.statement("UPDATE {projection} SET state = 'SUPERSEDED', end_position = :marker WHERE projection_id = :key")
                .param("marker", marker).param("key", previous.key).update()
        }
        db.statement("UPDATE {projection} SET state = 'LIVE', start_position = :marker WHERE projection_id = :key")
            .param("marker", marker).param("key", next.key).update()
        marker
    }

    override fun retire(id: ProjectionId): Unit = db.withoutWriters(
        before = {
            lockName(id.name)
            // Before the writers: a running handler may still have to write, and must not find us in its way.
            db.lock("projection:${require(id).key}")
        },
    ) {
        val projection = require(id)
        check(projection.state != ProjectionState.LIVE) { "Projection $id is live; promote another version first" }
        setState(projection, ProjectionState.RETIRED)
        for (table in listOf("{projection_queue}", "{projection_progress}")) {
            db.statement("DELETE FROM $table WHERE projection_id = :key").param("key", projection.key).update()
        }
    }

    override fun pause(id: ProjectionId) = setPaused(id, true)

    override fun resume(id: ProjectionId) = setPaused(id, false)

    private fun setPaused(id: ProjectionId, paused: Boolean): Unit = db.transaction {
        val projection = require(id)
        db.lock("projection:${projection.key}")
        db.statement("UPDATE {projection} SET paused = :paused WHERE projection_id = :key")
            .param("paused", paused).param("key", projection.key).update()
    }

    override fun retryFailed(id: ProjectionId): Int = db.transaction {
        db.statement(
            """
            INSERT INTO {projection_queue} (projection_id, stream_id, priority)
            SELECT projection_id, stream_id, ${Database.PRIORITY_LIVE}
              FROM {projection_progress}
             WHERE projection_id = :key AND failures > 0
            """,
        ).param("key", require(id).key).update()
    }

    override fun failures(id: ProjectionId, after: UUID?, limit: Int): List<ProjectionFailure> {
        val condition = if (after == null) "" else "AND g.stream_id > :after"
        return db.statement(
            """
            SELECT s.aggregate_type, g.*,
                   NOT EXISTS (SELECT 1 FROM {projection_queue} q
                                WHERE q.projection_id = g.projection_id AND q.stream_id = g.stream_id) AS parked
              FROM {projection_progress} g
              JOIN {stream} s ON s.stream_id = g.stream_id
             WHERE g.projection_id = :key AND g.failures > 0 $condition
             ORDER BY g.stream_id
             LIMIT :limit
            """,
        ).param("key", require(id).key).param("after", after).param("limit", limit).query { rs, _ ->
            ProjectionFailure(
                stream = StreamId(rs.getString("aggregate_type"), rs.uuid("stream_id")),
                handledVersion = rs.getLong("version"),
                failures = rs.getInt("failures"),
                failedAt = rs.getObject("failed_at", OffsetDateTime::class.java).toInstant(),
                error = rs.getString("last_error"),
                parked = rs.getBoolean("parked"),
            )
        }.list()
    }

    override fun retry(id: ProjectionId, stream: StreamId) = change(id, stream) { projection ->
        requireFailed(projection, stream)
        enqueue(projection, stream)
    }

    override fun skip(id: ProjectionId, stream: StreamId, toVersion: Long) = change(id, stream) { projection ->
        requireFailed(projection, stream)
        val skipped = db.statement(
            """
            UPDATE {projection_progress} g
               SET version = :to, generation = s.generation, failures = 0, failed_at = NULL, last_error = NULL
              FROM {stream} s
             WHERE g.projection_id = :key AND g.stream_id = :stream AND s.stream_id = g.stream_id
               AND g.version < :to AND s.version >= :to
            """,
        ).param("to", toVersion).param("key", projection.key).param("stream", stream.id).update()
        require(skipped == 1) { "$stream has no unhandled event $toVersion" }
        enqueue(projection, stream)
    }

    override fun replay(id: ProjectionId, stream: StreamId) = change(id, stream) { projection ->
        requireReplayable(projection)
        require(streamIdOf(stream.id) == stream) { "Stream $stream does not exist" }
        db.statement("$RESTART AND stream_id = :stream").param("key", projection.key).param("stream", stream.id).update()
        enqueue(projection, stream)
    }

    override fun replayAll(id: ProjectionId): Unit = db.transaction {
        val projection = require(id)
        requireReplayable(projection)
        // Waits for running handlers, which would otherwise record progress afterwards.
        db.lock("projection:${projection.key}")
        db.statement(RESTART).param("key", projection.key).update()
        db.statement("UPDATE {projection} SET backfill_cursor = NULL, backfilled_at = NULL WHERE projection_id = :key")
            .param("key", projection.key).update()
    }

    /** Runs [block] while no worker is busy with [stream]. */
    private fun change(id: ProjectionId, stream: StreamId, block: (Registered) -> Unit): Unit = db.transaction {
        val projection = require(id)
        db.lockShared("projection:${projection.key}")
        lockStream(projection.key, stream.id)
        block(projection)
    }

    private fun requireFailed(projection: Registered, stream: StreamId) {
        val failed = db.statement(
            """
            SELECT count(*) FROM {projection_progress}
             WHERE projection_id = :key AND stream_id = :stream AND failures > 0
            """,
        ).param("key", projection.key).param("stream", stream.id).query(Int::class.java).single()
        require(failed == 1) { "Projection ${projection.id} has not failed on $stream" }
    }

    private fun requireReplayable(projection: Registered) {
        check(projection.rollout == Rollout.REBUILD) {
            "Projection ${projection.id} has side effects, which a replay would repeat"
        }
        check(projection.state != ProjectionState.RETIRED) { "Projection ${projection.id} is retired" }
    }

    private fun enqueue(projection: Registered, stream: StreamId) {
        db.statement(
            """
            INSERT INTO {projection_queue} (projection_id, stream_id, priority)
            VALUES (:key, :stream, ${Database.PRIORITY_LIVE})
            """,
        ).param("key", projection.key).param("stream", stream.id).update()
    }

    private fun streamIdOf(id: UUID): StreamId? =
        db.statement("SELECT aggregate_type FROM {stream} WHERE stream_id = :id").param("id", id)
            .query(String::class.java).optional().map { StreamId(it, id) }.orElse(null)

    override fun statuses(): List<ProjectionStatus> = db.statement(
        """
        SELECT p.*,
               (SELECT count(*) FROM {projection_queue} q WHERE q.projection_id = p.projection_id) AS pending,
               (SELECT count(*) FROM {projection_progress} g
                 WHERE g.projection_id = p.projection_id AND g.failures > 0) AS failed,
               (SELECT min(enqueued_at) FROM {projection_queue} q WHERE q.projection_id = p.projection_id) AS oldest
          FROM {projection} p
         ORDER BY p.name, p.version
        """,
    ).query { rs, _ ->
        val projection = rs.toRegistered()
        ProjectionStatus(
            id = projection.id,
            rollout = projection.rollout,
            state = projection.state,
            paused = projection.paused,
            backfilled = rs.getObject("backfilled_at") != null,
            pendingTasks = rs.getLong("pending"),
            failedStreams = rs.getLong("failed"),
            oldestPendingAt = rs.getObject("oldest", OffsetDateTime::class.java)?.toInstant(),
            startPosition = projection.startPosition,
            endPosition = projection.endPosition,
        )
    }.list()

    override fun liveVersion(name: String): Int? =
        db.statement("SELECT version FROM {projection} WHERE name = :name AND state = 'LIVE'")
            .param("name", name).query(Int::class.java).optional().orElse(null)

    private fun lockName(name: String) = db.lock("projection-name:$name")

    private fun lockStream(projectionKey: Int, streamId: UUID) = db.lock("projection:$projectionKey:$streamId")

    private fun setState(projection: Registered, state: ProjectionState) {
        db.statement("UPDATE {projection} SET state = :state WHERE projection_id = :key")
            .param("state", state.name).param("key", projection.key).update()
    }

    /** Keeps the original time, because a version is only promoted once everything queued by its backfill is done. */
    private fun enqueueRest(claim: Claim) {
        db.statement(
            """
            INSERT INTO {projection_queue} (projection_id, stream_id, priority, enqueued_at)
            VALUES (:key, :stream, :priority, :enqueuedAt)
            """,
        ).param("key", claim.projectionKey).param("stream", claim.streamId)
            .param("priority", claim.tasks.minOf { it.priority })
            .param("enqueuedAt", claim.tasks.minOf { it.enqueuedAt }).update()
    }

    private fun ResultSet.toTask() =
        Task(getLong("task_id"), getInt("priority"), getObject("enqueued_at", OffsetDateTime::class.java))

    private fun require(id: ProjectionId) = checkNotNull(find(id)) { "Projection $id is not registered" }

    private fun find(id: ProjectionId): Registered? =
        db.statement("SELECT * FROM {projection} WHERE name = :name AND version = :version")
            .param("name", id.name).param("version", id.version)
            .query { rs, _ -> rs.toRegistered() }.optional().orElse(null)

    private fun ResultSet.toRegistered() = Registered(
        key = getInt("projection_id"),
        id = ProjectionId(getString("name"), getInt("version")),
        aggregateTypes = (getArray("aggregate_types").array as Array<*>).mapTo(mutableSetOf()) { it as String },
        rollout = Rollout.valueOf(getString("rollout")),
        state = ProjectionState.valueOf(getString("state")),
        paused = getBoolean("paused"),
        startPosition = getObject("start_position") as Long?,
        endPosition = getObject("end_position") as Long?,
    )

    private data class Registered(
        val key: Int,
        val id: ProjectionId,
        val aggregateTypes: Set<String>,
        val rollout: Rollout,
        val state: ProjectionState,
        val paused: Boolean,
        val startPosition: Long?,
        val endPosition: Long?,
    )

    private data class Progress(val version: Long, val generation: Int)

    private data class Task(val id: Long, val priority: Int, val enqueuedAt: OffsetDateTime)

    private data class Claim(val projectionKey: Int, val streamId: UUID, val tasks: List<Task>, val progress: Progress?) {
        val taskIds get() = tasks.map { it.id }
    }

    private class Batch(
        val stream: StreamId,
        val generation: Int,
        val events: List<RecordedEvent<Any>>,
        val rows: Int,
        val lastVersion: Long?,
    )

    private companion object {
        const val MAX_ERROR_LENGTH = 2000

        /** A generation that no stream has makes the next run reset the stream first. */
        const val RESTART = "UPDATE {projection_progress} SET version = 0, generation = -1, failures = 0, " +
            "failed_at = NULL, last_error = NULL WHERE projection_id = :key"
    }
}
