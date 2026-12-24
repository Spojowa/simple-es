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
import io.simplees.core.projection.StreamEvents
import org.slf4j.LoggerFactory
import org.springframework.transaction.PlatformTransactionManager
import tools.jackson.module.kotlin.readValue
import java.sql.ResultSet
import java.time.Duration
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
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
    private val sizes = ConcurrentHashMap<ProjectionId, ChunkSize>()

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

    override fun processNext(projection: Projection): Boolean =
        if (projection.options.maxStreamsPerTransaction == 1) processOne(projection) else processSeveral(projection)

    /** @param only a stream to process, or null for the next one */
    private fun processOne(projection: Projection, only: UUID? = null): Boolean {
        var claimed: Claim? = null
        try {
            return db.transaction {
                val registered = lockForWork(projection.id) ?: return@transaction false
                val claim = claim(registered.key, only) ?: return@transaction false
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

    private fun processSeveral(projection: Projection): Boolean {
        val size = sizes.computeIfAbsent(projection.id) { ChunkSize(limitFor(projection)) }
        val limit = size.current
        val started = System.nanoTime()
        val processed = if (limit == 1) null else processChunk(projection, limit)
        if (processed == null) {
            size.adapt(limit, 1, System.nanoTime() - started)
            return processOne(projection)
        }
        size.adapt(limit, processed, System.nanoTime() - started)
        return true
    }

    /**
     * Processes up to [limit] streams in one transaction and returns their number, or null if there are not enough of
     * them. If that fails, both halves are tried on their own, and so on, until the streams at fault are alone.
     */
    private fun processChunk(projection: Projection, limit: Int, only: List<UUID>? = null): Int? {
        var claimed: List<Claim>? = null
        try {
            return db.transaction {
                val registered = lockForWork(projection.id) ?: return@transaction null
                val claims = claimSeveral(projection, registered.key, limit, only)
                if (claims.size < 2) return@transaction null
                claimed = claims
                processTogether(projection, registered, claims)
                claims.size
            }
        } catch (e: Throwable) {
            val streams = claimed?.map { it.streamId } ?: throw e
            log.info("Projection {} failed on {} streams at once; trying fewer: {}", projection.id, streams.size, e.toString())
            streams.chunked((streams.size + 1) / 2).forEach { half ->
                if (half.size == 1 || processChunk(projection, half.size, half) == null) {
                    half.forEach { processOne(projection, it) }
                }
            }
            return streams.size
        }
    }

    /** Leaves enough room in the lock table of the database, where every stream takes one place until the commit. */
    private fun limitFor(projection: Projection): Int {
        val places = db.statement(
            "SELECT current_setting('max_locks_per_transaction')::bigint * current_setting('max_connections')::bigint",
        ).query(Long::class.java).single()
        val share = places / LOCK_TABLE_SHARE / projection.options.concurrency
        return projection.options.maxStreamsPerTransaction.toLong().coerceAtMost(share).coerceAtLeast(1).toInt()
    }

    /**
     * Claims streams that no other worker is busy with. It never waits, so it cannot get into a deadlock.
     *
     * Returns nothing if the next stream has failed before, because that one has to be processed alone.
     */
    private fun claimSeveral(projection: Projection, key: Int, limit: Int, only: List<UUID>?): List<Claim> {
        val due = db.statement(
            """
            SELECT q.task_id, q.stream_id,
                   EXISTS (SELECT 1 FROM {projection_progress} g
                            WHERE g.projection_id = q.projection_id AND g.stream_id = q.stream_id AND g.failures > 0) AS failed
              FROM {projection_queue} q
             WHERE q.projection_id = :projection AND q.available_at <= clock_timestamp()
                   ${if (only == null) "" else "AND q.stream_id = ANY(:only::uuid[])"}
             ORDER BY q.priority, q.available_at, q.task_id
             LIMIT :limit FOR UPDATE OF q SKIP LOCKED
            """,
        ).param("projection", key).param("limit", limit).param("only", db.array(only.orEmpty()))
            .query { rs, _ -> rs.uuid("stream_id") to rs.getBoolean("failed") }.list()
        if (due.isEmpty() || due.first().second) return emptyList()

        val names = due.filter { !it.second }.map { it.first }.distinct().associateBy { streamLock(key, it) }
        val locked = db.tryLockAll(names.keys.toList()).map(names::getValue)

        var room = MAX_EVENTS
        val progress = db.statement(
            """
            SELECT s.stream_id, g.version, g.generation, s.version - COALESCE(g.version, 0) AS waiting
              FROM {stream} s
              LEFT JOIN {projection_progress} g ON g.projection_id = :projection AND g.stream_id = s.stream_id
             WHERE s.stream_id = ANY(:streams::uuid[])
             ORDER BY s.stream_id
            """,
        ).param("projection", key).param("streams", db.array(locked)).query { rs, _ ->
            val version = rs.getObject("version") as Long?
            val events = rs.getLong("waiting").coerceIn(0, projection.options.batchSize.toLong())
            Triple(rs.uuid("stream_id"), version?.let { Progress(it, rs.getInt("generation")) }, events)
        }.list().filterIndexed { index, (_, _, events) ->
            room -= events
            index == 0 || room >= 0
        }

        // Tasks another worker has claimed are skipped: it is waiting for the stream's lock and will find nothing left.
        val tasks = db.statement(
            """
            SELECT stream_id, task_id, priority, enqueued_at FROM {projection_queue}
             WHERE projection_id = :projection AND stream_id = ANY(:streams::uuid[])
               FOR UPDATE SKIP LOCKED
            """,
        ).param("projection", key).param("streams", db.array(progress.map { it.first }))
            .query { rs, _ -> rs.uuid("stream_id") to rs.toTask() }.list().groupBy({ it.first }, { it.second })
        return progress.map { (stream, done, _) -> Claim(key, stream, tasks.getValue(stream), done) }
    }

    /** Does the same as [process] with statements for all streams at once. */
    private fun processTogether(projection: Projection, registered: Registered, claims: List<Claim>) {
        val started = System.nanoTime()
        // Deleted before reading events: every task removed here has its events visible to the read below.
        db.statement("DELETE FROM {projection_queue} WHERE task_id = ANY(:tasks::bigint[])")
            .param("tasks", db.array(claims.flatMap { it.taskIds })).update()

        val batches = readBatches(registered, claims, projection.options.batchSize)
        val replaced = claims.filter { it.progress != null && it.progress.generation != batches.getValue(it.streamId).generation }
            .map { it.streamId }.toSet()
        replaced.forEach { projection.reset(batches.getValue(it).stream) }
        val events = batches.values.filter { it.events.isNotEmpty() }.map { StreamEvents(it.stream, it.events) }
        if (events.isNotEmpty()) projection.handleAll(events)

        val done = claims.map {
            batches.getValue(it.streamId).lastVersion ?: if (it.streamId in replaced) 0 else it.progress?.version ?: 0
        }
        db.statement(
            """
            INSERT INTO {projection_progress} (projection_id, stream_id, version, generation)
            SELECT :projection, p.* FROM unnest(:streams::uuid[], :versions::bigint[], :generations::int[]) p
            ON CONFLICT (projection_id, stream_id) DO UPDATE
               SET version = EXCLUDED.version, generation = EXCLUDED.generation,
                   failures = 0, failed_at = NULL, last_error = NULL
            """,
        ).param("projection", registered.key).param("streams", db.array(claims.map { it.streamId }))
            .param("versions", db.array(done))
            .param("generations", db.array(claims.map { batches.getValue(it.streamId).generation })).update()
        claims.filter { batches.getValue(it.streamId).rows == projection.options.batchSize }.forEach(::enqueueRest)
        instrumentation.projected(projection.id, events.sumOf { it.events.size }, Duration.ofNanos(System.nanoTime() - started))
    }

    /** Holding the projection's lock shared keeps its state from changing until this transaction ends. */
    private fun lockForWork(id: ProjectionId): Registered? {
        val key = checkNotNull(find(id)) { "Projection $id is not registered" }.key
        db.lockShared("projection:$key")
        return find(id)?.takeIf { !it.paused && it.state != ProjectionState.STANDBY && it.state != ProjectionState.RETIRED }
    }

    private fun claim(projectionKey: Int, only: UUID?): Claim? {
        val (first, streamId) = db.statement(
            """
            SELECT task_id, stream_id, priority, enqueued_at FROM {projection_queue}
             WHERE projection_id = :projection AND available_at <= clock_timestamp()
                   ${if (only == null) "" else "AND stream_id = :only"}
             ORDER BY priority, available_at, task_id
             LIMIT 1 FOR UPDATE SKIP LOCKED
            """,
        ).param("projection", projectionKey).param("only", only)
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

    private fun readBatch(registered: Registered, claim: Claim, limit: Int) =
        readBatches(registered, listOf(claim), limit).getValue(claim.streamId)

    /** Up to [limit] events of every stream, ordered by stream. */
    private fun readBatches(registered: Registered, claims: List<Claim>, limit: Int): Map<UUID, Batch> {
        val batches = linkedMapOf<UUID, Batch>()
        // One statement, so that the generation and the events belong together. The "+ 0" keeps PostgreSQL from reading
        // the whole index of positions for every stream, which it does while a new table has no statistics.
        db.statement(
            """
            SELECT s.stream_id AS id, s.aggregate_type, s.generation, e.*
              FROM unnest(:streams::uuid[], :versions::bigint[], :generations::int[]) c(id, version, generation)
              JOIN {stream} s ON s.stream_id = c.id
              LEFT JOIN LATERAL (
                       SELECT * FROM {event} e
                        WHERE e.stream_id = s.stream_id
                          AND e.version > CASE WHEN s.generation = c.generation THEN c.version ELSE 0 END
                          AND e.position + 0 >= :start AND e.position + 0 < :end
                        ORDER BY e.version
                        LIMIT :limit) e ON TRUE
             ORDER BY s.stream_id, e.version
            """,
        ).param("streams", db.array(claims.map { it.streamId }))
            .param("versions", db.array(claims.map { it.progress?.version ?: 0L }))
            .param("generations", db.array(claims.map { it.progress?.generation ?: -1 }))
            .param("start", registered.startPosition ?: 0L).param("end", registered.endPosition ?: Long.MAX_VALUE)
            .param("limit", limit)
            .query { rs: ResultSet ->
                val batch = batches.getOrPut(rs.uuid("id")) {
                    Batch(StreamId(rs.getString("aggregate_type"), rs.uuid("id")), rs.getInt("generation"))
                }
                if (rs.getObject("position") != null) {
                    batch.rows++
                    batch.lastVersion = rs.getLong("version")
                    rs.toRecordedEvent(batch.stream, eventTypes, metadataMapper::readValue)?.let { batch.events += it }
                }
            }
        return batches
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
        // Enough to keep all workers busy.
        val options = projection.options
        val batchSize = maxOf(options.backfillBatchSize, options.maxStreamsPerTransaction * (options.concurrency + 1))

        val waiting = db.statement(
            """
            SELECT count(*) FROM (SELECT 1 FROM {projection_queue}
                                   WHERE projection_id = :projection AND priority = ${Database.PRIORITY_BACKFILL}
                                   LIMIT :limit) q
            """,
        ).param("projection", key).param("limit", batchSize)
            .query(Int::class.java).single()
        if (waiting >= batchSize) return@transaction false

        val conditions = listOfNotNull(
            "stream_id > :cursor".takeIf { cursor != null },
            "aggregate_type IN (:types)".takeIf { projection.aggregateTypes != Projection.ALL_AGGREGATES },
            "TRUE",
        ).joinToString(" AND ")
        val streams = db.statement("SELECT stream_id FROM {stream} WHERE $conditions ORDER BY stream_id LIMIT :limit")
            .param("cursor", cursor).param("types", projection.aggregateTypes)
            .param("limit", batchSize)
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

    private fun streamLock(projectionKey: Int, streamId: UUID) = "projection:$projectionKey:$streamId"

    private fun lockStream(projectionKey: Int, streamId: UUID) = db.lock(streamLock(projectionKey, streamId))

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

    /** @property rows number of events including retired ones, which are not in [events] */
    private class Batch(val stream: StreamId, val generation: Int) {
        val events = mutableListOf<RecordedEvent<Any>>()
        var rows = 0
        var lastVersion: Long? = null
    }

    /** How many streams to process in one transaction: as many as fit into a moment. */
    private class ChunkSize(private val limit: Int) {
        @Volatile
        var current = minOf(INITIAL, limit)
            private set

        fun adapt(attempted: Int, processed: Int, nanos: Long) {
            val millis = nanos / 1_000_000
            if (millis > LONG_MILLIS) current = (attempted / 2).coerceIn(minOf(2, limit), limit)
            else if (millis < SHORT_MILLIS && processed == attempted) current = maxOf(current, attempted * 2).coerceAtMost(limit)
        }

        private companion object {
            const val INITIAL = 10
            const val SHORT_MILLIS = 250
            const val LONG_MILLIS = 1000
        }
    }

    private companion object {
        const val MAX_ERROR_LENGTH = 2000

        /** Most events to hold in memory at once when processing several streams. */
        const val MAX_EVENTS = 10_000L

        /** One projection of one instance may use this fraction of the database's lock table. */
        const val LOCK_TABLE_SHARE = 4

        /** A generation that no stream has makes the next run reset the stream first. */
        const val RESTART = "UPDATE {projection_progress} SET version = 0, generation = -1, failures = 0, " +
            "failed_at = NULL, last_error = NULL WHERE projection_id = :key"
    }
}
