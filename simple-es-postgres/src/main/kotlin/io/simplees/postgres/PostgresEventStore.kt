package io.simplees.postgres

import io.simplees.core.ConcurrencyException
import io.simplees.core.EventMetadata
import io.simplees.core.EventTypes
import io.simplees.core.Instrumentation
import io.simplees.core.NewEvent
import io.simplees.core.RecordedEvent
import io.simplees.core.Revision
import io.simplees.core.SerializedEvent
import io.simplees.core.StoredEventType
import io.simplees.core.StreamId
import io.simplees.core.StreamSlice
import io.simplees.core.defaultJsonMapper
import io.simplees.core.store.CommitListener
import io.simplees.core.store.SealableEventStore
import io.simplees.core.store.Snapshot
import io.simplees.core.store.StoreSealedException
import io.simplees.core.store.StoreState
import io.simplees.core.store.StreamAppend
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionSynchronization
import org.springframework.transaction.support.TransactionSynchronizationManager
import tools.jackson.module.kotlin.readValue
import java.sql.ResultSet
import java.time.Clock
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import javax.sql.DataSource

/**
 * Event store in PostgreSQL. All operations join a surrounding Spring transaction.
 *
 * @param transactionManager must manage [dataSource]; needed when the application uses another one than plain JDBC
 */
class PostgresEventStore(
    dataSource: DataSource,
    private val eventTypes: EventTypes,
    schema: PostgresSchema = PostgresSchema(),
    transactionManager: PlatformTransactionManager? = null,
    private val clock: Clock = Clock.systemUTC(),
    private val instrumentation: Instrumentation = Instrumentation.NONE,
) : SealableEventStore {
    private val db = Database(dataSource, transactionManager, schema)
    private val listeners = CopyOnWriteArrayList<CommitListener>()
    private val metadataMapper = defaultJsonMapper()

    override fun <T> transaction(block: () -> T): T = db.transaction(block)

    override fun addCommitListener(listener: CommitListener) {
        listeners += listener
    }

    override fun append(
        stream: StreamId,
        expected: Revision?,
        events: List<NewEvent<Any>>,
    ): List<RecordedEvent<Any>> = transaction {
        val started = System.nanoTime()
        beginWrite()
        if (events.isEmpty()) {
            if (expected != null && revision(stream) != expected) throw conflict(stream, expected)
            return@transaction emptyList()
        }
        if (expected == null || expected.version == 0L) createStream(stream)
        val revision = advance(stream, expected, events.size) ?: throw conflict(stream, expected)
        val stored = insert(listOf(Insertion(stream, events, afterVersion = revision.version - events.size)))
        published(listOf(stream))
        instrumentation.appended(stream, stored.size, Duration.ofNanos(System.nanoTime() - started))
        stored
    }

    override fun appendAll(appends: List<StreamAppend>): Unit = transaction {
        if (appends.isEmpty()) return@transaction
        val started = System.nanoTime()
        val streams = appends.map { it.stream }
        require(streams.distinct().size == streams.size) { "Each stream may only appear once" }
        beginWrite()
        val ids = db.array(streams.map { it.id })
        // Everywhere in the order of the ids, so that two of these cannot block each other.
        db.statement(
            """
            INSERT INTO {stream} (stream_id, aggregate_type, version)
            SELECT id, type, 0 FROM unnest(:ids::uuid[], :types::text[]) s(id, type) ORDER BY id
            ON CONFLICT (stream_id) DO NOTHING
            """,
        ).param("ids", ids).param("types", db.array(streams.map { it.aggregateType })).update()
        val current = db.statement(
            """
            SELECT stream_id, aggregate_type, version, generation FROM {stream}
             WHERE stream_id = ANY(:ids::uuid[]) ORDER BY stream_id FOR UPDATE
            """,
        ).param("ids", ids).query { rs, _ ->
            StreamId(rs.getString("aggregate_type"), rs.uuid("stream_id")) to
                Revision(rs.getLong("version"), rs.getInt("generation"))
        }.list().toMap()
        val insertions = appends.map {
            val revision = requireNotNull(current[it.stream]) { "Stream ${it.stream.id} belongs to another aggregate type" }
            if (it.expected != null && it.expected != revision) throw conflict(it.stream, it.expected)
            Insertion(it.stream, it.events, afterVersion = revision.version)
        }
        db.statement(
            """
            UPDATE {stream} s SET version = s.version + a.count
              FROM unnest(:ids::uuid[], :counts::int[]) a(id, count) WHERE s.stream_id = a.id
            """,
        ).param("ids", ids).param("counts", db.array(appends.map { it.events.size })).update()
        insert(insertions)
        published(streams)
        val each = Duration.ofNanos((System.nanoTime() - started) / appends.size)
        appends.forEach { instrumentation.appended(it.stream, it.events.size, each) }
    }

    private fun conflict(stream: StreamId, expected: Revision?): ConcurrencyException {
        instrumentation.conflicted(stream)
        return ConcurrencyException(stream, expected)
    }

    override fun read(stream: StreamId, afterVersion: Long, toVersion: Long): StreamSlice {
        // One statement, so that the revision and the events belong together.
        val events = mutableListOf<RecordedEvent<Any>>()
        var revision = Revision.NONE
        db.statement(
            """
            SELECT s.version AS stream_version, s.generation, e.*
              FROM {stream} s
              LEFT JOIN {event} e ON e.stream_id = s.stream_id AND e.version > :after AND e.version <= :to
             WHERE s.stream_id = :id AND s.aggregate_type = :type
             ORDER BY e.version
            """,
        ).param("after", afterVersion).param("to", toVersion)
            .param("id", stream.id).param("type", stream.aggregateType)
            .query { rs: ResultSet ->
                revision = Revision(rs.getLong("stream_version"), rs.getInt("generation"))
                if (rs.getObject("position") != null) rs.toEvent(stream)?.let { events += it }
            }
        return StreamSlice(revision, events)
    }

    override fun latest(streams: List<StreamId>): Map<StreamId, StreamSlice> = db.statement(
        """
        SELECT s.version AS stream_version, s.generation, s.aggregate_type, s.stream_id AS id, e.*
          FROM {stream} s
          LEFT JOIN {event} e ON e.stream_id = s.stream_id AND e.version = s.version
         WHERE s.stream_id = ANY(:ids::uuid[])
        """,
    ).param("ids", db.array(streams.map { it.id })).query { rs, _ ->
        val stream = StreamId(rs.getString("aggregate_type"), rs.uuid("id"))
        val event = if (rs.getObject("position") == null) null else rs.toEvent(stream)
        stream to StreamSlice(Revision(rs.getLong("stream_version"), rs.getInt("generation")), listOfNotNull(event))
    }.list().toMap().filterKeys(streams.toSet()::contains)

    override fun streams(aggregateType: String, after: UUID?, limit: Int): List<StreamId> {
        val condition = if (after == null) "" else "AND stream_id > :after"
        return db.statement(
            "SELECT stream_id FROM {stream} WHERE aggregate_type = :type $condition ORDER BY stream_id LIMIT :limit",
        ).param("type", aggregateType).param("after", after).param("limit", limit)
            .query { rs, _ -> StreamId(aggregateType, rs.uuid("stream_id")) }.list()
    }

    override fun replaceStream(
        stream: StreamId,
        transform: (List<RecordedEvent<Any>>) -> List<NewEvent<Any>>,
    ): Revision = transaction {
        beginWrite()
        val locked = db.statement("SELECT 1 FROM {stream} WHERE stream_id = :id AND aggregate_type = :type FOR UPDATE")
            .param("id", stream.id).param("type", stream.aggregateType)
            .query(Int::class.java).optional()
        require(locked.isPresent) { "Stream $stream does not exist" }
        requireHandoversFinished(stream)

        val original = read(stream)
        val replacement = transform(original.events)
        val revision = Revision(replacement.size.toLong(), original.revision.generation + 1)
        db.statement(
            """
            INSERT INTO {event_archive} (stream_id, generation, version, position, event_type, schema_version,
                                         recorded_at, metadata, payload, event_id)
            SELECT stream_id, :generation, version, position, event_type, schema_version,
                   recorded_at, metadata, payload, event_id
              FROM {event}
             WHERE stream_id = :id
            """,
        ).param("id", stream.id).param("generation", original.revision.generation).update()
        db.statement("DELETE FROM {event} WHERE stream_id = :id").param("id", stream.id).update()
        db.statement("DELETE FROM {snapshot} WHERE stream_id = :id").param("id", stream.id).update()
        db.statement("UPDATE {stream} SET version = :version, generation = :generation WHERE stream_id = :id")
            .param("id", stream.id).param("version", revision.version).param("generation", revision.generation).update()
        insert(listOf(Insertion(stream, replacement, afterVersion = 0)))
        skipForHandovers(stream, revision)
        published(listOf(stream))
        revision
    }

    /** A queued task is still visible here while a worker is busy with it, so this also covers running ones. */
    private fun requireHandoversFinished(stream: StreamId) {
        val unfinished = db.statement(
            """
            SELECT p.name || '@v' || p.version
              FROM {projection} p
             WHERE p.rollout = 'HANDOVER' AND p.state IN ('LIVE', 'SUPERSEDED')
               AND p.aggregate_types && ARRAY[:type, '*']::text[]
               AND (EXISTS (SELECT 1 FROM {projection_queue} q
                             WHERE q.projection_id = p.projection_id AND q.stream_id = :id)
                 OR EXISTS (SELECT 1 FROM {projection_progress} g
                             WHERE g.projection_id = p.projection_id AND g.stream_id = :id AND g.failures > 0))
            """,
        ).param("id", stream.id).param("type", stream.aggregateType).query(String::class.java).list()
        check(unfinished.isEmpty()) { "Cannot replace $stream: $unfinished have not handled all of its events" }
    }

    private fun skipForHandovers(stream: StreamId, revision: Revision) {
        db.statement(
            """
            INSERT INTO {projection_progress} (projection_id, stream_id, version, generation)
            SELECT projection_id, :id, :version, :generation
              FROM {projection}
             WHERE rollout = 'HANDOVER' AND state <> 'RETIRED' AND aggregate_types && ARRAY[:type, '*']::text[]
            ON CONFLICT (projection_id, stream_id)
            DO UPDATE SET version = EXCLUDED.version, generation = EXCLUDED.generation
            """,
        ).param("id", stream.id).param("type", stream.aggregateType)
            .param("version", revision.version).param("generation", revision.generation).update()
    }

    override fun loadSnapshot(stream: StreamId): Snapshot? =
        db.statement("SELECT version, generation, schema_version, payload FROM {snapshot} WHERE stream_id = :id")
            .param("id", stream.id)
            .query { rs, _ ->
                val revision = Revision(rs.getLong("version"), rs.getInt("generation"))
                Snapshot(revision, rs.getInt("schema_version"), rs.getString("payload"))
            }.optional().orElse(null)

    override fun saveSnapshot(stream: StreamId, snapshot: Snapshot) {
        db.statement(
            """
            INSERT INTO {snapshot} AS s (stream_id, version, generation, schema_version, payload)
            VALUES (:id, :version, :generation, :schemaVersion, :payload::jsonb)
            ON CONFLICT (stream_id) DO UPDATE
               SET version = EXCLUDED.version, generation = EXCLUDED.generation,
                   schema_version = EXCLUDED.schema_version, payload = EXCLUDED.payload, created_at = now()
             WHERE (EXCLUDED.generation, EXCLUDED.version) >= (s.generation, s.version)
            """,
        ).param("id", stream.id)
            .param("version", snapshot.revision.version).param("generation", snapshot.revision.generation)
            .param("schemaVersion", snapshot.schemaVersion).param("payload", snapshot.payload).update()
    }

    /** Jumps from one kind to the next in the index instead of reading all events. */
    override fun storedEventTypes(): List<StoredEventType> = db.statement(
        """
        WITH RECURSIVE kind AS (
            (SELECT event_type, schema_version FROM {event} ORDER BY event_type, schema_version LIMIT 1)
            UNION ALL
            SELECT following.*
              FROM kind
             CROSS JOIN LATERAL (SELECT event_type, schema_version FROM {event}
                                  WHERE (event_type, schema_version) > (kind.event_type, kind.schema_version)
                                  ORDER BY event_type, schema_version LIMIT 1) following
        )
        SELECT * FROM kind
        """,
    ).query { rs, _ -> StoredEventType(rs.getString("event_type"), rs.getInt("schema_version")) }.list()

    override fun hasCommand(stream: StreamId, commandId: String): Boolean =
        db.statement(
            "SELECT EXISTS (SELECT 1 FROM {event} WHERE stream_id = :id AND metadata ->> '${EventMetadata.COMMAND_ID}' = :command)",
        ).param("id", stream.id).param("command", commandId).query(Boolean::class.java).single()

    override fun copiesOf(stream: StreamId): List<StreamId> = db.statement(
        """
        SELECT aggregate_type, stream_id FROM {stream}
         WHERE stream_id IN (SELECT stream_id FROM {event} WHERE metadata ->> '${EventMetadata.SOURCE_STREAM}' = :source)
         ORDER BY stream_id
        """,
    ).param("source", stream.toString())
        .query { rs, _ -> StreamId(rs.getString("aggregate_type"), rs.uuid("stream_id")) }.list()

    override fun purgeArchive(stream: StreamId): Int =
        db.statement("DELETE FROM {event_archive} WHERE stream_id = :id").param("id", stream.id).update()

    override fun state(): StoreState =
        StoreState.valueOf(db.statement("SELECT state FROM {store_state}").query(String::class.java).single())

    override fun seal() = changeState(StoreState.SEALED) {
        check(it != StoreState.MIGRATED) { "The store has already been migrated" }
    }

    override fun unseal() = changeState(StoreState.ACTIVE) {
        check(it != StoreState.MIGRATED) { "The store has already been migrated" }
    }

    override fun markMigrated() = changeState(StoreState.MIGRATED) {
        check(it != StoreState.ACTIVE) { "Seal the store first" }
    }

    private fun changeState(target: StoreState, validate: (StoreState) -> Unit): Unit = db.withoutWriters {
        validate(state())
        db.statement("UPDATE {store_state} SET state = :state").param("state", target.name).update()
    }

    private fun beginWrite() {
        db.lockShared(Database.WRITERS)
        if (state() != StoreState.ACTIVE) throw StoreSealedException()
    }

    private fun revision(stream: StreamId) = read(stream, toVersion = 0).revision

    private fun createStream(stream: StreamId) {
        db.statement(
            """
            INSERT INTO {stream} (stream_id, aggregate_type, version) VALUES (:id, :type, 0)
            ON CONFLICT (stream_id) DO NOTHING
            """,
        ).param("id", stream.id).param("type", stream.aggregateType).update()
        val type = db.statement("SELECT aggregate_type FROM {stream} WHERE stream_id = :id")
            .param("id", stream.id).query(String::class.java).single()
        require(type == stream.aggregateType) {
            "Stream ${stream.id} belongs to aggregate type '$type', not '${stream.aggregateType}'"
        }
    }

    /** Increases the version and thereby locks the stream until commit. Returns null if [expected] is outdated. */
    private fun advance(stream: StreamId, expected: Revision?, count: Int): Revision? {
        val condition = if (expected == null) "" else "AND version = :version AND generation = :generation"
        var statement = db.statement(
            """
            UPDATE {stream} SET version = version + :count
             WHERE stream_id = :id AND aggregate_type = :type $condition
            RETURNING version, generation
            """,
        ).param("count", count).param("id", stream.id).param("type", stream.aggregateType)
        if (expected != null) {
            statement = statement.param("version", expected.version).param("generation", expected.generation)
        }
        return statement.query { rs, _ -> Revision(rs.getLong("version"), rs.getInt("generation")) }
            .optional().orElse(null)
    }

    private class Insertion(val stream: StreamId, val events: List<NewEvent<Any>>, val afterVersion: Long)

    private fun insert(insertions: List<Insertion>): List<RecordedEvent<Any>> {
        val count = insertions.sumOf { it.events.size }
        if (count == 0) return emptyList()
        // Taken while the streams are locked, so positions increase within a stream.
        val positions = db.statement("SELECT nextval('{position_seq}') FROM generate_series(1, :count)")
            .param("count", count).query(Long::class.java).list().filterNotNull().sorted().iterator()
        val now = clock.instant()
        val stored = insertions.flatMap {
            it.events.mapIndexed { index, new ->
                val time = (new.recordedAt ?: now).truncatedTo(ChronoUnit.MICROS)
                RecordedEvent(it.stream, it.afterVersion + index + 1, positions.next(), time, new.metadata, new.event, new.id)
            }
        }
        val rows = stored.map {
            val event = eventTypes.serialize(it.event)
            arrayOf<Any>(
                it.stream.id, it.version, it.position, event.type, event.schemaVersion,
                it.recordedAt.atOffset(ZoneOffset.UTC), metadataMapper.writeValueAsString(it.metadata), event.payload, it.id,
            )
        }
        db.template.batchUpdate(
            db.sql(
                """
                INSERT INTO {event} (stream_id, version, position, event_type, schema_version, recorded_at,
                                     metadata, payload, event_id)
                VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb, ?)
                """,
            ),
            rows,
        )
        return stored
    }

    private fun published(streams: List<StreamId>) {
        db.schedule(streams)
        TransactionSynchronizationManager.registerSynchronization(object : TransactionSynchronization {
            override fun afterCommit() = streams.forEach { stream -> listeners.forEach { it.onCommit(stream) } }
        })
    }

    private fun ResultSet.toEvent(stream: StreamId) = toRecordedEvent(stream, eventTypes, metadataMapper::readValue)
}

/** Returns null for a retired event. */
internal fun ResultSet.toRecordedEvent(
    stream: StreamId,
    eventTypes: EventTypes,
    readMetadata: (String) -> Map<String, String>,
): RecordedEvent<Any>? {
    val stored = SerializedEvent(getString("event_type"), getInt("schema_version"), getString("payload"))
    return RecordedEvent(
        stream = stream,
        version = getLong("version"),
        position = getLong("position"),
        recordedAt = getObject("recorded_at", OffsetDateTime::class.java).toInstant(),
        metadata = readMetadata(getString("metadata")),
        event = eventTypes.deserialize(stored) ?: return null,
        id = uuid("event_id"),
    )
}

internal fun ResultSet.uuid(column: String): UUID = getObject(column, UUID::class.java)
