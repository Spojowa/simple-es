package io.simplees.postgres

import io.simplees.core.StoredEventType
import io.simplees.core.StreamId
import org.springframework.transaction.PlatformTransactionManager
import java.sql.ResultSet
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID
import javax.sql.DataSource

data class StreamInfo(val stream: StreamId, val version: Long, val generation: Int, val createdAt: Instant)

data class StreamFilter(
    val aggregateType: String? = null,
    val id: UUID? = null,
    val from: Instant? = null,
    val to: Instant? = null,
)

/** An event exactly as it is stored, with [metadata] and [payload] as JSON. */
data class StoredEvent(
    val id: UUID,
    val stream: StreamId,
    val version: Long,
    val position: Long,
    val type: StoredEventType,
    val recordedAt: Instant,
    val metadata: String,
    val payload: String,
)

/** @property correlationId also finds the event with this id, which is the one that started the others */
data class EventFilter(
    val type: String? = null,
    val id: UUID? = null,
    val aggregateType: String? = null,
    val aggregateId: UUID? = null,
    val version: Long? = null,
    val correlationId: String? = null,
    val from: Instant? = null,
    val to: Instant? = null,
)

data class AdminLogEntry(
    val id: Long,
    val occurredAt: Instant,
    val username: String,
    val action: String,
    val target: String,
    val error: String?,
)

/**
 * Searches streams and events, and keeps a log of administrative actions. Made for people rather than applications.
 *
 * Results come newest first. Every query is cancelled after [TIMEOUT_SECONDS], so that browsing cannot slow down
 * the application for long.
 */
class PostgresAdministration(
    dataSource: DataSource,
    schema: PostgresSchema = PostgresSchema(),
    transactionManager: PlatformTransactionManager? = null,
) {
    private val db = Database(dataSource, transactionManager, schema)

    private fun <T> query(block: () -> T): T = db.transaction {
        db.template.execute("SET LOCAL statement_timeout = '${TIMEOUT_SECONDS}s'")
        block()
    }

    /** Jumps from one type to the next in the index instead of reading all streams. */
    fun aggregateTypes(): List<String> = query {
        db.statement(
            """
            WITH RECURSIVE kind AS (
                SELECT min(aggregate_type) AS name FROM {stream}
                UNION ALL
                SELECT (SELECT min(aggregate_type) FROM {stream} WHERE aggregate_type > kind.name)
                  FROM kind WHERE kind.name IS NOT NULL
            )
            SELECT name FROM kind WHERE name IS NOT NULL
            """,
        ).query(String::class.java).list().filterNotNull()
    }

    /** @param before last result of the previous page */
    fun streams(filter: StreamFilter, before: StreamInfo? = null, limit: Int = 50): List<StreamInfo> = query {
        val conditions = Conditions()
        conditions.add("aggregate_type = :type", "type", filter.aggregateType)
        conditions.add("stream_id = :id", "id", filter.id)
        conditions.add("created_at >= :from", "from", filter.from?.utc())
        conditions.add("created_at < :to", "to", filter.to?.utc())
        conditions.add("(created_at, stream_id) < (:beforeTime, :beforeId)", "beforeTime", before?.createdAt?.utc())
        val parameters = conditions.parameters + mapOf("beforeId" to before?.stream?.id, "limit" to limit)
        db.statement("SELECT * FROM {stream} WHERE $conditions ORDER BY created_at DESC, stream_id DESC LIMIT :limit")
            .params(parameters)
            .query { rs, _ ->
                StreamInfo(
                    StreamId(rs.getString("aggregate_type"), rs.uuid("stream_id")),
                    rs.getLong("version"), rs.getInt("generation"), rs.instant("created_at"),
                )
            }.list()
    }

    /** @param before position of the last result of the previous page */
    fun events(filter: EventFilter, before: Long? = null, limit: Int = 50): List<StoredEvent> = query {
        val conditions = Conditions()
        conditions.add("e.event_id = :id", "id", filter.id)
        conditions.add("e.stream_id = :stream", "stream", filter.aggregateId)
        conditions.add("e.version = :version", "version", filter.version)
        // The event that started everything has no correlation id; the others carry its event id.
        val first = filter.correlationId?.let { runCatching { UUID.fromString(it) }.getOrNull() }
        val correlated = "e.metadata ->> 'correlation-id' = :correlation"
        conditions.add(
            if (first == null) correlated else "($correlated OR e.event_id = :first)", "correlation", filter.correlationId,
        )
        conditions.add("e.recorded_at >= :from", "from", filter.from?.utc())
        conditions.add("e.recorded_at < :to", "to", filter.to?.utc())
        conditions.add("e.position < :before", "before", before)
        conditions.add(
            "EXISTS (SELECT 1 FROM {stream} s WHERE s.stream_id = e.stream_id AND s.aggregate_type = :aggregate)",
            "aggregate", filter.aggregateType,
        )
        // One search per schema version, because the index is ordered by position only within a version.
        val source = if (filter.type == null) {
            "(SELECT * FROM {event} e WHERE $conditions ORDER BY e.position DESC LIMIT :limit) e"
        } else {
            """
            generate_series(1, (SELECT max(schema_version) FROM {event} WHERE event_type = :type)) kind
            CROSS JOIN LATERAL (SELECT * FROM {event} e
                                 WHERE e.event_type = :type AND e.schema_version = kind AND $conditions
                                 ORDER BY e.position DESC LIMIT :limit) e
            """
        }
        db.statement(
            """
            SELECT e.*, s.aggregate_type FROM $source JOIN {stream} s ON s.stream_id = e.stream_id
             ORDER BY e.position DESC LIMIT :limit
            """,
        ).params(conditions.parameters + mapOf("type" to filter.type, "first" to first, "limit" to limit))
            .query { rs, _ ->
                StoredEvent(
                    id = rs.uuid("event_id"),
                    stream = StreamId(rs.getString("aggregate_type"), rs.uuid("stream_id")),
                    version = rs.getLong("version"),
                    position = rs.getLong("position"),
                    type = StoredEventType(rs.getString("event_type"), rs.getInt("schema_version")),
                    recordedAt = rs.instant("recorded_at"),
                    metadata = rs.getString("metadata"),
                    payload = rs.getString("payload"),
                )
            }.list()
    }

    fun log(username: String, action: String, target: String, error: String? = null) {
        db.statement("INSERT INTO {admin_log} (username, action, target, error) VALUES (:user, :action, :target, :error)")
            .param("user", username).param("action", action).param("target", target).param("error", error).update()
    }

    /** @param before id of the last result of the previous page */
    fun log(before: Long? = null, limit: Int = 50): List<AdminLogEntry> = query {
        db.statement("SELECT * FROM {admin_log} WHERE entry_id < :before ORDER BY entry_id DESC LIMIT :limit")
            .param("before", before ?: Long.MAX_VALUE).param("limit", limit)
            .query { rs, _ ->
                AdminLogEntry(
                    rs.getLong("entry_id"), rs.instant("occurred_at"), rs.getString("username"),
                    rs.getString("action"), rs.getString("target"), rs.getString("error"),
                )
            }.list()
    }

    private class Conditions {
        private val conditions = mutableListOf("TRUE")
        val parameters = mutableMapOf<String, Any?>()

        fun add(condition: String, name: String, value: Any?) {
            if (value == null) return
            conditions += condition
            parameters[name] = value
        }

        override fun toString() = conditions.joinToString(" AND ")
    }

    private fun Instant.utc() = atOffset(ZoneOffset.UTC)

    private fun ResultSet.instant(column: String) = getObject(column, OffsetDateTime::class.java).toInstant()

    companion object {
        const val TIMEOUT_SECONDS = 10
    }
}
