package io.simplees.postgres

import io.simplees.core.StreamId
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionSynchronizationManager
import org.springframework.transaction.support.TransactionTemplate
import javax.sql.DataSource

/** Connection, transactions and locks shared by the event store and the projection store. */
internal class Database(
    private val dataSource: DataSource,
    transactionManager: PlatformTransactionManager?,
    schema: PostgresSchema,
) {
    val template = JdbcTemplate(dataSource)
    private val client = JdbcClient.create(template)
    private val tables = schema.tables

    private val transactions = TransactionTemplate(transactionManager ?: JdbcTransactionManager(dataSource)).apply {
        // Every statement must see what was committed while it waited for a lock.
        isolationLevel = TransactionDefinition.ISOLATION_READ_COMMITTED
    }

    fun <T> transaction(block: () -> T): T {
        // Not nesting templates lets callers catch a rejected command without the outer transaction being doomed.
        val joined = TransactionSynchronizationManager.isActualTransactionActive() &&
            TransactionSynchronizationManager.hasResource(dataSource)
        if (joined) return block()
        return transactions.execute { block() }
    }

    /** Replaces `{table}` with the real name of the table. */
    fun sql(text: String): String = text.replace(TABLE) { tables + it.groupValues[1] }

    fun statement(text: String): JdbcClient.StatementSpec = client.sql(sql(text))

    fun lock(name: String) = advisoryLock("pg_advisory_xact_lock", name)

    fun lockShared(name: String) = advisoryLock("pg_advisory_xact_lock_shared", name)

    private fun advisoryLock(function: String, name: String) {
        template.query("SELECT $function(hashtextextended(?, 0))", { _ -> }, "simple-es:$tables:$name")
    }

    /** Queues [stream] for every projection that handles it, whether or not this application knows them. */
    fun schedule(stream: StreamId) {
        statement(
            """
            INSERT INTO {projection_queue} (projection_id, stream_id, priority)
            SELECT projection_id, :streamId, $PRIORITY_LIVE
              FROM {projection}
             WHERE state <> 'RETIRED' AND aggregate_types && ARRAY[:type, '*']::text[]
            """,
        ).param("streamId", stream.id).param("type", stream.aggregateType).update()
    }

    companion object {
        /**
         * Held shared by every writer until it commits. Taking it exclusively therefore waits for all running
         * writers, and those that follow see what was changed under it.
         */
        const val WRITERS = "writers"
        const val PRIORITY_LIVE = 0
        const val PRIORITY_BACKFILL = 1
        private val TABLE = Regex("\\{(\\w+)}")
    }
}
