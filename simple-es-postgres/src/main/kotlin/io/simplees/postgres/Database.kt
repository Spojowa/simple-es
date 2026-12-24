package io.simplees.postgres

import io.simplees.core.StreamId
import org.springframework.dao.DataAccessException
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionSynchronizationManager
import org.springframework.transaction.support.TransactionTemplate
import java.sql.SQLException
import java.time.Duration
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

    private fun inTransaction() = TransactionSynchronizationManager.isActualTransactionActive() &&
        TransactionSynchronizationManager.hasResource(dataSource)

    fun <T> transaction(block: () -> T): T {
        // Not nesting templates lets callers catch a rejected command without the outer transaction being doomed.
        if (inTransaction()) return block()
        return transactions.execute { block() }
    }

    /**
     * Runs [before] and then, once no writer is active, [block] in one transaction.
     *
     * While this waits for a long transaction, all new writers queue up behind it. It therefore gives up after a
     * moment, lets them pass and tries again.
     */
    fun <T> withoutWriters(before: () -> Unit = {}, block: () -> T): T {
        val deadline = System.nanoTime() + WRITERS_DEADLINE.toNanos()
        while (true) {
            try {
                return transaction {
                    before()
                    template.execute("SET LOCAL lock_timeout = '${WRITERS_TIMEOUT.toMillis()}ms'")
                    lock(WRITERS)
                    template.execute("SET LOCAL lock_timeout TO DEFAULT")
                    block()
                }
            } catch (e: DataAccessException) {
                val timedOut = (e.rootCause as? SQLException)?.sqlState == LOCK_NOT_AVAILABLE
                // A surrounding transaction is broken now, so only its owner can repeat it.
                if (!timedOut || inTransaction() || System.nanoTime() > deadline) throw e
                Thread.sleep(WRITERS_PAUSE.toMillis())
            }
        }
    }

    /** Replaces `{table}` with the real name of the table. */
    fun sql(text: String): String = text.replace(TABLE) { tables + it.groupValues[1] }

    fun statement(text: String): JdbcClient.StatementSpec = client.sql(sql(text))

    fun lock(name: String) = advisoryLock("pg_advisory_xact_lock", name)

    fun lockShared(name: String) = advisoryLock("pg_advisory_xact_lock_shared", name)

    private fun advisoryLock(function: String, name: String) {
        template.query("SELECT $function(hashtextextended(?, 0))", { _ -> }, "simple-es:$tables:$name")
    }

    /** Queues [streams] for every projection that handles them, whether or not this application knows it. */
    fun schedule(streams: List<StreamId>) {
        statement(
            """
            INSERT INTO {projection_queue} (projection_id, stream_id, priority)
            SELECT p.projection_id, s.id, $PRIORITY_LIVE
              FROM unnest(:ids::uuid[], :types::text[]) s(id, type)
              JOIN {projection} p ON p.state <> 'RETIRED' AND p.aggregate_types && ARRAY[s.type, '*']::text[]
            """,
        ).param("ids", array(streams.map { it.id })).param("types", array(streams.map { it.aggregateType })).update()
    }

    /** For a parameter that is cast to the type of array it stands for. */
    fun array(values: Collection<Any?>): Array<String?> = values.map { it?.toString() }.toTypedArray()

    /** Takes the locks that are free and returns which those are. */
    fun tryLockAll(names: List<String>): Set<String> = statement(
        "SELECT name FROM unnest(:names::text[]) name WHERE pg_try_advisory_xact_lock(hashtextextended(:prefix || name, 0))",
    ).param("names", array(names)).param("prefix", "simple-es:$tables:").query(String::class.java).set().filterNotNull().toSet()

    companion object {
        /**
         * Held shared by every writer until it commits. Taking it exclusively therefore waits for all running
         * writers, and those that follow see what was changed under it.
         */
        const val WRITERS = "writers"
        private const val LOCK_NOT_AVAILABLE = "55P03"
        private val WRITERS_TIMEOUT = Duration.ofMillis(500)
        private val WRITERS_PAUSE = Duration.ofMillis(500)
        private val WRITERS_DEADLINE = Duration.ofMinutes(5)
        const val PRIORITY_LIVE = 0
        const val PRIORITY_BACKFILL = 1
        private val TABLE = Regex("\\{(\\w+)}")
    }
}
