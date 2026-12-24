package io.simplees.postgres

import io.simplees.core.AggregateRepository
import io.simplees.core.projection.ProjectionRunner
import io.simplees.samples.Account
import io.simplees.samples.BalanceProjection
import io.simplees.samples.Deposit
import io.simplees.samples.OpenAccount
import io.simplees.testing.TestDatabase
import liquibase.Contexts
import liquibase.LabelExpression
import liquibase.Liquibase
import liquibase.database.DatabaseFactory
import liquibase.database.jvm.JdbcConnection
import liquibase.resource.ClassLoaderResourceAccessor
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.dao.DuplicateKeyException
import org.springframework.jdbc.core.JdbcTemplate
import java.nio.file.Path
import java.util.UUID
import kotlin.io.path.readText

/** Databases created by an earlier version of the library. */
class PostgresUpgradeTest {
    private val dataSource = TestDatabase.dataSource
    private val jdbc = JdbcTemplate(dataSource)
    private val schema = PostgresSchema(tablePrefix = TestDatabase.uniquePrefix())
    private val p = schema.tablePrefix

    /** Applies only the first [changeSets], like the version that had no more of them. */
    private fun migratePartly(changeSets: Int) = dataSource.connection.use { connection ->
        val database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(JdbcConnection(connection))
        database.databaseChangeLogTableName = "${p}changelog"
        database.databaseChangeLogLockTableName = "${p}changelog_lock"
        val liquibase = Liquibase(PostgresSchema.CHANGELOG.removePrefix("classpath:"), ClassLoaderResourceAccessor(), database)
        liquibase.setChangeLogParameter("es.tables", p)
        liquibase.setChangeLogParameter("es.prefix", p)
        liquibase.update(changeSets, Contexts(), LabelExpression())
    }

    private fun insertLikeTheOldVersion(id: UUID, version: Int, type: String, payload: String) = jdbc.update(
        """
        INSERT INTO ${p}event (stream_id, version, position, event_type, schema_version, recorded_at, metadata, payload)
        VALUES (?, ?, nextval('${p}position_seq'), ?, 1, now(), '{}', ?::jsonb)
        """,
        id, version, type, payload,
    )

    @Test
    fun `events from before the event id are kept, and old instances can still write`() {
        val id = UUID.randomUUID()
        migratePartly(changeSets = 2)
        jdbc.update("INSERT INTO ${p}stream (stream_id, aggregate_type, version) VALUES (?, 'account', 2)", id)
        insertLikeTheOldVersion(id, 1, "account-opened", """{"owner":"Ada"}""")
        insertLikeTheOldVersion(id, 2, "money-deposited", """{"amount":10}""")

        assertThatThrownBy { schema.verify(dataSource) }.hasMessageContaining("missing or outdated")
        schema.migrate(dataSource)

        val accounts = AggregateRepository(Account, postgresStore(schema).events)
        accounts.handle(id, Deposit(5))
        insertLikeTheOldVersion(id, 4, "money-deposited", """{"amount":1}""")
        jdbc.update("UPDATE ${p}stream SET version = 4 WHERE stream_id = ?", id)

        assertThat(accounts.load(id).state.balance).isEqualTo(16)
        assertThat(postgresStore(schema).events.read(accounts.streamId(id)).events.map { it.id }).doesNotHaveDuplicates()
        val balances = BalanceProjection()
        val store = postgresStore(schema)
        ProjectionRunner(store.events, store.projections, listOf(balances)).runUntilIdle()
        assertThat(balances.balances).isEqualTo(mapOf(id to 16L))
    }

    @Test
    fun `the runbook restores sequences that logical replication leaves behind`() {
        schema.migrate(dataSource)
        val store = postgresStore(schema)
        val accounts = AggregateRepository(Account, store.events)
        val id = UUID.randomUUID()
        accounts.handle(id, OpenAccount("Ada"))
        repeat(3) { accounts.handle(id, Deposit(1)) }
        store.projections.register(BalanceProjection())
        jdbc.execute("ALTER SEQUENCE ${p}position_seq RESTART")
        jdbc.execute("ALTER TABLE ${p}projection ALTER projection_id RESTART")
        assertThatThrownBy { accounts.handle(id, Deposit(1)) }.isInstanceOf(DuplicateKeyException::class.java)

        val runbook = Path.of("../docs/runbooks.md").readText()
        val sql = runbook.substringAfter("PostgresUpgradeTest runs this block. -->").substringAfter("```sql").substringBefore("```")
        jdbc.execute(sql.replace("es_", p))

        accounts.handle(id, Deposit(1))
        store.projections.register(BalanceProjection(2))
        assertThat(accounts.load(id).state.balance).isEqualTo(4)
    }
}
