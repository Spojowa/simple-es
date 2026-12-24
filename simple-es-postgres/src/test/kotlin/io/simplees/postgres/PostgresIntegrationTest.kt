package io.simplees.postgres

import io.simplees.core.AggregateRepository
import io.simplees.core.EventTypes
import io.simplees.core.NewEvent
import io.simplees.core.StoredEventType
import io.simplees.core.StreamId
import io.simplees.core.eventTypes
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.ProjectionRunner
import io.simplees.core.projection.caughtUp
import io.simplees.samples.Account
import io.simplees.samples.AccountOpened
import io.simplees.samples.BalanceProjection
import io.simplees.samples.Deposit
import io.simplees.samples.MoneyDeposited
import io.simplees.samples.OpenAccount
import io.simplees.testing.TestDatabase
import io.simplees.testing.TestStore
import io.simplees.testing.sampleEvents
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID

class PostgresIntegrationTest {
    private val dataSource = TestDatabase.dataSource
    private val jdbc = JdbcTemplate(dataSource)
    private val id = UUID.randomUUID()

    data class AddressChangedV1(val address: String)
    data class AddressChanged(val street: String, val city: String)

    @Test
    fun `a newer application reads events written by an older one`() {
        val schema = newSchema()
        val stream = StreamId("customer", id)
        fun storeWith(types: EventTypes) = PostgresEventStore(dataSource, types, schema)
        val old = storeWith(eventTypes { event<AddressChangedV1>("address-changed") })
        val new = storeWith(
            eventTypes {
                event<AddressChanged>("address-changed", schemaVersion = 2) {
                    upcast(from = 1) { json ->
                        val (street, city) = json.remove("address").asString().split(", ")
                        json.put("street", street).put("city", city)
                    }
                }
            },
        )
        old.append(stream, null, listOf(NewEvent(AddressChangedV1("Main St 1, Springfield"))))
        new.append(stream, null, listOf(NewEvent(AddressChanged("Side St 2", "Shelbyville"))))

        assertThat(new.read(stream).events.map { it.event })
            .containsExactly(AddressChanged("Main St 1", "Springfield"), AddressChanged("Side St 2", "Shelbyville"))
        assertThatThrownBy { old.read(stream) }.hasMessageContaining("only knows version 1")
    }

    @Test
    fun `retired events are skipped by aggregates and projections`() {
        val schema = newSchema()
        val before = PostgresEventStore(
            dataSource, sampleEvents + eventTypes { event<AddressChangedV1>("address-changed") }, schema,
        )
        val stream = StreamId("account", id)
        val noise = List(5) { NewEvent(AddressChangedV1("somewhere")) }
        before.append(stream, null, noise + NewEvent(AccountOpened("Ada")) + noise + NewEvent(MoneyDeposited(5)) + noise)

        val types = sampleEvents + eventTypes { retired("address-changed") }
        val after = TestStore(
            PostgresEventStore(dataSource, types, schema), PostgresProjectionStore(dataSource, types, schema),
        )
        assertThat(before.storedEventTypes()).containsExactly(
            StoredEventType("account-opened", 1), StoredEventType("address-changed", 1), StoredEventType("money-deposited", 1),
        )
        assertThat(sampleEvents.unreadable(before.storedEventTypes())).containsExactly(StoredEventType("address-changed", 1))
        val balances = BalanceProjection(options = ProjectionOptions(batchSize = 2))
        ProjectionRunner(after.events, after.projections, listOf(balances)).runUntilIdle()

        assertThat(balances.balances).isEqualTo(mapOf(id to 5L))
        assertThat(after.projections.statuses().single().caughtUp).isTrue()
        assertThat(AggregateRepository(Account, after.events).handle(id, Deposit(1)).version).isEqualTo(18)
    }

    @Test
    fun `missing and outdated tables are recognised`() {
        val schema = PostgresSchema(tablePrefix = TestDatabase.uniquePrefix())
        assertThatThrownBy { schema.verify(dataSource) }.hasMessageContaining("missing or outdated")
        schema.migrate(dataSource)
        schema.verify(dataSource)
        PostgresSchema("bank", "c_").also { it.migrate(dataSource) }.verify(dataSource)
        jdbc.execute("ALTER TABLE ${schema.tablePrefix}event DROP COLUMN event_id")
        assertThatThrownBy { schema.verify(dataSource) }.hasMessageContaining("missing or outdated")
    }

    @Test
    fun `replaced events stay in the archive`() {
        val schema = newSchema()
        val store = postgresStore(schema).events
        val accounts = AggregateRepository(Account, store)
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(id, Deposit(5))
        store.replaceStream(accounts.streamId(id)) { it.take(1).map { event -> event.toNewEvent() } }

        val archived = jdbc.queryForList(
            "SELECT event_type FROM ${schema.tablePrefix}event_archive WHERE generation = 0 ORDER BY version",
            String::class.java,
        )
        assertThat(archived).containsExactly("account-opened", "money-deposited")
    }

    @Test
    fun `joins a surrounding Spring transaction`() {
        val schema = newSchema()
        val transactionManager = JdbcTransactionManager(dataSource)
        val store = PostgresEventStore(dataSource, sampleEvents, schema, transactionManager)
        val accounts = AggregateRepository(Account, store)
        val committed = mutableListOf<StreamId>()
        store.addCommitListener { committed += it }

        TransactionTemplate(transactionManager).execute { status ->
            accounts.handle(id, OpenAccount("Ada"))
            status.setRollbackOnly()
        }
        assertThat(accounts.load(id).exists).isFalse()

        TransactionTemplate(transactionManager).execute {
            accounts.handle(id, OpenAccount("Ada"))
            assertThat(committed).isEmpty()
        }
        assertThat(accounts.load(id).exists).isTrue()
        assertThat(committed).containsExactly(accounts.streamId(id))
    }

    @Test
    fun `tables can live in their own schema and migrations can be repeated`() {
        val first = PostgresSchema("bank", "a_")
        val second = PostgresSchema("bank", "b_")
        repeat(2) { listOf(first, second).forEach { it.migrate(dataSource) } }

        AggregateRepository(Account, postgresStore(first).events).handle(id, OpenAccount("Ada"))

        assertThat(jdbc.queryForObject("SELECT count(*) FROM bank.a_event", Int::class.java)).isEqualTo(1)
        assertThat(jdbc.queryForObject("SELECT count(*) FROM bank.b_event", Int::class.java)).isZero()
    }

    @Test
    fun `refuses names that are not plain identifiers`() {
        assertThatThrownBy { PostgresSchema(tablePrefix = "es_; DROP TABLE x") }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { PostgresSchema(schema = "a.b") }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { PostgresSchema(tablePrefix = "p".repeat(33)) }.isInstanceOf(IllegalArgumentException::class.java)
    }
}
