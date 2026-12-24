package io.simplees.postgres

import io.simplees.core.AggregateRepository
import io.simplees.core.EventMetadata
import io.simplees.samples.Account
import io.simplees.samples.Course
import io.simplees.samples.CreateCourse
import io.simplees.samples.Deposit
import io.simplees.samples.OpenAccount
import io.simplees.testing.TestDatabase
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class PostgresAdministrationTest {
    private val schema = newSchema()
    private val store = postgresStore(schema).events
    private val accounts = AggregateRepository(Account, store)
    private val courses = AggregateRepository(Course, store)
    private val administration = PostgresAdministration(TestDatabase.dataSource, schema)

    @Test
    fun `finds streams`() {
        val ids = List(5) { UUID.randomUUID() }
        ids.forEach { accounts.handle(it, OpenAccount("owner")) }
        val course = UUID.randomUUID()
        courses.handle(course, CreateCourse("Kotlin", 1))

        assertThat(administration.aggregateTypes()).containsExactly("account", "course")
        val accountsOnly = StreamFilter(aggregateType = "account")
        val first = administration.streams(accountsOnly, limit = 3)
        val second = administration.streams(accountsOnly, before = first.last(), limit = 3)
        assertThat((first + second).map { it.stream.id }).isEqualTo(ids.reversed())
        assertThat(administration.streams(StreamFilter(id = course)).single().version).isEqualTo(1)
        assertThat(administration.streams(StreamFilter(from = first.first().createdAt))).hasSize(2)
        assertThat(administration.streams(StreamFilter(to = first.last().createdAt))).hasSize(2)
    }

    @Test
    fun `finds events`() {
        val id = UUID.randomUUID()
        accounts.handle(id, OpenAccount("Ada"))
        repeat(5) { accounts.handle(id, Deposit(it + 1L), mapOf(EventMetadata.CORRELATION_ID to "request-$it")) }
        courses.handle(UUID.randomUUID(), CreateCourse("Kotlin", 1))
        fun find(filter: EventFilter) = administration.events(filter)

        val deposits = EventFilter(type = "money-deposited")
        val first = administration.events(deposits, limit = 3)
        val second = administration.events(deposits, before = first.last().position, limit = 3)
        assertThat((first + second).map { it.version }).containsExactly(6, 5, 4, 3, 2)
        assertThat(first.first().payload).contains("\"amount\": 5")
        assertThat(find(EventFilter())).hasSize(7)
        assertThat(find(EventFilter(id = first.first().id))).containsExactly(first.first())
        assertThat(find(EventFilter(correlationId = "request-2")).single().version).isEqualTo(4)
        val cause = first.first().id.toString()
        accounts.handle(id, Deposit(9), mapOf(EventMetadata.CORRELATION_ID to cause))
        assertThat(find(EventFilter(correlationId = cause)).map { it.version }).containsExactly(7, 6)
        assertThat(find(EventFilter(aggregateType = "course")).single().type.name).isEqualTo("course-created")
        assertThat(find(EventFilter(aggregateId = id, version = 1)).single().type.name).isEqualTo("account-opened")
        assertThat(find(EventFilter(to = first.last().recordedAt, aggregateId = id))).hasSize(3)
        assertThat(find(EventFilter(from = Instant.now().plusSeconds(60)))).isEmpty()
        assertThat(find(EventFilter(type = "unknown"))).isEmpty()
    }

    @Test
    fun `remembers administrative actions`() {
        administration.log("ada", "REPLAY", "balances@v1")
        administration.log("grace", "SKIP", "balances@v1", error = "not failed")

        val (last, first) = administration.log()
        assertThat(first).matches { it.username == "ada" && it.error == null }
        assertThat(last).matches { it.username == "grace" && it.error == "not failed" }
        assertThat(administration.log(before = last.id)).containsExactly(first)
    }
}
