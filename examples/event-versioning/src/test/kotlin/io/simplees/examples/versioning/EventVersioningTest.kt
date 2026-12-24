package io.simplees.examples.versioning

import io.simplees.core.AggregateRepository
import io.simplees.core.SerializedEvent
import io.simplees.core.StreamId
import io.simplees.core.projection.ProjectionRunner
import io.simplees.examples.support.withPostgres
import io.simplees.postgres.PostgresEventStore
import io.simplees.postgres.PostgresProjectionStore
import io.simplees.postgres.PostgresSchema
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.util.UUID

class EventVersioningTest {
    /** Keep JSON of every released version in tests like this one, copied from the database. */
    @Test
    fun `old events can still be read`() {
        val created = SerializedEvent("customer-created", 1, """{"name":"Ada","address":"Main St 1, London"}""")
        assertThat(customerEvents.deserialize(created)).isEqualTo(CustomerRegistered("Ada", Address("Main St 1", "London")))

        val updated = SerializedEvent("profile-updated", 1, """{"name":"Ada","address":null}""")
        assertThat(customerEvents.deserialize(updated)).isEqualTo(ProfileUpdated("Ada", null))
    }

    @Test
    fun `splitting profile updates keeps the state and corrects the projection`(): Unit = withPostgres { dataSource ->
        val schema = PostgresSchema().also { it.migrate(dataSource) }
        val stream = StreamId("customer", UUID.randomUUID())
        writeWithFirstRelease(PostgresEventStore(dataSource, Before.events, schema), stream)
        val store = PostgresEventStore(dataSource, customerEvents, schema)
        val customers = AggregateRepository(Customer, store)
        val counter = MoveCounter()
        val projections = ProjectionRunner(store, PostgresProjectionStore(dataSource, customerEvents, schema), listOf(counter))
        projections.runUntilIdle()
        val before = store.read(stream).events
        val stateBefore = customers.load(stream.id).state
        assertThat(counter.moves[stream.id]).isZero()

        assertThat(splitProfileUpdates(store)).isEqualTo(1)
        assertThat(splitProfileUpdates(store)).isZero()
        projections.runUntilIdle()

        val after = store.read(stream).events
        assertThat(after.map { it.event::class }).containsExactly(
            CustomerRegistered::class, CustomerMoved::class, CustomerRenamed::class, CustomerMoved::class,
        )
        assertThat(after.last().recordedAt).isEqualTo(before.last().recordedAt)
        assertThat(customers.load(stream.id).state).isEqualTo(stateBefore)
        assertThat(counter.moves[stream.id]).isEqualTo(2)
        customers.handle(stream.id, Move(Address("New St 3", "Bath")))
        projections.runUntilIdle()
        assertThat(counter.moves[stream.id]).isEqualTo(3)
    }
}
