package io.simplees.examples.versioning

import io.simplees.core.AggregateRepository
import io.simplees.core.NewEvent
import io.simplees.core.StreamId
import io.simplees.core.projection.ProjectionRunner
import io.simplees.examples.support.withPostgres
import io.simplees.postgres.PostgresEventStore
import io.simplees.postgres.PostgresProjectionStore
import io.simplees.postgres.PostgresSchema
import org.springframework.jdbc.core.JdbcTemplate
import java.util.UUID

fun main() = withPostgres { dataSource ->
    val schema = PostgresSchema().also { it.migrate(dataSource) }
    val jdbc = JdbcTemplate(dataSource)
    fun printTable(table: String) = jdbc.queryForList("SELECT version, event_type, schema_version, payload FROM $table ORDER BY version")
        .forEach { println("  ${it["version"]}. ${it["event_type"]} v${it["schema_version"]} ${it["payload"]}") }

    println("The first release stores a customer")
    val ada = StreamId("customer", UUID.randomUUID())
    writeWithFirstRelease(PostgresEventStore(dataSource, Before.events, schema), ada)
    printTable("es_event")

    println("\n1. Upcasting: the second release reads the same rows as its own events")
    val store = PostgresEventStore(dataSource, customerEvents, schema)
    val customers = AggregateRepository(Customer, store)
    val counter = MoveCounter()
    val projections = ProjectionRunner(
        store, PostgresProjectionStore(dataSource, customerEvents, schema), listOf(counter),
    )
    projections.runUntilIdle()
    store.read(ada).events.forEach { println("  ${it.version}. ${it.event}") }
    println("  state: ${customers.load(ada.id).state}")
    println("  moves counted: ${counter.moves[ada.id]}, because profile updates hide them")

    println("\n2. Replacing streams: profile updates become the events they should have been")
    println("  streams changed: ${splitProfileUpdates(store)}, on a second run: ${splitProfileUpdates(store)}")
    projections.runUntilIdle()
    printTable("es_event")
    println("  state: ${customers.load(ada.id).state}")
    println("  moves counted: ${counter.moves[ada.id]}, because the projection replayed this customer")

    println("\nThe original events are still in the archive")
    printTable("es_event_archive")
}

internal fun writeWithFirstRelease(store: PostgresEventStore, customer: StreamId) {
    store.append(
        customer,
        expected = null,
        listOf(
            NewEvent(Before.CustomerCreated("Ada Byron", "Main St 1, London")),
            NewEvent(Before.ProfileUpdated(address = "Side St 2, Ockham")),
            NewEvent(Before.ProfileUpdated(name = "Ada Lovelace", address = "St James's Square 12, London")),
        ),
    )
}
