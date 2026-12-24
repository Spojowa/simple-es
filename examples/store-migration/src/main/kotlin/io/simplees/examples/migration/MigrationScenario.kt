package io.simplees.examples.migration

import io.simplees.core.AggregateRepository
import io.simplees.core.NewEvent
import io.simplees.core.migration.StoreMigration
import io.simplees.core.migration.SwitchableEventStore
import io.simplees.core.projection.ProjectionRunner
import io.simplees.core.store.StoreSealedException
import io.simplees.examples.support.await
import io.simplees.postgres.PostgresEventStore
import io.simplees.postgres.PostgresProjectionStore
import io.simplees.postgres.PostgresSchema
import org.springframework.jdbc.core.JdbcTemplate
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource
import kotlin.concurrent.thread

/** Moves an application to a new store while it is being used. */
class MigrationScenario(private val dataSource: DataSource) {
    private val oldSchema = PostgresSchema(tablePrefix = "es_").also { it.migrate(dataSource) }
    private val newSchema = PostgresSchema(tablePrefix = "es2_").also { it.migrate(dataSource) }
    private val oldStore = PostgresEventStore(dataSource, parcelEvents, oldSchema)
    private val newStore = PostgresEventStore(dataSource, parcelEvents, newSchema)

    /** All the application ever sees. It follows the switch without a restart. */
    val parcels = AggregateRepository(Parcel, SwitchableEventStore(oldStore, newStore))

    private val migration = StoreMigration(
        "remove-pings", oldStore, PostgresProjectionStore(dataSource, parcelEvents, oldSchema), newStore,
        transform = ::withoutPings,
    )
    private val replication = ProjectionRunner(
        oldStore, PostgresProjectionStore(dataSource, parcelEvents, oldSchema), listOf(migration.replication),
    )

    private val ids = List(50) { UUID.randomUUID() }
    private val scansPerParcel = ids.associateWith { AtomicInteger() }
    val refusedDuringCutOver = AtomicInteger()

    fun createHistory() {
        for (id in ids) {
            parcels.handle(id, SendParcel("recipient"))
            val pings = List(40) { NewEvent(LocationPinged(52.0 + it, 13.0)) }
            oldStore.append(parcels.streamId(id), expected = null, pings)
        }
    }

    fun run(log: (String) -> Unit) {
        val stopped = AtomicBoolean()
        val users = ids.chunked(ids.size / 4 + 1).map { mine -> thread { scanUntil(stopped, mine) } }
        try {
            log("Copying in the background while parcels are being scanned")
            replication.start()
            await("existing parcels are copied") { count("es2_stream") == ids.size }
            log("  old store: ${count("es_event")} events, new store: ${count("es2_event")}")

            log("Switching")
            migration.cutOver()
            log("  the old store is now ${oldStore.state()}")
            val atSwitch = count("es2_event")
            await("the application writes to the new store") { count("es2_event") > atSwitch + 20 }
        } finally {
            stopped.set(true)
            users.forEach { it.join() }
            replication.close()
        }
    }

    private fun scanUntil(stopped: AtomicBoolean, parcelIds: List<UUID>) {
        while (!stopped.get()) {
            val id = parcelIds.random()
            // For a moment nothing can be written. Waiting and trying again is all an application has to do.
            while (true) {
                try {
                    // A scan is valid whatever else happened to the parcel, so it may simply be decided again.
                    parcels.handle(id, ScanParcel("depot"), attempts = 100)
                    break
                } catch (_: StoreSealedException) {
                    refusedDuringCutOver.incrementAndGet()
                    Thread.sleep(10)
                }
            }
            scansPerParcel.getValue(id).incrementAndGet()
        }
    }

    fun totalScans() = scansPerParcel.values.sumOf { it.get() }

    fun lostScans() = scansPerParcel.entries.sumOf { (id, made) -> made.get() - parcels.load(id).state.scans.size }

    fun count(table: String): Int =
        JdbcTemplate(dataSource).queryForObject("SELECT count(*) FROM $table", Int::class.java)!!
}
