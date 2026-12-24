package io.simplees.testing

import io.simplees.core.projection.ProjectionStore
import io.simplees.core.store.SealableEventStore
import io.simplees.samples.bankingEvents
import io.simplees.samples.courseEvents

/** One empty event store with its projections. */
class TestStore(
    val events: SealableEventStore,
    val projections: ProjectionStore,
)

val sampleEvents = bankingEvents + courseEvents

/** Polls until [condition] holds. */
fun await(what: String, seconds: Long = 10, condition: () -> Boolean) {
    val deadline = System.nanoTime() + seconds * 1_000_000_000
    while (!condition()) {
        check(System.nanoTime() < deadline) { "Timed out waiting until $what" }
        Thread.sleep(10)
    }
}
