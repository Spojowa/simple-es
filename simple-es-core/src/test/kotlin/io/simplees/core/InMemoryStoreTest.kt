package io.simplees.core

import io.simplees.core.memory.InMemoryEventStore
import io.simplees.testing.EventStoreContract
import io.simplees.testing.ProjectionContract
import io.simplees.testing.RaceContract
import io.simplees.testing.StoreMigrationContract
import io.simplees.testing.TestStore
import io.simplees.testing.sampleEvents

private fun inMemoryStore() = InMemoryEventStore(sampleEvents).let { TestStore(it, it) }

class InMemoryEventStoreTest : EventStoreContract() {
    override fun createStore() = inMemoryStore()
}

class InMemoryRaceTest : RaceContract() {
    override fun createStore() = inMemoryStore()
}

class InMemoryProjectionTest : ProjectionContract() {
    override fun createStore() = inMemoryStore()
}

class InMemoryStoreMigrationTest : StoreMigrationContract() {
    override fun createStore() = inMemoryStore()
}
