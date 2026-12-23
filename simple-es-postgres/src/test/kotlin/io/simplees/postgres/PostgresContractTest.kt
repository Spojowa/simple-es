package io.simplees.postgres

import io.simplees.testing.EventStoreContract
import io.simplees.testing.ProjectionContract
import io.simplees.testing.StoreMigrationContract
import io.simplees.testing.TestDatabase
import io.simplees.testing.TestStore
import io.simplees.testing.sampleEvents

internal fun newSchema() = PostgresSchema(tablePrefix = TestDatabase.uniquePrefix()).also { it.migrate(TestDatabase.dataSource) }

internal fun postgresStore(schema: PostgresSchema = newSchema()) = TestStore(
    PostgresEventStore(TestDatabase.dataSource, sampleEvents, schema),
    PostgresProjectionStore(TestDatabase.dataSource, sampleEvents, schema),
)

class PostgresEventStoreTest : EventStoreContract() {
    override fun createStore() = postgresStore()
}

class PostgresProjectionTest : ProjectionContract() {
    override fun createStore() = postgresStore()
}

class PostgresStoreMigrationTest : StoreMigrationContract() {
    override fun createStore() = postgresStore()
}
