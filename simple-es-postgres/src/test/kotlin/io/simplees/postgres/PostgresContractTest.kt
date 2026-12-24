package io.simplees.postgres

import io.simplees.testing.EventStoreContract
import io.simplees.testing.ProjectionContract
import io.simplees.testing.RaceContract
import io.simplees.testing.StoreMigrationContract
import io.simplees.testing.TestDatabase
import io.simplees.testing.TestStore
import io.simplees.testing.sampleEvents
import javax.sql.DataSource

internal fun newSchema() = PostgresSchema(tablePrefix = TestDatabase.uniquePrefix()).also { it.migrate(TestDatabase.dataSource) }

internal fun postgresStore(
    schema: PostgresSchema = newSchema(),
    dataSource: DataSource = TestDatabase.dataSource,
) = TestStore(
    PostgresEventStore(dataSource, sampleEvents, schema),
    PostgresProjectionStore(dataSource, sampleEvents, schema),
)

class PostgresEventStoreTest : EventStoreContract() {
    override fun createStore() = postgresStore()
}

class PostgresRaceTest : RaceContract() {
    override fun createStore() = postgresStore()
}

class PostgresProjectionTest : ProjectionContract() {
    override fun createStore() = postgresStore()
}

class PostgresStoreMigrationTest : StoreMigrationContract() {
    override fun createStore() = postgresStore()
}
