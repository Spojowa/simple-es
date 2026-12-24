package io.simplees.examples.support

import com.zaxxer.hikari.HikariDataSource
import org.slf4j.bridge.SLF4JBridgeHandler
import org.testcontainers.postgresql.PostgreSQLContainer
import javax.sql.DataSource

/** Runs [block] with a new PostgreSQL in Docker, which is removed afterwards. */
fun <T> withPostgres(block: (DataSource) -> T): T {
    SLF4JBridgeHandler.removeHandlersForRootLogger()
    SLF4JBridgeHandler.install()
    return PostgreSQLContainer("postgres:15-alpine").use { container ->
        container.start()
        HikariDataSource().use { dataSource ->
            dataSource.jdbcUrl = container.jdbcUrl
            dataSource.username = container.username
            dataSource.password = container.password
            block(dataSource)
        }
    }
}

/** Waits for something that happens in the background. */
fun await(what: String, condition: () -> Boolean) {
    val deadline = System.nanoTime() + 20_000_000_000
    while (!condition()) {
        check(System.nanoTime() < deadline) { "Timed out waiting until $what" }
        Thread.sleep(20)
    }
}
