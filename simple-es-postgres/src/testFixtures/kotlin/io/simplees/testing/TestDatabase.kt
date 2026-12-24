package io.simplees.testing

import com.zaxxer.hikari.HikariDataSource
import org.testcontainers.postgresql.PostgreSQLContainer
import java.util.concurrent.atomic.AtomicInteger

/** One PostgreSQL container per JVM. Tests stay apart by using their own table prefix. */
object TestDatabase {
    // Durability is irrelevant here, and waiting for the disk is most of the time a test takes.
    val container: PostgreSQLContainer = PostgreSQLContainer(System.getProperty("postgres.image", "postgres:15-alpine"))
        .withCommand("postgres", "-c", "fsync=off", "-c", "synchronous_commit=off", "-c", "max_connections=200")
        .also { it.start() }

    val dataSource by lazy {
        HikariDataSource().apply {
            jdbcUrl = container.jdbcUrl
            username = container.username
            password = container.password
            maximumPoolSize = 30
        }
    }

    private val counter = AtomicInteger()

    fun uniquePrefix() = "t${counter.incrementAndGet()}_"
}
