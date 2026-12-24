package io.simplees.postgres

import liquibase.integration.spring.SpringLiquibase
import org.springframework.core.io.DefaultResourceLoader
import org.springframework.jdbc.core.JdbcTemplate
import javax.sql.DataSource

/**
 * Where the tables live.
 *
 * @property schema database schema, or null for the connection's default
 * @property tablePrefix start of every table name; stores with different prefixes can share a schema
 */
data class PostgresSchema(val schema: String? = null, val tablePrefix: String = "es_") {
    init {
        // These end up in SQL text, so nothing but plain identifiers is allowed.
        require(schema == null || IDENTIFIER.matches(schema)) { "Invalid schema name '$schema'" }
        require(tablePrefix.isEmpty() || IDENTIFIER.matches(tablePrefix)) { "Invalid table prefix '$tablePrefix'" }
        require(tablePrefix.length <= MAX_PREFIX) { "Table prefix is longer than $MAX_PREFIX characters" }
    }

    internal val tables = if (schema == null) tablePrefix else "$schema.$tablePrefix"

    /** Creates or updates the tables with Liquibase. Each prefix has its own change log table. */
    fun migrate(dataSource: DataSource) {
        if (schema != null) JdbcTemplate(dataSource).execute("CREATE SCHEMA IF NOT EXISTS $schema")
        SpringLiquibase().also {
            it.dataSource = dataSource
            it.resourceLoader = DefaultResourceLoader(PostgresSchema::class.java.classLoader)
            it.changeLog = CHANGELOG
            it.defaultSchema = schema
            it.databaseChangeLogTable = "${tablePrefix}changelog"
            it.databaseChangeLogLockTable = "${tablePrefix}changelog_lock"
            it.setChangeLogParameters(mapOf("es.tables" to tables, "es.prefix" to tablePrefix))
        }.afterPropertiesSet()
    }

    /**
     * Fails unless the tables are there in the version this library needs. For applications that create and update
     * them by other means than [migrate].
     */
    fun verify(dataSource: DataSource) {
        val upToDate = JdbcTemplate(dataSource).queryForObject(
            "SELECT count(*) FROM pg_attribute WHERE attrelid = to_regclass(?) AND attname = ? AND NOT attisdropped",
            Int::class.java, "${tables}$NEWEST_TABLE", NEWEST_COLUMN,
        ) == 1
        check(upToDate) { "The tables '$tables*' are missing or outdated; apply $CHANGELOG before starting" }
    }

    companion object {
        /** Added by the last change set. */
        private const val NEWEST_TABLE = "admin_log"
        private const val NEWEST_COLUMN = "entry_id"

        /** Include this in your own change log, with `es.tables` and `es.prefix` set, instead of calling [migrate]. */
        const val CHANGELOG = "classpath:db/changelog/simple-es/changelog.sql"

        // PostgreSQL cuts identifiers at 63 characters; the longest suffix is 31.
        private const val MAX_PREFIX = 32
        private val IDENTIFIER = Regex("[a-z_][a-z0-9_]*")
    }
}
