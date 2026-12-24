package io.simplees.spring

import io.simplees.core.EventTypes
import io.simplees.core.store.EventStore
import java.time.Duration
import org.slf4j.LoggerFactory
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.bind.DefaultValue

/**
 * @property schema database schema of the tables; the connection's default if not set
 * @property tablePrefix start of every table name
 * @property migrate create and update the tables at startup; if not, it is only checked that they are up to date
 * @property eventTypeCheck what to do at startup when the database holds events this application cannot read
 */
@ConfigurationProperties("simple-es")
data class SimpleEsProperties(
    val schema: String?,
    @DefaultValue("es_") val tablePrefix: String,
    @DefaultValue("true") val migrate: Boolean,
    @DefaultValue("WARN") val eventTypeCheck: EventTypeCheck,
    @DefaultValue val projections: Projections,
    @DefaultValue val metrics: Metrics,
) {
    /** @property interval how often the state of the projections is read from the database */
    data class Metrics(@DefaultValue("15s") val interval: Duration)

    /**
     * @property enabled process projections in this application instance
     * @property pollInterval how often to look for work that no commit in this instance has announced
     * @property maxConcurrency most streams processed at once, each using one database connection
     */
    data class Projections(
        @DefaultValue("true") val enabled: Boolean,
        @DefaultValue("5s") val pollInterval: Duration,
        @DefaultValue("4") val maxConcurrency: Int,
    )
}

enum class EventTypeCheck {
    OFF,

    /** Log an error. The right choice when old instances may restart while a new version is being deployed. */
    WARN,

    /** Refuse to start. */
    FAIL,
    ;

    internal fun verify(types: EventTypes, store: EventStore) {
        if (this == OFF) return
        val unreadable = types.unreadable(store.storedEventTypes())
        if (unreadable.isEmpty()) return
        val message = "The database holds events this application cannot read: " +
            unreadable.joinToString { "${it.name} (schema version ${it.schemaVersion})" }
        check(this != FAIL) { message }
        LoggerFactory.getLogger(javaClass).error(message)
    }
}
