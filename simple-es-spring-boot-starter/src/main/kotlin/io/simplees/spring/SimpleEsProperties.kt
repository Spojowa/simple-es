package io.simplees.spring

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.bind.DefaultValue
import java.time.Duration

/**
 * @property schema database schema of the tables; the connection's default if not set
 * @property tablePrefix start of every table name
 * @property migrate create and update the tables at startup
 */
@ConfigurationProperties("simple-es")
data class SimpleEsProperties(
    val schema: String?,
    @DefaultValue("es_") val tablePrefix: String,
    @DefaultValue("true") val migrate: Boolean,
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
