package io.simplees.admin

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.bind.DefaultValue

/**
 * @property enabled serve the interface
 * @property path where to serve it
 * @property viewerRole Spring Security role that may look at everything, including the content of all events
 * @property adminRole role that may also change things
 * @property unsecured allow local use without Spring Security, for development: read-only, and only from the same machine
 */
@ConfigurationProperties("simple-es.admin")
data class SimpleEsAdminProperties(
    @DefaultValue("false") val enabled: Boolean,
    @DefaultValue("/simple-es") val path: String,
    @DefaultValue("SIMPLE_ES_VIEWER") val viewerRole: String,
    @DefaultValue("SIMPLE_ES_ADMIN") val adminRole: String,
    @DefaultValue("false") val unsecured: Boolean,
) {
    init {
        require(Regex("(/[A-Za-z0-9_-]+)+").matches(path)) { "simple-es.admin.path must look like /simple-es, not '$path'" }
    }
}
