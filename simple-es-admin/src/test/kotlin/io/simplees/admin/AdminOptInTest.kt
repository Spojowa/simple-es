package io.simplees.admin

import io.simplees.core.EventTypes
import io.simplees.samples.bankingEvents
import io.simplees.spring.SimpleEsAutoConfiguration
import io.simplees.testing.TestDatabase
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration
import org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration
import org.springframework.boot.test.context.FilteredClassLoader
import org.springframework.boot.test.context.runner.WebApplicationContextRunner
import org.springframework.mock.web.MockHttpServletRequest
import org.springframework.mock.web.MockHttpServletResponse
import org.springframework.security.web.SecurityFilterChain

class AdminOptInTest {
    private val context = WebApplicationContextRunner()
        .withConfiguration(
            AutoConfigurations.of(
                DataSourceAutoConfiguration::class.java, DataSourceTransactionManagerAutoConfiguration::class.java,
                SimpleEsAutoConfiguration::class.java, SimpleEsAdminAutoConfiguration::class.java,
            ),
        )
        .withBean(EventTypes::class.java, { bankingEvents })
        .withPropertyValues(
            "spring.datasource.url=${TestDatabase.container.jdbcUrl}", "spring.datasource.username=${TestDatabase.container.username}",
            "spring.datasource.password=${TestDatabase.container.password}", "simple-es.table-prefix=${TestDatabase.uniquePrefix()}",
        )
    private val enabled = context.withPropertyValues("simple-es.admin.enabled=true")
    private val withoutSecurity = enabled.withClassLoader(FilteredClassLoader(SecurityFilterChain::class.java))

    @Test
    fun `is off unless enabled`() {
        context.run { assertThat(it).hasNotFailed().doesNotHaveBean(AdminController::class.java) }
        enabled.run { assertThat(it).hasNotFailed().hasSingleBean(AdminController::class.java) }
    }

    @Test
    fun `without Spring Security it has to be allowed explicitly`() {
        withoutSecurity.run { assertThat(it.startupFailure).rootCause().hasMessageContaining("needs Spring Security") }
        withoutSecurity.withPropertyValues("simple-es.admin.unsecured=true").run { assertThat(it).hasNotFailed() }
    }

    @Test
    fun `without Spring Security only the same machine can look and nobody can act`() {
        val access = AdminAccess(SimpleEsAdminProperties(true, "/simple-es", "V", "A", unsecured = true), secured = false)
        fun allowed(method: String = "GET", change: MockHttpServletRequest.() -> Unit = {}): Boolean {
            val request = MockHttpServletRequest(method, "/simple-es/api/info").apply(change)
            request.addHeader(AdminAccess.REQUEST_HEADER, "1")
            return access.preHandle(request, MockHttpServletResponse(), Any())
        }

        assertThat(allowed()).isTrue()
        assertThat(allowed { remoteAddr = "10.0.0.5" }).isFalse()
        assertThat(allowed { serverName = "evil.example" }).describedAs("DNS rebinding").isFalse()
        assertThat(allowed { addHeader("X-Forwarded-For", "10.0.0.5") }).describedAs("behind a proxy").isFalse()
        assertThat(allowed(method = "POST")).isFalse()
    }
}
