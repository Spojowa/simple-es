package io.simplees.admin

import io.simplees.core.AggregateRepository
import io.simplees.core.memory.InMemoryEventStore
import io.simplees.core.migration.StoreMigration
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.store.EventStore
import io.simplees.core.store.SealableEventStore
import io.simplees.samples.Account
import io.simplees.samples.OpenAccount
import io.simplees.samples.bankingEvents
import io.simplees.testing.TestDatabase
import io.simplees.testing.await
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.SpringBootConfiguration
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.context.annotation.Bean
import org.springframework.dao.QueryTimeoutException
import org.springframework.http.MediaType
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.security.test.context.support.WithMockUser
import org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import java.util.UUID

/** With the default rules of Spring Security, including its protection against forged requests. */
@SpringBootTest(properties = ["simple-es.admin.enabled=true", "simple-es.projections.poll-interval=100ms"])
@AutoConfigureMockMvc
@WithMockUser(username = "ada", roles = ["SIMPLE_ES_ADMIN"])
class AdminMigrationTest(
    @param:Autowired private val mvc: MockMvc,
    @param:Autowired private val store: EventStore,
    @param:Autowired private val projections: ProjectionStore,
    @param:Autowired private val migration: StoreMigration,
    @param:Autowired private val jdbc: JdbcTemplate,
) {
    @SpringBootConfiguration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    open class Application {
        private val target = InMemoryEventStore(bankingEvents)

        @Bean fun events() = bankingEvents
        @Bean fun migration(store: EventStore, projections: ProjectionStore) = StoreMigration(
            "to-memory", store as SealableEventStore, projections, target, ProjectionOptions(startPaused = true),
        )
        @Bean fun replication(migration: StoreMigration) = migration.replication
    }

    companion object {
        @JvmStatic
        @DynamicPropertySource
        fun database(registry: DynamicPropertyRegistry) {
            val prefix = TestDatabase.uniquePrefix()
            registry.add("spring.datasource.url") { TestDatabase.container.jdbcUrl }
            registry.add("spring.datasource.username") { TestDatabase.container.username }
            registry.add("spring.datasource.password") { TestDatabase.container.password }
            registry.add("simple-es.table-prefix") { prefix }
        }
    }

    private fun act(path: String, body: String, token: Boolean = true): Int {
        val request = post("/simple-es/api/$path").contentType(MediaType.APPLICATION_JSON).content(body)
            .header(AdminAccess.REQUEST_HEADER, "1")
        return mvc.perform(if (token) request.with(csrf()) else request).andReturn().response.status
    }

    private fun migrations() = mvc.perform(get("/simple-es/api/migrations")).andReturn().response.contentAsString

    @Test
    fun `starts a migration and switches over`() {
        AggregateRepository(Account, store).handle(UUID.randomUUID(), OpenAccount("Ada"))
        val replication = migration.replication.id
        await("the replication is registered") { projections.status(replication) != null }
        assertThat(migrations()).contains("to-memory", "\"storeState\":\"ACTIVE\"", "\"paused\":true")
        assertThat(mvc.perform(get("/simple-es/api/info")).andReturn().response.contentAsString)
            .contains("X-CSRF-TOKEN", "\"hasMigrations\":true")

        val start = """{"projection":"$replication","action":"RESUME"}"""
        assertThat(act("projections", start, token = false)).isEqualTo(403)
        assertThat(act("projections", start)).isEqualTo(200)
        await("everything is copied") { projections.status(replication)!!.let { it.backfilled && it.pendingTasks == 0L } }
        assertThat(act("cut-over", """{"migration":"unknown"}""")).isEqualTo(422)
        assertThat(act("cut-over", """{"migration":"to-memory"}""")).isEqualTo(200)

        assertThat(migrations()).contains("\"storeState\":\"MIGRATED\"")
    }

    @Test
    fun `cancelled searches are recognised`() {
        val result = runCatching { jdbc.execute("SET statement_timeout = 20; SELECT pg_sleep(1)") }
        jdbc.execute("RESET statement_timeout")

        assertThat(result.exceptionOrNull()).isInstanceOf(QueryTimeoutException::class.java)
    }
}
