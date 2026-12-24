package io.simplees.admin

import io.simplees.core.AggregateRepository
import io.simplees.core.EventMetadata
import io.simplees.core.PersonalDataEraser
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.store.EventStore
import io.simplees.samples.Account
import io.simplees.samples.AccountCommand
import io.simplees.samples.AccountEvent
import io.simplees.samples.AccountOpened
import io.simplees.samples.AccountState
import io.simplees.samples.BalanceProjection
import io.simplees.samples.Deposit
import io.simplees.samples.OpenAccount
import io.simplees.samples.bankingEvents
import io.simplees.testing.TestDatabase
import io.simplees.testing.await
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.SpringBootConfiguration
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.annotation.Bean
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.security.config.Customizer
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.core.userdetails.User
import org.springframework.security.provisioning.InMemoryUserDetailsManager
import org.springframework.security.web.SecurityFilterChain
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.web.client.RestClient
import java.util.UUID

/** With Spring Security that itself lets everybody through, so that only the rules of this module are at work. */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = [
        "simple-es.admin.enabled=true", "simple-es.admin.path=/internal/es", "simple-es.projections.poll-interval=100ms",
        "spring.jackson.property-naming-strategy=SNAKE_CASE", // Must not matter.
    ],
)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AdminTest(
    @param:Autowired private val accounts: AggregateRepository<AccountCommand, AccountState, AccountEvent>,
    @param:Autowired private val projections: ProjectionStore,
) {
    @SpringBootConfiguration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    open class Application {
        @Bean fun events() = bankingEvents
        @Bean fun accounts(store: EventStore) = AggregateRepository(Account, store)
        @Bean fun balances() = BalanceProjection(options = ProjectionOptions(startPaused = true))
        @Bean fun eraser(store: EventStore) = PersonalDataEraser(store) { if (it is AccountOpened) it.copy(owner = "erased") else it }
        @Bean fun users() = InMemoryUserDetailsManager(
            User.withUsername("viewer").password("{noop}test").roles("SIMPLE_ES_VIEWER").build(),
            User.withUsername("admin").password("{noop}test").roles("SIMPLE_ES_ADMIN").build(),
            User.withUsername("other").password("{noop}test").roles("USER").build(),
        )

        @Bean fun security(http: HttpSecurity): SecurityFilterChain = http.httpBasic(Customizer.withDefaults())
            .csrf { it.disable() }.authorizeHttpRequests { it.anyRequest().permitAll() }.build()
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

    @LocalServerPort
    private var port = 0

    private fun get(path: String, user: String? = "viewer"): ResponseEntity<String> = client().get().uri("/internal/es$path")
        .headers { if (user != null) it.setBasicAuth(user, "test") }.retrieve().toEntity(String::class.java)

    private fun post(path: String, body: String, user: String = "admin", header: Boolean = true) =
        client().post().uri("/internal/es/api$path").headers {
            it.setBasicAuth(user, "test")
            if (header) it.add(AdminAccess.REQUEST_HEADER, "1")
        }.contentType(MediaType.APPLICATION_JSON).body(body).retrieve().toEntity(String::class.java)

    private fun client() = RestClient.builder().baseUrl("http://localhost:$port").defaultStatusHandler({ true }, { _, _ -> }).build()

    @Test
    fun `only the right roles get in`() {
        val pause = """{"projection":"balances@v1","action":"PAUSE"}"""

        for (path in listOf("/", "/index.html", "/api/info", "/api/events")) {
            assertThat(get(path, user = null).statusCode.value()).describedAs(path).isEqualTo(401)
            assertThat(get(path, user = "other").statusCode.value()).describedAs(path).isEqualTo(403)
            assertThat(get(path, user = "viewer").statusCode.value()).describedAs(path).isEqualTo(200)
            assertThat(get(path, user = "admin").statusCode.value()).describedAs(path).isEqualTo(200)
        }
        assertThat(post("/projections", pause, user = "viewer").statusCode.value()).isEqualTo(403)
        assertThat(post("/projections", pause, header = false).statusCode.value()).describedAs("another site").isEqualTo(403)
        assertThat(get("/api/info", user = "viewer").body).contains("\"canAct\":false")
        assertThat(get("/api/info", user = "admin").body).contains("\"canAct\":true")
    }

    @Test
    fun `serves the interface and nothing else`() {
        val page = get("/")

        assertThat(page.body).contains("<html").contains("import(\"./_app/").doesNotContain("\"/_app/")
        val script = Regex("_app/immutable/entry/start[^\"]+").find(page.body!!)!!.value
        assertThat(get("/$script").headers.cacheControl).contains("max-age")
        assertThat(page.headers.getFirst("X-Frame-Options")).isEqualTo("DENY")
        assertThat(client().get().uri("/index.html").retrieve().toBodilessEntity().statusCode.value()).isEqualTo(404)
        assertThat(get("/../../application.properties").statusCode.is2xxSuccessful).isFalse()
    }

    @Test
    fun `shows aggregates, their states and their events`() {
        val id = UUID.randomUUID()
        accounts.handle(id, OpenAccount("Ada"), mapOf(EventMetadata.CORRELATION_ID to "request-$id"))
        accounts.handle(id, Deposit(10))

        assertThat(get("/api/aggregates?type=account&id=$id").body).contains("\"version\":2")
        assertThat(get("/api/aggregate?id=$id").body).contains("\"hasState\":true")
        assertThat(get("/api/aggregate?id=${UUID.randomUUID()}").statusCode.value()).isEqualTo(404)
        assertThat(get("/api/state?type=account&id=$id&version=1").body).contains("\\\"balance\\\" : 0", "\\\"owner\\\" : \\\"Ada\\\"", "\"version\":1")
        assertThat(get("/api/state?type=account&id=$id&version=2").body).contains("\\\"balance\\\" : 10")
        assertThat(get("/api/events?correlationId=request-$id").body).contains("account-opened").doesNotContain("money-deposited")
        assertThat(get("/api/events?aggregateId=$id&version=2").body).contains("\\\"amount\\\" : 10")
        assertThat(get("/api/events?id=not-a-uuid").statusCode.value()).isEqualTo(400)
    }

    @Test
    fun `administers projections, erases personal data, and logs it`() {
        val id = UUID.randomUUID()
        accounts.handle(id, OpenAccount("Secret"))
        assertThat(get("/api/projections").body).contains("\"paused\":true")

        assertThat(post("/projections", """{"projection":"balances@v1","action":"RESUME"}""").statusCode.value()).isEqualTo(200)
        await("the launched projection has caught up") { projections.statuses().single().let { !it.paused && it.pendingTasks == 0L } }
        val refused = post("/projections", """{"projection":"balances@v1","action":"RETIRE"}""")
        assertThat(refused.statusCode.value()).isEqualTo(422)
        assertThat(refused.body).contains("is live")
        assertThat(post("/erase", """{"stream":"account/$id"}""").statusCode.value()).isEqualTo(200)

        assertThat(get("/api/events?aggregateId=$id").body).contains("erased").doesNotContain("Secret")
        assertThat(get("/api/log").body).contains("ERASE", "account/$id", "RESUME", "RETIRE", "is live", "\"username\":\"admin\"")
    }
}
