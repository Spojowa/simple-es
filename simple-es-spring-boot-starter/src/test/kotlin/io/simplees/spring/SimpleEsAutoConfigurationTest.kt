package io.simplees.spring

import io.micrometer.core.instrument.MeterRegistry
import io.simplees.core.AggregateRepository
import io.simplees.core.EventTypes
import io.simplees.core.RecordedEvent
import io.simplees.core.memory.InMemoryEventStore
import io.simplees.core.projection.AggregateProjection
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.ProjectionRunner
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.store.EventStore
import io.simplees.samples.Account
import io.simplees.samples.AccountCommand
import io.simplees.samples.AccountEvent
import io.simplees.samples.AccountState
import io.simplees.samples.BalanceProjection
import io.simplees.samples.Course
import io.simplees.samples.CourseCommand
import io.simplees.samples.CourseEvent
import io.simplees.samples.CourseState
import io.simplees.samples.CreateCourse
import io.simplees.samples.Deposit
import io.simplees.samples.OpenAccount
import io.simplees.samples.RequestTransfer
import io.simplees.samples.Transfer
import io.simplees.samples.TransferCommand
import io.simplees.samples.TransferEvent
import io.simplees.samples.TransferProcess
import io.simplees.samples.TransferState
import io.simplees.samples.bankingEvents
import io.simplees.samples.courseEvents
import io.simplees.testing.TestDatabase
import io.simplees.testing.await
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.getBean
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.health.contributor.HealthIndicator
import org.springframework.boot.health.contributor.Status
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration
import org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration
import org.springframework.boot.jdbc.autoconfigure.JdbcTemplateAutoConfiguration
import org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration
import org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration
import org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.boot.transaction.autoconfigure.TransactionAutoConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

class SimpleEsAutoConfigurationTest {
    @Configuration(proxyBeanMethods = false)
    class BankApplication {
        @Bean fun banking() = bankingEvents
        @Bean fun courses() = courseEvents
        @Bean fun accounts(store: EventStore) = AggregateRepository(Account, store)
        @Bean fun transfers(store: EventStore) = AggregateRepository(Transfer, store)
        @Bean fun courseRepository(store: EventStore) = AggregateRepository(Course, store)
        @Bean fun balances() = BalanceProjection()
        @Bean fun transferProcess() = TransferProcess()
        @Bean fun bank(
            accounts: AggregateRepository<AccountCommand, AccountState, AccountEvent>,
            transfers: AggregateRepository<TransferCommand, TransferState, TransferEvent>,
            courses: AggregateRepository<CourseCommand, CourseState, CourseEvent>,
        ) = Bank(accounts, transfers, courses)
    }

    open class Bank(
        private val accounts: AggregateRepository<AccountCommand, AccountState, AccountEvent>,
        private val transfers: AggregateRepository<TransferCommand, TransferState, TransferEvent>,
        private val courses: AggregateRepository<CourseCommand, CourseState, CourseEvent>,
    ) {
        open fun deposit(account: UUID, amount: Long) = accounts.handle(account, Deposit(amount))
        open fun isOpen(account: UUID) = accounts.load(account).exists
        open fun transfer(id: UUID, from: UUID, to: UUID, amount: Long) = transfers.handle(id, RequestTransfer(from, to, amount))
        open fun transferState(id: UUID) = transfers.load(id).state
        open fun offerCourse(title: String) = courses.handle(UUID.randomUUID(), CreateCourse(title, 10))

        @Transactional
        open fun openTwo(first: UUID, second: UUID, fail: Boolean) {
            accounts.handle(first, OpenAccount("Ada"))
            accounts.handle(second, OpenAccount("Grace"))
            check(!fail) { "rollback" }
        }
    }

    private val context = ApplicationContextRunner()
        .withConfiguration(
            AutoConfigurations.of(
                DataSourceAutoConfiguration::class.java,
                DataSourceTransactionManagerAutoConfiguration::class.java,
                TransactionAutoConfiguration::class.java,
                JdbcTemplateAutoConfiguration::class.java,
                SimpleEsAutoConfiguration::class.java,
            ),
        )
        .withPropertyValues(
            "spring.datasource.url=${TestDatabase.container.jdbcUrl}",
            "spring.datasource.username=${TestDatabase.container.username}",
            "spring.datasource.password=${TestDatabase.container.password}",
        )

    @Test
    fun `an application only contributes its domain`() {
        context.withUserConfiguration(BankApplication::class.java)
            .withPropertyValues("simple-es.schema=starter", "simple-es.table-prefix=bank_", "simple-es.projections.poll-interval=1h")
            .run { app ->
                assertThat(app).hasNotFailed()
                val bank = app.getBean<Bank>()
                val ada = UUID.randomUUID()
                val grace = UUID.randomUUID()
                val transfer = UUID.randomUUID()

                bank.openTwo(ada, grace, fail = false)
                bank.deposit(ada, 100)
                bank.transfer(transfer, ada, grace, 30)
                bank.offerCourse("Kotlin")

                await("the transfer is completed") { bank.transferState(transfer) == TransferState.COMPLETED }
                val balances = app.getBean<BalanceProjection>().balances
                await("balances are projected") { balances == mapOf(ada to 70L, grace to 30L) }
                val events = app.getBean<JdbcTemplate>()
                    .queryForObject("SELECT count(*) FROM starter.bank_event", Int::class.java)
                assertThat(events).isGreaterThan(5)
            }
    }

    @Test
    fun `takes part in declarative transactions`() {
        context.withUserConfiguration(BankApplication::class.java)
            .withPropertyValues("simple-es.table-prefix=${TestDatabase.uniquePrefix()}")
            .run { app ->
                val bank = app.getBean<Bank>()
                val first = UUID.randomUUID()
                assertThatThrownBy { bank.openTwo(first, UUID.randomUUID(), fail = true) }.hasMessage("rollback")
                assertThat(bank.isOpen(first)).isFalse()
            }
    }

    @Test
    fun `processing projections can be left to other instances`() {
        context.withUserConfiguration(BankApplication::class.java)
            .withPropertyValues("simple-es.table-prefix=${TestDatabase.uniquePrefix()}", "simple-es.projections.enabled=false")
            .run { app ->
                assertThat(app).hasNotFailed().hasSingleBean(ProjectionRunner::class.java)
                assertThat(app.getBean<ProjectionStore>().statuses()).isEmpty()
            }
    }

    @Test
    fun `with Actuator there are metrics, health details and an endpoint`() {
        class FlakyProjection : AggregateProjection<AccountEvent>(Account, "flaky", options = ProjectionOptions(maxAttempts = 1)) {
            override fun project(id: UUID, events: List<RecordedEvent<AccountEvent>>) = error("injected failure")
            override fun reset(id: UUID) = Unit
        }
        context.withUserConfiguration(BankApplication::class.java)
            .withConfiguration(
                AutoConfigurations.of(
                    MetricsAutoConfiguration::class.java,
                    SimpleMetricsExportAutoConfiguration::class.java,
                    CompositeMeterRegistryAutoConfiguration::class.java,
                    EndpointAutoConfiguration::class.java,
                    SimpleEsActuatorAutoConfiguration::class.java,
                ),
            )
            .withBean(FlakyProjection::class.java, { FlakyProjection() })
            .withPropertyValues(
                "simple-es.table-prefix=${TestDatabase.uniquePrefix()}", "simple-es.metrics.interval=50ms",
                "management.endpoints.web.exposure.include=simplees",
            )
            .run { app ->
                assertThat(app).hasNotFailed()
                val registry = app.getBean<MeterRegistry>()
                app.getBean<Bank>().openTwo(UUID.randomUUID(), UUID.randomUUID(), fail = false)

                assertThat(registry.get("simple.es.events.appended").tag("aggregate", "account").counter().count()).isEqualTo(2.0)
                await("failures are measured") {
                    registry.find("simple.es.projection.failed").tag("projection", "flaky").gauge()?.value() == 2.0
                }
                assertThat(registry.get("simple.es.projection.oldest.pending.age").tag("projection", "flaky").gauge().value()).isZero()
                val health = app.getBean<HealthIndicator>("simpleEsHealthIndicator").health()!!
                assertThat(health.status).isEqualTo(Status.UP)
                assertThat(health.details["failedStreams"]).isEqualTo(mapOf("flaky@v1" to 2L))

                val endpoint = app.getBean<ProjectionsEndpoint>()
                val failure = endpoint.failures("flaky@v1").first()
                assertThat(failure.error).contains("injected failure")
                endpoint.act("flaky@v1", ProjectionAction.SKIP, failure.stream, 1)
                assertThat(endpoint.failures("flaky@v1")).hasSize(1)
                endpoint.act("flaky@v1", ProjectionAction.PAUSE, null, null)
                assertThat(endpoint.projections().single { it.id == "flaky@v1" }.paused).isTrue()
            }
    }

    @Test
    fun `can refuse to start with events it does not know or with outdated tables`() {
        val prefix = "simple-es.table-prefix=${TestDatabase.uniquePrefix()}"
        context.withUserConfiguration(BankApplication::class.java).withPropertyValues(prefix)
            .run { app -> app.getBean<Bank>().offerCourse("Kotlin") }
        val smaller = context.withBean(EventTypes::class.java, { bankingEvents }).withPropertyValues(prefix)

        smaller.run { app -> assertThat(app).hasNotFailed() }
        smaller.withPropertyValues("simple-es.event-type-check=fail").run { app ->
            assertThat(app).hasFailed()
            assertThat(app.startupFailure).rootCause().hasMessageContaining("course-created")
        }
        context.withUserConfiguration(BankApplication::class.java)
            .withPropertyValues("simple-es.table-prefix=${TestDatabase.uniquePrefix()}", "simple-es.migrate=false")
            .run { app -> assertThat(app.startupFailure).rootCause().hasMessageContaining("missing or outdated") }
    }

    @Test
    fun `stays out of applications without events`() {
        context.run { app -> assertThat(app).hasNotFailed().doesNotHaveBean(EventStore::class.java) }
    }

    @Test
    fun `an application can bring its own store`() {
        context.withUserConfiguration(BankApplication::class.java)
            .withBean(InMemoryEventStore::class.java, { InMemoryEventStore(bankingEvents) })
            .withPropertyValues("simple-es.migrate=false")
            .run { app -> assertThat(app.getBean<EventStore>()).isInstanceOf(InMemoryEventStore::class.java) }
    }
}
