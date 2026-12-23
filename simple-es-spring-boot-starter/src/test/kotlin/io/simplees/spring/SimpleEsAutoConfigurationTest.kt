package io.simplees.spring

import io.simplees.core.AggregateRepository
import io.simplees.core.memory.InMemoryEventStore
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
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration
import org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration
import org.springframework.boot.jdbc.autoconfigure.JdbcTemplateAutoConfiguration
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
