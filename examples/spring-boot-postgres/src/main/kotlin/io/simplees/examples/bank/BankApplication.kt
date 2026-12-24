package io.simplees.examples.bank

import io.simplees.core.AggregateRepository
import io.simplees.core.Snapshotting
import io.simplees.core.eventTypes
import io.simplees.core.store.EventStore
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean

typealias Accounts = AggregateRepository<AccountCommand, AccountState, AccountEvent>
typealias Transfers = AggregateRepository<TransferCommand, TransferState, TransferEvent>

/** Everything the library needs to know. The starter does the rest on the application's data source. */
@SpringBootApplication
class BankApplication {
    @Bean
    fun bankEvents() = eventTypes {
        event<AccountOpened>("account-opened")
        event<MoneyDeposited>("money-deposited")
        event<MoneyWithdrawn>("money-withdrawn")
        event<TransferRequested>("transfer-requested")
        event<TransferCompleted>("transfer-completed")
        event<TransferFailed>("transfer-failed")
    }

    @Bean
    fun accounts(store: EventStore): Accounts = AggregateRepository(Account, store, Snapshotting.every(50))

    @Bean
    fun transfers(store: EventStore): Transfers = AggregateRepository(Transfer, store)

    @Bean
    fun transferProcess() = TransferProcess()
}

fun main(args: Array<String>) {
    runApplication<BankApplication>(*args)
}
