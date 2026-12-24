package io.simplees.examples.bank

import io.simplees.core.Aggregate
import io.simplees.core.requireRule
import java.util.UUID

sealed interface AccountCommand
data class OpenAccount(val owner: String) : AccountCommand
data class Deposit(val cents: Long, val transferId: UUID? = null) : AccountCommand
data class Withdraw(val cents: Long, val transferId: UUID? = null) : AccountCommand

sealed interface AccountEvent
data class AccountOpened(val owner: String) : AccountEvent
data class MoneyDeposited(val cents: Long, val transferId: UUID? = null) : AccountEvent
data class MoneyWithdrawn(val cents: Long, val transferId: UUID? = null) : AccountEvent

data class AccountState(val owner: String? = null, val balance: Long = 0)

object Account : Aggregate<AccountCommand, AccountState, AccountEvent> {
    override val name = "account"
    override val initialState = AccountState()

    override fun decide(command: AccountCommand, state: AccountState): List<AccountEvent> = when (command) {
        is OpenAccount -> {
            requireRule(state.owner == null) { "Account is already open" }
            listOf(AccountOpened(command.owner))
        }
        is Deposit -> {
            requireRule(state.owner != null) { "Account does not exist" }
            requireRule(command.cents > 0) { "Amount must be positive" }
            listOf(MoneyDeposited(command.cents, command.transferId))
        }
        is Withdraw -> {
            requireRule(state.owner != null) { "Account does not exist" }
            requireRule(command.cents > 0) { "Amount must be positive" }
            requireRule(state.balance >= command.cents) { "Insufficient funds" }
            listOf(MoneyWithdrawn(command.cents, command.transferId))
        }
    }

    override fun evolve(state: AccountState, event: AccountEvent) = when (event) {
        is AccountOpened -> state.copy(owner = event.owner)
        is MoneyDeposited -> state.copy(balance = state.balance + event.cents)
        is MoneyWithdrawn -> state.copy(balance = state.balance - event.cents)
    }
}
