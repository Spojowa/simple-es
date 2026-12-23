package io.simplees.samples

import io.simplees.core.Aggregate
import io.simplees.core.CommandRejectedException
import io.simplees.core.RecordedEvent
import io.simplees.core.eventTypes
import io.simplees.core.process.Dispatch
import io.simplees.core.process.ProcessManager
import io.simplees.core.projection.AggregateProjection
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.requireRule
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

sealed interface AccountCommand
data class OpenAccount(val owner: String) : AccountCommand
data class Deposit(val amount: Long, val transferId: UUID? = null) : AccountCommand
data class Withdraw(val amount: Long, val transferId: UUID? = null) : AccountCommand

sealed interface AccountEvent
data class AccountOpened(val owner: String) : AccountEvent
data class MoneyDeposited(val amount: Long, val transferId: UUID? = null) : AccountEvent
data class MoneyWithdrawn(val amount: Long, val transferId: UUID? = null) : AccountEvent

data class AccountState(val owner: String? = null, val balance: Long = 0)

object Account : Aggregate<AccountCommand, AccountState, AccountEvent> {
    override val name = "account"
    override val initialState = AccountState()

    override fun decide(command: AccountCommand, state: AccountState): List<AccountEvent> {
        if (command !is OpenAccount) requireRule(state.owner != null) { "Account is not open" }
        return when (command) {
            is OpenAccount -> {
                requireRule(state.owner == null) { "Account is already open" }
                listOf(AccountOpened(command.owner))
            }
            is Deposit -> listOf(MoneyDeposited(command.amount, command.transferId))
            is Withdraw -> {
                requireRule(state.balance >= command.amount) { "Insufficient funds" }
                listOf(MoneyWithdrawn(command.amount, command.transferId))
            }
        }
    }

    override fun evolve(state: AccountState, event: AccountEvent) = when (event) {
        is AccountOpened -> state.copy(owner = event.owner)
        is MoneyDeposited -> state.copy(balance = state.balance + event.amount)
        is MoneyWithdrawn -> state.copy(balance = state.balance - event.amount)
    }
}

sealed interface TransferCommand
data class RequestTransfer(val from: UUID, val to: UUID, val amount: Long) : TransferCommand
data object CompleteTransfer : TransferCommand
data class FailTransfer(val reason: String) : TransferCommand

sealed interface TransferEvent
data class TransferRequested(val from: UUID, val to: UUID, val amount: Long) : TransferEvent
data object TransferCompleted : TransferEvent
data class TransferFailed(val reason: String) : TransferEvent

enum class TransferState { NEW, REQUESTED, COMPLETED, FAILED }

object Transfer : Aggregate<TransferCommand, TransferState, TransferEvent> {
    override val name = "transfer"
    override val initialState = TransferState.NEW

    override fun decide(command: TransferCommand, state: TransferState): List<TransferEvent> {
        val expected = if (command is RequestTransfer) TransferState.NEW else TransferState.REQUESTED
        requireRule(state == expected) { "Transfer is $state" }
        return when (command) {
            is RequestTransfer -> listOf(TransferRequested(command.from, command.to, command.amount))
            is CompleteTransfer -> listOf(TransferCompleted)
            is FailTransfer -> listOf(TransferFailed(command.reason))
        }
    }

    override fun evolve(state: TransferState, event: TransferEvent) = when (event) {
        is TransferRequested -> TransferState.REQUESTED
        is TransferCompleted -> TransferState.COMPLETED
        is TransferFailed -> TransferState.FAILED
    }
}

data class TransferProcessState(val request: TransferRequested? = null)

/** Withdraws from one account, deposits to the other, and refunds when the second step is impossible. */
class TransferProcess(version: Int = 1) :
    ProcessManager<TransferProcessState>("transfer", setOf(Account.name, Transfer.name), version) {
    override val initialState = TransferProcessState()

    override fun correlate(event: RecordedEvent<Any>): UUID? = when (val body = event.event) {
        is TransferRequested -> event.stream.id
        is MoneyWithdrawn -> body.transferId
        is MoneyDeposited -> body.transferId
        else -> null
    }

    override fun evolve(state: TransferProcessState, event: Any) =
        if (event is TransferRequested) TransferProcessState(event) else state

    override fun react(processId: UUID, state: TransferProcessState, event: Any): List<Dispatch<*>> {
        val request = state.request ?: error("Transfer $processId was never requested")
        return when (event) {
            is TransferRequested -> listOf(Dispatch(Account, request.from, Withdraw(request.amount, processId)))
            is MoneyWithdrawn -> listOf(Dispatch(Account, request.to, Deposit(request.amount, processId)))
            is MoneyDeposited -> listOf(Dispatch(Transfer, processId, CompleteTransfer))
            else -> emptyList()
        }
    }

    override fun onRejected(
        processId: UUID,
        state: TransferProcessState,
        rejected: Dispatch<*>,
        reason: CommandRejectedException,
    ): List<Dispatch<*>> {
        val request = state.request!!
        val fail = Dispatch(Transfer, processId, FailTransfer(reason.message!!))
        return when (rejected.command) {
            is Withdraw -> listOf(fail)
            // Without a transfer id, the refund is not mistaken for the arrival of the money.
            is Deposit -> listOf(Dispatch(Account, request.from, Deposit(request.amount)), fail)
            else -> throw reason
        }
    }
}

val bankingEvents = eventTypes {
    event<AccountOpened>("account-opened")
    event<MoneyDeposited>("money-deposited")
    event<MoneyWithdrawn>("money-withdrawn")
    event<TransferRequested>("transfer-requested")
    event<TransferCompleted>("transfer-completed")
    event<TransferFailed>("transfer-failed")
}

/** Account balances, kept in memory. [beforeEvent] lets tests inject failures. */
class BalanceProjection(
    version: Int = 1,
    options: ProjectionOptions = ProjectionOptions(),
    private val beforeEvent: (UUID, AccountEvent) -> Unit = { _, _ -> },
) : AggregateProjection<AccountEvent>(Account, "balances", version, options) {
    val balances = ConcurrentHashMap<UUID, Long>()

    override fun project(id: UUID, events: List<RecordedEvent<AccountEvent>>) {
        events.forEach { beforeEvent(id, it.event) }
        val change = events.sumOf {
            when (val event = it.event) {
                is AccountOpened -> 0
                is MoneyDeposited -> event.amount
                is MoneyWithdrawn -> -event.amount
            }
        }
        balances.merge(id, change, Long::plus)
    }

    override fun reset(id: UUID) {
        balances.remove(id)
    }
}
