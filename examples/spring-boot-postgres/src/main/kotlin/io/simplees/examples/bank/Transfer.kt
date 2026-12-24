package io.simplees.examples.bank

import io.simplees.core.Aggregate
import io.simplees.core.CommandRejectedException
import io.simplees.core.RecordedEvent
import io.simplees.core.process.Dispatch
import io.simplees.core.process.ProcessManager
import io.simplees.core.requireRule
import java.util.UUID

sealed interface TransferCommand
data class RequestTransfer(val from: UUID, val to: UUID, val cents: Long) : TransferCommand
data object CompleteTransfer : TransferCommand
data class FailTransfer(val reason: String) : TransferCommand

sealed interface TransferEvent
data class TransferRequested(val from: UUID, val to: UUID, val cents: Long) : TransferEvent
data object TransferCompleted : TransferEvent
data class TransferFailed(val reason: String) : TransferEvent

enum class TransferStatus { UNKNOWN, REQUESTED, COMPLETED, FAILED }

data class TransferState(val status: TransferStatus = TransferStatus.UNKNOWN, val reason: String? = null)

object Transfer : Aggregate<TransferCommand, TransferState, TransferEvent> {
    override val name = "transfer"
    override val initialState = TransferState()

    override fun decide(command: TransferCommand, state: TransferState): List<TransferEvent> {
        val expected = if (command is RequestTransfer) TransferStatus.UNKNOWN else TransferStatus.REQUESTED
        requireRule(state.status == expected) { "Transfer is ${state.status}" }
        return when (command) {
            is RequestTransfer -> {
                requireRule(command.from != command.to) { "Accounts must differ" }
                requireRule(command.cents > 0) { "Amount must be positive" }
                listOf(TransferRequested(command.from, command.to, command.cents))
            }
            is CompleteTransfer -> listOf(TransferCompleted)
            is FailTransfer -> listOf(TransferFailed(command.reason))
        }
    }

    override fun evolve(state: TransferState, event: TransferEvent) = when (event) {
        is TransferRequested -> TransferState(TransferStatus.REQUESTED)
        is TransferCompleted -> TransferState(TransferStatus.COMPLETED)
        is TransferFailed -> TransferState(TransferStatus.FAILED, event.reason)
    }
}

data class TransferProcessState(val request: TransferRequested? = null)

/** Withdraws, then deposits, and gives the money back if the recipient cannot be credited. */
class TransferProcess : ProcessManager<TransferProcessState>("transfer", setOf(Account.name, Transfer.name)) {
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
        val request = checkNotNull(state.request)
        return when (event) {
            is TransferRequested -> listOf(Dispatch(Account, request.from, Withdraw(request.cents, processId)))
            is MoneyWithdrawn -> listOf(Dispatch(Account, request.to, Deposit(request.cents, processId)))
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
        val request = checkNotNull(state.request)
        val fail = Dispatch(Transfer, processId, FailTransfer(reason.message ?: "Refused"))
        return when (rejected.command) {
            is Withdraw -> listOf(fail)
            // Without the transfer id, or the refund would look like the arrival of the money.
            is Deposit -> listOf(Dispatch(Account, request.from, Deposit(request.cents)), fail)
            else -> throw reason
        }
    }
}
