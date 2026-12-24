package io.simplees.examples.bank

import io.simplees.core.CommandRejectedException
import io.simplees.core.ConcurrencyException
import io.simplees.core.Loaded
import io.simplees.core.projection.ProjectionStatus
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.store.EventStore
import org.springframework.http.HttpStatus
import org.springframework.http.ProblemDetail
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.server.ResponseStatusException
import java.time.Instant
import java.util.UUID

data class OpenAccountRequest(val owner: String)
data class AmountRequest(val cents: Long)
data class TransferRequest(val from: UUID, val to: UUID, val cents: Long)

data class AccountView(val id: UUID, val owner: String?, val balance: Long, val version: Long)
data class TransferView(val id: UUID, val status: TransferStatus, val reason: String?)
data class HistoryEntry(val version: Long, val at: Instant, val type: String?, val event: Any)

@RestController
class BankController(
    private val accounts: Accounts,
    private val transfers: Transfers,
    private val overview: AccountOverview,
    private val store: EventStore,
    private val projections: ProjectionStore,
) {
    @PostMapping("/accounts")
    @ResponseStatus(HttpStatus.CREATED)
    fun open(@RequestBody request: OpenAccountRequest) =
        accounts.handle(UUID.randomUUID(), OpenAccount(request.owner)).toView()

    /** Welcome whatever the balance is, so when someone else changes the account first, it is decided again. */
    @PostMapping("/accounts/{id}/deposits")
    fun deposit(@PathVariable id: UUID, @RequestBody request: AmountRequest) =
        accounts.handle(id, Deposit(request.cents), attempts = 3).toView()

    /** Not repeated: the customer decided on a balance that has changed, and is asked again with status 409. */
    @PostMapping("/accounts/{id}/withdrawals")
    fun withdraw(@PathVariable id: UUID, @RequestBody request: AmountRequest) =
        accounts.handle(id, Withdraw(request.cents)).toView()

    /** From the read model, which follows the events within milliseconds. */
    @GetMapping("/accounts")
    fun list(): List<AccountRow> = overview.all()

    /** From the events, so always up to date. With [version], as it was back then. */
    @GetMapping("/accounts/{id}")
    fun account(@PathVariable id: UUID, @RequestParam version: Long?): AccountView =
        (if (version == null) accounts.load(id) else accounts.loadAt(id, version)).found().toView()

    @GetMapping("/accounts/{id}/history")
    fun history(@PathVariable id: UUID): List<HistoryEntry> = store.read(accounts.streamId(id)).events
        .map { HistoryEntry(it.version, it.recordedAt, it.event::class.simpleName, it.event) }

    /** Only records the request. [TransferProcess] moves the money in the background. */
    @PostMapping("/transfers")
    @ResponseStatus(HttpStatus.ACCEPTED)
    fun transfer(@RequestBody request: TransferRequest) =
        transfers.handle(UUID.randomUUID(), RequestTransfer(request.from, request.to, request.cents)).toView()

    @GetMapping("/transfers/{id}")
    fun transfer(@PathVariable id: UUID) = transfers.load(id).found().toView()

    @GetMapping("/projections")
    fun projections(): List<ProjectionStatus> = projections.statuses()

    @ExceptionHandler
    fun rejected(e: CommandRejectedException): ProblemDetail =
        ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_CONTENT, e.message ?: "Rejected")

    @ExceptionHandler
    fun conflict(e: ConcurrencyException): ProblemDetail =
        ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "Changed by someone else, please try again")

    private fun <S : Any> Loaded<S>.found() = if (exists) this else throw ResponseStatusException(HttpStatus.NOT_FOUND)

    @JvmName("accountView")
    private fun Loaded<AccountState>.toView() = AccountView(id, state.owner, state.balance, version)

    @JvmName("transferView")
    private fun Loaded<TransferState>.toView() = TransferView(id, state.status, state.reason)
}
