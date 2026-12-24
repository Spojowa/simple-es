package io.simplees.testing

import io.simplees.core.AggregateRepository
import io.simplees.core.EventMetadata
import io.simplees.core.NewEvent
import io.simplees.core.PersonalDataEraser
import io.simplees.core.RecordedEvent
import io.simplees.core.StreamId
import io.simplees.core.UnknownEventException
import io.simplees.core.process.CommandGateway
import io.simplees.core.process.ProcessManagerProjection
import io.simplees.core.projection.AggregateProjection
import io.simplees.core.projection.Projection
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.ProjectionRunner
import io.simplees.core.projection.ProjectionState
import io.simplees.core.projection.Rollout
import io.simplees.core.projection.caughtUp
import io.simplees.samples.Account
import io.simplees.samples.AccountEvent
import io.simplees.samples.AccountOpened
import io.simplees.samples.BalanceProjection
import io.simplees.samples.Deposit
import io.simplees.samples.MoneyDeposited
import io.simplees.samples.MoneyWithdrawn
import io.simplees.samples.OpenAccount
import io.simplees.samples.RequestTransfer
import io.simplees.samples.Transfer
import io.simplees.samples.TransferFailed
import io.simplees.samples.TransferProcess
import io.simplees.samples.TransferProcessState
import io.simplees.samples.TransferRequested
import io.simplees.samples.TransferState
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.within
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList

/** Behaviour that every projection store must have. */
abstract class ProjectionContract {
    protected abstract fun createStore(): TestStore

    private val store by lazy { createStore() }
    private val accounts by lazy { AggregateRepository(Account, store.events) }
    private val ada = UUID.randomUUID()
    private val grace = UUID.randomUUID()

    private fun runner(vararg projections: Projection, poll: Duration = Duration.ofHours(1)) =
        ProjectionRunner(store.events, store.projections, projections.toList(), poll)

    private fun open(id: UUID, vararg deposits: Long) {
        accounts.handle(id, OpenAccount("owner"))
        deposits.forEach { accounts.handle(id, Deposit(it)) }
    }

    private fun state(projection: Projection) = store.projections.status(projection.id)!!.state

    /** Remembers which event versions it has handled. */
    private class Recorder(version: Int = 1, rollout: Rollout = Rollout.HANDOVER) : Projection {
        override val id = ProjectionId("recorder", version)
        override val aggregateTypes = setOf("account")
        override val options = ProjectionOptions(rollout)
        val handled = CopyOnWriteArrayList<Long>()
        var failing = false

        override fun handle(stream: StreamId, events: List<RecordedEvent<Any>>) {
            check(!failing) { "injected failure" }
            handled += events.map { it.version }
        }

        override fun reset(stream: StreamId) = error("must not be reset")
    }

    @Test
    fun `handles every event once`() {
        val projection = BalanceProjection()
        val runner = runner(projection)
        runner.runUntilIdle()

        open(ada, 10, 20)
        runner.runUntilIdle()
        open(grace, 5)
        accounts.handle(ada, Deposit(1))
        runner.runUntilIdle()
        runner.runUntilIdle()

        assertThat(projection.balances).isEqualTo(mapOf(ada to 31L, grace to 5L))
    }

    @Test
    fun `a new projection catches up with existing streams`() {
        val ids = List(7) { UUID.randomUUID() }
        ids.forEach { open(it, 1, 2, 3, 4) }

        val projection = BalanceProjection(options = ProjectionOptions(batchSize = 2, backfillBatchSize = 3))
        runner(projection).runUntilIdle()

        assertThat(projection.balances).isEqualTo(ids.associateWith { 10L })
    }

    @Test
    fun `a failing stream is retried, then parked, and does not block others`() {
        var broken = true
        val options = ProjectionOptions(maxAttempts = 3, initialBackoff = Duration.ZERO)
        var attempts = 0
        val projection = BalanceProjection(options = options) { id, _ ->
            if (id == ada && broken) {
                attempts++
                error("injected failure")
            }
        }
        val runner = runner(projection)
        open(ada, 10)
        open(grace, 20)
        runner.runUntilIdle()

        assertThat(projection.balances).isEqualTo(mapOf(grace to 20L))
        assertThat(attempts).isEqualTo(3)
        val status = store.projections.status(projection.id)!!
        assertThat(status.failedStreams).isEqualTo(1)
        assertThat(status.pendingTasks).isZero()

        broken = false
        assertThat(store.projections.retryFailed(projection.id)).isEqualTo(1)
        runner.runUntilIdle()

        assertThat(projection.balances).isEqualTo(mapOf(ada to 10L, grace to 20L))
        assertThat(store.projections.status(projection.id)!!.failedStreams).isZero()
    }

    @Test
    fun `failures can be inspected, retried and skipped one by one`() {
        val broken = mutableSetOf(ada, grace)
        val projection = BalanceProjection(options = ProjectionOptions(maxAttempts = 1)) { id, event ->
            if (id in broken && event == MoneyDeposited(13)) error("unlucky")
        }
        val runner = runner(projection)
        open(ada, 10)
        open(grace, 20)
        runner.runUntilIdle()
        listOf(ada, grace).forEach { accounts.handle(it, Deposit(13)) }
        runner.runUntilIdle()

        val failures = store.projections.failures(projection.id)
        assertThat(failures.map { it.stream.id }).containsExactlyInAnyOrder(ada, grace)
        assertThat(failures).allSatisfy {
            assertThat(it.handledVersion).isEqualTo(2)
            assertThat(it.failures).isEqualTo(1)
            assertThat(it.error).contains("unlucky")
            assertThat(it.parked).isTrue()
        }
        val firstPage = store.projections.failures(projection.id, limit = 1)
        assertThat(firstPage + store.projections.failures(projection.id, after = firstPage.single().stream.id))
            .isEqualTo(failures)

        broken -= ada
        store.projections.retry(projection.id, accounts.streamId(ada))
        assertThatThrownBy { store.projections.skip(projection.id, accounts.streamId(grace), toVersion = 4) }
            .isInstanceOf(IllegalArgumentException::class.java)
        accounts.handle(grace, Deposit(5))
        store.projections.skip(projection.id, accounts.streamId(grace), toVersion = 3)
        runner.runUntilIdle()

        assertThat(projection.balances).isEqualTo(mapOf(ada to 23L, grace to 25L))
        assertThat(store.projections.failures(projection.id)).isEmpty()
        assertThatThrownBy { store.projections.retry(projection.id, accounts.streamId(ada)) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `a corrected projection can be replayed for one stream or for all`() {
        var factor = 2L
        val balances = mutableMapOf<UUID, Long>()
        val projection = object : AggregateProjection<AccountEvent>(Account, "replayed") {
            override fun project(id: UUID, events: List<RecordedEvent<AccountEvent>>) {
                val sum = events.map { it.event }.filterIsInstance<MoneyDeposited>().sumOf { it.amount }
                balances.merge(id, sum * factor, Long::plus)
            }

            override fun reset(id: UUID) {
                balances.remove(id)
            }
        }
        val runner = runner(projection)
        open(ada, 1, 2)
        open(grace, 5)
        runner.runUntilIdle()
        assertThat(balances).isEqualTo(mapOf(ada to 6L, grace to 10L))

        factor = 1
        store.projections.replay(projection.id, accounts.streamId(ada))
        runner.runUntilIdle()
        assertThat(balances).isEqualTo(mapOf(ada to 3L, grace to 10L))

        store.projections.replayAll(projection.id)
        accounts.handle(ada, Deposit(4))
        runner.runUntilIdle()
        assertThat(balances).isEqualTo(mapOf(ada to 7L, grace to 5L))
        assertThat(store.projections.status(projection.id)!!.caughtUp).isTrue()
    }

    @Test
    fun `a projection can wait to be launched`() {
        open(ada, 5)
        val projection = BalanceProjection(options = ProjectionOptions(startPaused = true))
        val runner = runner(projection)
        runner.runUntilIdle()
        assertThat(projection.balances).isEmpty()

        store.projections.resume(projection.id)
        runner.runUntilIdle()
        assertThat(projection.balances).isEqualTo(mapOf(ada to 5L))
    }

    @Test
    fun `side effects cannot be replayed`() {
        val recorder = Recorder()
        store.projections.register(recorder)
        open(ada)

        assertThatThrownBy { store.projections.replay(recorder.id, accounts.streamId(ada)) }
            .isInstanceOf(IllegalStateException::class.java)
        assertThatThrownBy { store.projections.replayAll(recorder.id) }.isInstanceOf(IllegalStateException::class.java)
    }

    @Test
    fun `status shows how long work has been waiting`() {
        val projection = BalanceProjection()
        store.projections.register(projection)
        assertThat(store.projections.status(projection.id)!!.oldestPendingAt).isNull()
        open(ada)

        assertThat(store.projections.status(projection.id)!!.oldestPendingAt)
            .isCloseTo(Instant.now(), within(1, ChronoUnit.MINUTES))
    }

    @Test
    fun `an event this application does not know is left to a newer one`() {
        val options = ProjectionOptions(maxAttempts = 1, initialBackoff = Duration.ZERO)
        val outdated = BalanceProjection(options = options) { _, _ -> throw UnknownEventException("from the future") }
        open(ada, 10)
        runner(outdated).runUntilIdle()

        val status = store.projections.status(outdated.id)!!
        assertThat(status.failedStreams).isZero()
        assertThat(status.pendingTasks).isPositive()

        val current = BalanceProjection()
        await("the newer instance has handled it") {
            runner(current).runUntilIdle()
            current.balances[ada] == 10L
        }
    }

    @Test
    fun `an Error counts as a failure and does not stop the projection`() {
        val projection = BalanceProjection(options = ProjectionOptions(maxAttempts = 1)) { id, _ ->
            if (id == ada) throw NoClassDefFoundError("injected")
        }
        runner(projection, poll = Duration.ofMillis(20)).use {
            it.start()
            repeat(3) { accounts.handle(ada, if (accounts.load(ada).exists) Deposit(1) else OpenAccount("Ada")) }
            await("the failure is recorded") { store.projections.status(projection.id)!!.failedStreams == 1L }
            open(grace, 5)
            await("others are still handled") { projection.balances[grace] == 5L }
        }
    }

    @Test
    fun `a retired projection that is still in the code stays off without disturbing the application`() {
        val v1 = BalanceProjection(1)
        val v2 = BalanceProjection(2)
        runner(v1, v2).runUntilIdle()
        store.projections.retire(v1.id)

        runner(v1, v2, poll = Duration.ofMillis(20)).use {
            it.start()
            open(ada, 5)
            await("the live version works") { v2.balances[ada] == 5L }
        }
        assertThat(v1.balances).isEmpty()
        assertThat(state(v1)).isEqualTo(ProjectionState.RETIRED)
    }

    @Test
    fun `a retry waits for its backoff`() {
        var attempts = 0
        val projection = BalanceProjection(options = ProjectionOptions(initialBackoff = Duration.ofHours(1))) { _, _ ->
            attempts++
            error("injected failure")
        }
        open(ada)
        val runner = runner(projection)
        repeat(3) { runner.runUntilIdle() }

        assertThat(attempts).isEqualTo(1)
    }

    @Test
    fun `a new version replaces the old one after catching up`() {
        open(ada, 10)
        val v1 = BalanceProjection(1)
        val v2 = BalanceProjection(2)
        runner(v1).runUntilIdle()
        store.projections.register(v2)
        assertThat(state(v2)).isEqualTo(ProjectionState.BUILDING)
        assertThat(store.projections.liveVersion("balances")).isEqualTo(1)
        assertThatThrownBy { store.projections.promote(v2.id) }.isInstanceOf(IllegalStateException::class.java)

        val runner = runner(v1, v2)
        runner.runUntilIdle()
        assertThat(store.projections.liveVersion("balances")).isEqualTo(2)
        assertThat(state(v1)).isEqualTo(ProjectionState.SUPERSEDED)

        // The old version stays current, so going back is always possible.
        accounts.handle(ada, Deposit(5))
        runner.runUntilIdle()
        assertThat(v1.balances).isEqualTo(v2.balances).isEqualTo(mapOf(ada to 15L))
        store.projections.promote(v1.id)
        assertThat(store.projections.liveVersion("balances")).isEqualTo(1)
        store.projections.promote(v2.id)

        assertThatThrownBy { store.projections.retire(v2.id) }.isInstanceOf(IllegalStateException::class.java)
        store.projections.retire(v1.id)
        accounts.handle(ada, Deposit(5))
        runner.runUntilIdle()
        assertThat(v1.balances[ada]).isEqualTo(15)
        assertThat(v2.balances[ada]).isEqualTo(20)
        assertThat(store.projections.status(v1.id)!!.pendingTasks).isZero()
    }

    @Test
    fun `a version is not promoted halfway through a stream`() {
        open(ada, 1, 2, 3, 4, 5)
        store.projections.register(BalanceProjection(1))
        val v2 = BalanceProjection(2, ProjectionOptions(batchSize = 2))
        store.projections.register(v2)
        while (store.projections.backfillNext(v2)) { /* queue everything */ }

        repeat(3) {
            assertThat(store.projections.promoteIfReady(v2.id)).isFalse()
            assertThat(store.projections.processNext(v2)).isTrue()
        }
        while (store.projections.processNext(v2)) { /* finish */ }
        assertThat(store.projections.promoteIfReady(v2.id)).isTrue()
    }

    @Test
    fun `a version with failures is not promoted`() {
        open(ada)
        open(grace)
        val v2 = BalanceProjection(2, ProjectionOptions(maxAttempts = 1)) { id, _ -> check(id != ada) }
        runner(BalanceProjection(1), v2).runUntilIdle()

        assertThat(v2.balances).containsOnlyKeys(grace)
        assertThat(store.projections.liveVersion("balances")).isEqualTo(1)
    }

    @Test
    fun `a handover splits events between versions at the marker`() {
        open(ada, 1)
        val v1 = Recorder(1)
        val v2 = Recorder(2)
        val runner = runner(v1, v2)
        runner.runUntilIdle()
        assertThat(state(v2)).isEqualTo(ProjectionState.STANDBY)
        accounts.handle(ada, Deposit(3))
        runner.runUntilIdle()
        accounts.handle(ada, Deposit(4))

        store.projections.handover(v2.id)
        accounts.handle(ada, Deposit(5))
        runner.runUntilIdle()

        assertThat(v1.handled).describedAs("nothing from before its registration").containsExactly(3, 4)
        assertThat(v2.handled).containsExactly(5)
        assertThat(store.projections.liveVersion("recorder")).isEqualTo(2)
    }

    @Test
    fun `replacing a stream replays read models but not side effects`() {
        val balances = BalanceProjection()
        val effects = Recorder()
        val runner = runner(balances, effects)
        runner.runUntilIdle()
        open(ada, 10, 20)
        val stream = accounts.streamId(ada)
        val replace = {
            store.events.replaceStream(stream) { listOf(NewEvent(AccountOpened("Ada")), NewEvent(MoneyDeposited(7))) }
        }
        assertThatThrownBy { replace() }.isInstanceOf(IllegalStateException::class.java).hasMessageContaining("recorder")

        runner.runUntilIdle()
        replace()
        runner.runUntilIdle()
        assertThat(balances.balances).isEqualTo(mapOf(ada to 7L))
        assertThat(effects.handled).containsExactly(1, 2, 3)

        accounts.handle(ada, Deposit(1))
        runner.runUntilIdle()
        assertThat(balances.balances).isEqualTo(mapOf(ada to 8L))
        assertThat(effects.handled).containsExactly(1, 2, 3, 3)
    }

    @Test
    fun `a paused projection keeps its work for later`() {
        val projection = BalanceProjection()
        val runner = runner(projection)
        runner.runUntilIdle()
        store.projections.pause(projection.id)
        open(ada, 10)
        runner.runUntilIdle()
        assertThat(projection.balances).isEmpty()

        store.projections.resume(projection.id)
        runner.runUntilIdle()
        assertThat(projection.balances).isEqualTo(mapOf(ada to 10L))
    }

    @Test
    fun `a changed definition needs a new version`() {
        store.projections.register(Recorder(1, Rollout.HANDOVER))

        assertThatThrownBy { store.projections.register(Recorder(1, Rollout.REBUILD)) }
            .isInstanceOf(IllegalStateException::class.java).hasMessageContaining("use a new version")
    }

    @Test
    fun `a commit triggers the projection at once`() {
        val projection = BalanceProjection()
        // Polling once an hour, so only the commit can be the trigger.
        runner(projection).use { runner ->
            runner.start()
            Thread.sleep(200)
            open(ada, 10)
            await("the balance is projected") { projection.balances[ada] == 10L }
            accounts.handle(ada, Deposit(5))
            await("the balance is updated") { projection.balances[ada] == 15L }
        }
    }

    @Test
    fun `polling catches up with events missed while stopped`() {
        val projection = BalanceProjection()
        runner(projection).use { it.start() }
        open(ada, 10)
        assertThat(projection.balances).isEmpty()

        runner(projection).use { runner ->
            runner.start()
            await("the missed events are projected") { projection.balances[ada] == 10L }
        }
    }

    private val transfers by lazy { AggregateRepository(Transfer, store.events) }
    private val process by lazy {
        ProcessManagerProjection(TransferProcess(), store.events, CommandGateway(listOf(accounts, transfers)))
    }

    @Test
    fun `everything a request leads to shares its correlation id`() {
        val transfers = AggregateRepository(Transfer, store.events)
        val process = ProcessManagerProjection(TransferProcess(), store.events, CommandGateway(listOf(accounts, transfers)))
        val runner = runner(process)
        runner.runUntilIdle()
        open(ada, 100)
        open(grace)
        val id = UUID.randomUUID()
        transfers.handle(
            id, RequestTransfer(ada, grace, 30), mapOf(EventMetadata.CORRELATION_ID to "request-7"), commandId = "command-7",
        )
        runner.runUntilIdle()

        val requested = store.events.read(transfers.streamId(id)).events.first()
        val withdrawn = store.events.read(accounts.streamId(ada)).events.last()
        val completed = store.events.read(transfers.streamId(id)).events.last()
        assertThat(completed.version).isEqualTo(2)
        assertThat(listOf(withdrawn, completed).map { it.metadata[EventMetadata.CORRELATION_ID] }).containsOnly("request-7")
        assertThat(withdrawn.metadata[EventMetadata.CAUSATION_ID]).isEqualTo(requested.id.toString())
        assertThat(withdrawn.metadata).doesNotContainKey(EventMetadata.COMMAND_ID)
    }

    @Test
    fun `personal data is erased from events, copies and read models`() {
        val transfers = AggregateRepository(Transfer, store.events)
        val process = ProcessManagerProjection(TransferProcess(), store.events, CommandGateway(listOf(accounts, transfers)))
        val amounts = mutableMapOf<UUID, List<Any>>()
        val readModel = object : AggregateProjection<AccountEvent>(Account, "amounts") {
            override fun project(id: UUID, events: List<RecordedEvent<AccountEvent>>) {
                amounts.merge(id, events.map { it.event }, List<Any>::plus)
            }

            override fun reset(id: UUID) {
                amounts.remove(id)
            }
        }
        val runner = runner(process, readModel)
        runner.runUntilIdle()
        open(ada, 777)
        open(grace)
        val id = UUID.randomUUID()
        transfers.handle(id, RequestTransfer(ada, grace, 777))
        runner.runUntilIdle()

        val stream = accounts.streamId(ada)
        val eraser = PersonalDataEraser(store.events) { if (it is MoneyWithdrawn) it.copy(amount = 0) else it }
        assertThat(store.events.copiesOf(stream)).hasSize(1)
        eraser.erase(stream)
        runner.runUntilIdle()

        val copies = store.events.copiesOf(stream).flatMap { store.events.read(it).events }
        val everything = store.events.read(stream).events + copies
        assertThat(everything.map { it.event }.filterIsInstance<MoneyWithdrawn>()).hasSize(2).allMatch { it.amount == 0L }
        assertThat(copies.map { it.event }).contains(TransferRequested(ada, grace, 777))
        assertThat(amounts.getValue(ada).filterIsInstance<MoneyWithdrawn>()).allMatch { it.amount == 0L }
        assertThat(store.events.purgeArchive(stream)).describedAs("left in the archive").isZero()
        assertThat(transfers.load(id).state).isEqualTo(TransferState.COMPLETED)
    }

    @Test
    fun `a process manager completes a transfer`() {
        val runner = runner(process)
        runner.runUntilIdle()
        open(ada, 100)
        open(grace)
        val id = UUID.randomUUID()
        transfers.handle(id, RequestTransfer(ada, grace, 40))
        runner.runUntilIdle()

        assertThat(transfers.load(id).state).isEqualTo(TransferState.COMPLETED)
        assertThat(accounts.load(ada).state.balance).isEqualTo(60)
        assertThat(accounts.load(grace).state.balance).isEqualTo(40)
        assertThat(process.state(id)).isEqualTo(TransferProcessState(TransferRequested(ada, grace, 40)))
        val withdrawal = store.events.read(accounts.streamId(ada)).events.last()
        assertThat(withdrawal.metadata).containsEntry(ProcessManagerProjection.PROCESS_ID, id.toString())
    }

    @Test
    fun `a process manager compensates for refused commands`() {
        val runner = runner(process)
        runner.runUntilIdle()
        open(ada, 100)
        val tooMuch = UUID.randomUUID()
        val nowhere = UUID.randomUUID()
        transfers.handle(tooMuch, RequestTransfer(ada, grace, 101))
        transfers.handle(nowhere, RequestTransfer(ada, grace, 50))
        runner.runUntilIdle()

        fun reason(id: UUID) = store.events.read(transfers.streamId(id)).events.last().event
        assertThat(reason(tooMuch)).isEqualTo(TransferFailed("Insufficient funds"))
        assertThat(reason(nowhere)).isEqualTo(TransferFailed("Account is not open"))
        assertThat(accounts.load(ada).state.balance).isEqualTo(100)
    }
}
