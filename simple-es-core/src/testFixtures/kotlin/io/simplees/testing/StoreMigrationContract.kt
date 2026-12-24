package io.simplees.testing

import io.simplees.core.AggregateRepository
import io.simplees.core.ConcurrencyException
import io.simplees.core.NewEvent
import io.simplees.core.Snapshotting
import io.simplees.core.migration.StoreMigration
import io.simplees.core.migration.SwitchableEventStore
import io.simplees.core.process.CommandGateway
import io.simplees.core.process.ProcessManagerProjection
import io.simplees.core.projection.ProjectionRunner
import io.simplees.core.store.StoreSealedException
import io.simplees.core.store.StoreState
import io.simplees.samples.Account
import io.simplees.samples.AccountState
import io.simplees.samples.BalanceProjection
import io.simplees.samples.Deposit
import io.simplees.samples.MoneyDeposited
import io.simplees.samples.OpenAccount
import io.simplees.samples.RequestTransfer
import io.simplees.samples.Transfer
import io.simplees.samples.TransferProcess
import io.simplees.samples.TransferState
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.concurrent.thread

/** Moving from one event store to another while both are in use. */
abstract class StoreMigrationContract {
    protected abstract fun createStore(): TestStore

    private val old by lazy { createStore() }
    private val new by lazy { createStore() }
    private val switchable by lazy { SwitchableEventStore(old.events, new.events) }
    private val accounts by lazy { AggregateRepository(Account, switchable, Snapshotting.every(3)) }
    private val id = UUID.randomUUID()

    @Test
    fun `transforms events and switches to the new store`() {
        accounts.handle(id, OpenAccount("Ada"), mapOf("user" to "teller-1"))
        accounts.handle(id, Deposit(10))
        val stale = accounts.load(id)
        // The new store keeps amounts in cents and splits large deposits.
        val migration = StoreMigration("cents", old.events, old.projections, new.events) { original ->
            val event = original.event
            when {
                event !is MoneyDeposited -> listOf(original.toNewEvent())
                event.amount < 100 -> listOf(original.toNewEvent(MoneyDeposited(event.amount * 100)))
                else -> List(2) { original.toNewEvent(MoneyDeposited(event.amount * 50)) }
            }
        }
        val replicator = ProjectionRunner(old.events, old.projections, listOf(migration.replication))
        val balances = BalanceProjection()
        val newProjections = ProjectionRunner(new.events, new.projections, listOf(balances))
        replicator.runUntilIdle()
        accounts.handle(id, Deposit(200))
        replicator.runUntilIdle()
        newProjections.runUntilIdle()
        assertThat(balances.balances).isEqualTo(mapOf(id to 21_000L))
        assertThat(accounts.load(id).state).describedAs("still the old store").isEqualTo(AccountState("Ada", 210))

        accounts.handle(id, Deposit(1)) // Copied by the cut-over itself.
        migration.cutOver()

        assertThat(old.events.state()).isEqualTo(StoreState.MIGRATED)
        assertThat(accounts.load(id).state).isEqualTo(AccountState("Ada", 21_100))
        assertThat(accounts.load(id).version).isEqualTo(5)
        assertThatThrownBy {
            switchable.append(accounts.streamId(id), stale.revision, listOf(NewEvent(MoneyDeposited(1))))
        }.isInstanceOf(ConcurrencyException::class.java)
        accounts.handle(id, Deposit(5))
        assertThat(accounts.load(id).state.balance).isEqualTo(21_105)
        val first = new.events.read(accounts.streamId(id)).events.first()
        val original = old.events.read(accounts.streamId(id)).events.first()
        assertThat(first.recordedAt).isEqualTo(original.recordedAt)
        assertThat(first.metadata).containsEntry("user", "teller-1")
    }

    @Test
    fun `a decision made on the old store is not written to the new one`() {
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(id, Deposit(10))
        val decidedOn = accounts.load(id).revision
        val migration = StoreMigration("copy", old.events, old.projections, new.events)
        ProjectionRunner(old.events, old.projections, listOf(migration.replication)).runUntilIdle()
        migration.cutOver()

        // Same version in both stores, but the new one may give it another meaning.
        assertThat(accounts.load(id).version).isEqualTo(decidedOn.version)
        assertThatThrownBy {
            switchable.append(accounts.streamId(id), decidedOn, listOf(NewEvent(MoneyDeposited(1))))
        }.isInstanceOf(ConcurrencyException::class.java)
    }

    @Test
    fun `follows a stream whose history is replaced in the old store`() {
        val migration = StoreMigration("copy", old.events, old.projections, new.events)
        val replicator = ProjectionRunner(old.events, old.projections, listOf(migration.replication))
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(id, Deposit(10))
        replicator.runUntilIdle()

        old.events.replaceStream(accounts.streamId(id)) { events -> events.take(1).map { it.toNewEvent() } }
        replicator.runUntilIdle()
        migration.cutOver()

        assertThat(accounts.load(id).state).isEqualTo(AccountState("Ada", 0))
    }

    @Test
    fun `loses nothing when switching under load`() {
        val ids = List(4) { UUID.randomUUID() }
        ids.forEach { accounts.handle(it, OpenAccount("owner")) }
        val migration = StoreMigration("copy", old.events, old.projections, new.events)
        val finished = AtomicBoolean()
        val deposits = LongArray(ids.size)
        val failures = CopyOnWriteArrayList<Throwable>()

        ProjectionRunner(old.events, old.projections, listOf(migration.replication)).use { replicator ->
            replicator.start()
            val writers = ids.mapIndexed { index, account ->
                thread {
                    try {
                        while (!finished.get()) {
                            try {
                                // The second attempt is for the moment of the switch.
                                accounts.handle(account, Deposit(1), attempts = 2)
                                deposits[index]++
                            } catch (_: StoreSealedException) {
                                Thread.sleep(5)
                            }
                        }
                    } catch (e: Throwable) {
                        failures += e
                    }
                }
            }
            Thread.sleep(500)
            migration.cutOver()
            Thread.sleep(200)
            finished.set(true)
            writers.forEach { it.join() }
        }

        assertThat(failures).isEmpty()
        ids.forEachIndexed { index, account ->
            assertThat(new.events.read(accounts.streamId(account)).revision.version).isEqualTo(deposits[index] + 1)
            assertThat(old.events.read(accounts.streamId(account)).revision.version)
                .describedAs("some deposits went to each store").isBetween(2, deposits[index])
        }
    }

    @Test
    fun `waits for process managers and does not repeat their commands`() {
        fun processOn(store: TestStore): Pair<AggregateRepository<*, TransferState, *>, ProjectionRunner> {
            val transfers = AggregateRepository(Transfer, store.events)
            val gateway = CommandGateway(listOf(AggregateRepository(Account, store.events), transfers))
            val process = ProcessManagerProjection(TransferProcess(), store.events, gateway)
            return transfers to ProjectionRunner(store.events, store.projections, listOf(process))
        }
        val migration = StoreMigration("copy", old.events, old.projections, new.events)
        val replicator = ProjectionRunner(old.events, old.projections, listOf(migration.replication))
        val (_, oldProcess) = processOn(old)
        val (newTransfers, newProcess) = processOn(new)
        oldProcess.runUntilIdle()
        newProcess.runUntilIdle()
        replicator.runUntilIdle()

        val other = UUID.randomUUID()
        val transfer = UUID.randomUUID()
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(id, Deposit(100))
        accounts.handle(other, OpenAccount("Grace"))
        AggregateRepository(Transfer, switchable).handle(transfer, RequestTransfer(id, other, 30))

        assertThatThrownBy { migration.cutOver(Duration.ZERO) }
            .isInstanceOf(IllegalStateException::class.java).hasMessageContaining("still busy")
        assertThat(old.events.state()).isEqualTo(StoreState.ACTIVE)

        oldProcess.runUntilIdle()
        migration.cutOver()
        newProcess.runUntilIdle()
        assertThat(newTransfers.load(transfer).state).isEqualTo(TransferState.COMPLETED)
        assertThat(accounts.load(id).state.balance).isEqualTo(70)
        assertThat(accounts.load(other).state.balance).isEqualTo(30)

        // The process manager on the new store takes over from here.
        val second = UUID.randomUUID()
        AggregateRepository(Transfer, switchable).handle(second, RequestTransfer(id, other, 20))
        newProcess.runUntilIdle()
        assertThat(newTransfers.load(second).state).isEqualTo(TransferState.COMPLETED)
    }
}
