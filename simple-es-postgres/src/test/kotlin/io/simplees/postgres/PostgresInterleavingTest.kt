package io.simplees.postgres

import io.simplees.core.Aggregate
import io.simplees.core.AggregateRepository
import io.simplees.core.CommandRejectedException
import io.simplees.core.ConcurrencyException
import io.simplees.core.Loaded
import io.simplees.core.NewEvent
import io.simplees.core.RecordedEvent
import io.simplees.core.Revision
import io.simplees.core.Snapshotting
import io.simplees.core.projection.AggregateProjection
import io.simplees.core.projection.Projection
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.ProjectionRunner
import io.simplees.core.projection.Rollout
import io.simplees.core.store.StoreSealedException
import io.simplees.core.store.StreamAppend
import io.simplees.samples.Account
import io.simplees.samples.AccountCommand
import io.simplees.samples.AccountEvent
import io.simplees.samples.AccountOpened
import io.simplees.samples.AccountState
import io.simplees.samples.Deposit
import io.simplees.samples.MoneyDeposited
import io.simplees.samples.OpenAccount
import io.simplees.samples.Withdraw
import io.simplees.testing.TestStore
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.dao.PessimisticLockingFailureException
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.FutureTask

/** Pairs of operations, interleaved at every statement they send to the database. See [race]. */
class PostgresInterleavingTest {
    private val schema = newSchema()
    private val store = postgresStore(schema)

    /** Remembers which versions it was given, so that lost and repeated events both show. */
    private class Recorder(
        name: String,
        version: Int = 1,
        rollout: Rollout = Rollout.REBUILD,
        aggregate: Aggregate<*, *, AccountEvent> = Account,
        streams: Int = 1,
    ) : AggregateProjection<AccountEvent>(
        aggregate, name, version, ProjectionOptions(rollout, maxStreamsPerTransaction = streams),
    ) {
        val seen = ConcurrentHashMap<UUID, List<Long>>()

        override fun project(id: UUID, events: List<RecordedEvent<AccountEvent>>) {
            seen.merge(id, events.map { it.version }, List<Long>::plus)
        }

        override fun reset(id: UUID) {
            seen.remove(id)
        }

        fun versions(id: UUID) = seen[id].orEmpty()
    }

    private fun accounts(store: TestStore) = AggregateRepository(Account, store.events)

    private fun openAccount(balance: Long = 100): UUID = UUID.randomUUID().also {
        accounts(store).handle(it, OpenAccount("Ada"))
        accounts(store).handle(it, Deposit(balance))
    }

    private fun load(id: UUID) = accounts(store).load(id)

    private fun processAll(vararg projections: Projection, on: TestStore = store) =
        ProjectionRunner(on.events, on.projections, projections.toList()).runUntilIdle()

    private fun assertConflict(result: Result<*>) =
        assertThat(result.exceptionOrNull()).isInstanceOf(ConcurrencyException::class.java)

    @Test
    fun `two commands never both spend the same money`() {
        val races = race(
            schema,
            prepare = { openAccount(balance = 100) },
            a = { store, id -> accounts(store).handle(id, Withdraw(70)) },
            b = { store, id -> accounts(store).handle(id, Withdraw(60)) },
        ) {
            assertThat(it.a.isSuccess).isNotEqualTo(it.b.isSuccess)
            // Whoever loads after the other one has committed is refused by the rule instead.
            assertThat(it.a.exceptionOrNull() ?: it.b.exceptionOrNull())
                .isInstanceOfAny(ConcurrencyException::class.java, CommandRejectedException::class.java)
            assertThat(load(it.subject).state.balance).isEqualTo(if (it.a.isSuccess) 30 else 40)
        }
        assertThat(races).anyMatch { it.a.exceptionOrNull() is ConcurrencyException }
        assertThat(races).anyMatch { it.b.exceptionOrNull() is ConcurrencyException }
    }

    @Test
    fun `two commands that are repeated on conflict both succeed`() {
        race(
            schema,
            prepare = { openAccount(balance = 100) },
            a = { store, id -> accounts(store).handle(id, Deposit(1), attempts = 2) },
            b = { store, id -> accounts(store).handle(id, Deposit(10), attempts = 2) },
        ) {
            it.a.getOrThrow()
            it.b.getOrThrow()
            assertThat(load(it.subject).state.balance).isEqualTo(111)
            assertThat(load(it.subject).version).isEqualTo(4)
        }
    }

    @Test
    fun `a command that is sent twice is handled once`() {
        race(
            schema,
            prepare = { openAccount(balance = 100) },
            a = { store, id -> accounts(store).handle(id, Withdraw(70), commandId = "request") },
            b = { store, id -> accounts(store).handle(id, Withdraw(70), commandId = "request") },
        ) {
            assertThat(it.a.getOrThrow().state.balance).isEqualTo(30)
            assertThat(it.b.getOrThrow().state.balance).isEqualTo(30)
            assertThat(load(it.subject).version).isEqualTo(3)
        }
    }

    @Test
    fun `an aggregate is created only once`() {
        race(
            schema,
            prepare = { UUID.randomUUID() },
            a = { store, id -> accounts(store).handle(id, OpenAccount("a")) },
            b = { store, id -> accounts(store).handle(id, OpenAccount("b")) },
        ) {
            assertThat(it.a.isSuccess).isNotEqualTo(it.b.isSuccess)
            assertThat(it.a.exceptionOrNull() ?: it.b.exceptionOrNull())
                .isInstanceOfAny(ConcurrencyException::class.java, CommandRejectedException::class.java)
            assertThat(load(it.subject).state.owner).isEqualTo(if (it.a.isSuccess) "a" else "b")
            assertThat(load(it.subject).version).isEqualTo(1)
        }
    }

    @Test
    fun `a command either makes it into a replaced history or is rejected`() {
        race(
            schema,
            prepare = { openAccount(balance = 100) },
            a = { store, id -> AggregateRepository(Account, store.events, Snapshotting.every(1)).handle(id, Deposit(5)) },
            b = { store, id ->
                store.events.replaceStream(accounts(store).streamId(id)) { events ->
                    val total = events.map { it.event }.filterIsInstance<MoneyDeposited>().sumOf { it.amount }
                    listOf(NewEvent(AccountOpened("Ada")), NewEvent(MoneyDeposited(total)))
                }
            },
        ) {
            it.b.getOrThrow()
            if (it.a.isFailure) assertConflict(it.a)
            assertThat(load(it.subject).state.balance).isEqualTo(if (it.a.isSuccess) 105 else 100)
            val withSnapshots = AggregateRepository(Account, store.events, Snapshotting.every(1))
            assertThat(withSnapshots.load(it.subject)).isEqualTo(load(it.subject))
        }
    }

    @Test
    fun `nothing is written after a store has been sealed`() {
        race(
            schema,
            prepare = {
                store.events.unseal()
                openAccount()
            },
            a = { store, id -> accounts(store).handle(id, Deposit(5)) },
            b = { store, id ->
                store.events.seal()
                accounts(store).load(id).version
            },
        ) {
            if (it.a.isFailure) assertThat(it.a.exceptionOrNull()).isInstanceOf(StoreSealedException::class.java)
            assertThat(load(it.subject).version).isEqualTo(if (it.a.isSuccess) 3 else 2)
            assertThat(it.b.getOrThrow()).describedAs("version seen once sealed").isEqualTo(load(it.subject).version)
        }
    }

    /** Accounts under a name of their own, so that a backfill has nothing else to do. */
    private class SeparateAccount(override val name: String) :
        Aggregate<AccountCommand, AccountState, AccountEvent> by Account

    private class Registration(val id: UUID, val aggregate: SeparateAccount) {
        val recorder = Recorder(aggregate.name, aggregate = aggregate)
    }

    @Test
    fun `a projection registered during a command misses nothing`() {
        race(
            schema,
            prepare = {
                val id = UUID.randomUUID()
                val aggregate = SeparateAccount("account-$id")
                AggregateRepository(aggregate, store.events).handle(id, OpenAccount("Ada"))
                Registration(id, aggregate)
            },
            a = { store, subject -> AggregateRepository(subject.aggregate, store.events).handle(subject.id, Deposit(5)) },
            // Also does the backfill, which must not run past a command that is still to be committed.
            b = { store, subject -> processAll(subject.recorder, on = store) },
        ) {
            it.a.getOrThrow()
            it.b.getOrThrow()
            processAll(it.subject.recorder)
            assertThat(it.subject.recorder.versions(it.subject.id)).containsExactly(1, 2)
        }
    }

    @Test
    fun `an event stored while a projection is working is handled once`() {
        val recorder = Recorder("recorder")
        store.projections.register(recorder)
        race(
            schema,
            prepare = {
                processAll(recorder)
                openAccount()
            },
            a = { store, id -> accounts(store).handle(id, Deposit(5)) },
            b = { store, _ -> store.projections.processNext(recorder) },
        ) {
            it.a.getOrThrow()
            it.b.getOrThrow()
            processAll(recorder)
            assertThat(recorder.versions(it.subject)).containsExactly(1, 2, 3)
        }
    }

    @Test
    fun `two workers never handle the same event`() {
        val recorder = Recorder("recorder")
        store.projections.register(recorder)
        race(
            schema,
            prepare = {
                processAll(recorder)
                openAccount()
            },
            a = { store, _ -> store.projections.processNext(recorder) },
            // The new event gives the second worker a task of its own for the same stream.
            b = { store, id ->
                accounts(store).handle(id, Deposit(5))
                store.projections.processNext(recorder)
            },
        ) {
            it.a.getOrThrow()
            it.b.getOrThrow()
            processAll(recorder)
            assertThat(recorder.versions(it.subject)).containsExactly(1, 2, 3)
        }
    }

    @Test
    fun `a projection follows a history that is replaced while it is working`() {
        val recorder = Recorder("recorder")
        store.projections.register(recorder)
        race(
            schema,
            prepare = { openAccount().also { processAll(recorder) }.also { accounts(store).handle(it, Deposit(5)) } },
            a = { store, _ -> store.projections.processNext(recorder) },
            b = { store, id ->
                store.events.replaceStream(accounts(store).streamId(id)) { events -> events.take(2).map { it.toNewEvent() } }
            },
        ) {
            it.a.getOrThrow()
            it.b.getOrThrow()
            processAll(recorder)
            assertThat(recorder.versions(it.subject)).containsExactly(1, 2)
        }
    }

    @Test
    fun `an event stored while several streams are processed is handled once`() {
        val recorder = Recorder("recorder", streams = 10)
        store.projections.register(recorder)
        race(
            schema,
            prepare = {
                processAll(recorder)
                openAccount() to openAccount()
            },
            a = { store, (id, _) -> accounts(store).handle(id, Deposit(5)) },
            b = { store, _ -> store.projections.processNext(recorder) },
        ) {
            it.a.getOrThrow()
            it.b.getOrThrow()
            processAll(recorder)
            assertThat(recorder.versions(it.subject.first)).containsExactly(1, 2, 3)
            assertThat(recorder.versions(it.subject.second)).containsExactly(1, 2)
        }
    }

    @Test
    fun `workers that take several streams never handle the same event`() {
        for (other in listOf(1, 10)) {
            val recorder = Recorder("recorder-$other", streams = 10)
            val same = object : Projection by recorder {
                override val options = ProjectionOptions(maxStreamsPerTransaction = other)
            }
            store.projections.register(recorder)
            race(
                schema,
                prepare = {
                    processAll(recorder)
                    openAccount() to openAccount()
                },
                a = { store, _ -> store.projections.processNext(recorder) },
                b = { store, (first, second) ->
                    accounts(store).handle(second, Deposit(5))
                    accounts(store).handle(first, Deposit(5))
                    store.projections.processNext(same)
                },
            ) {
                it.a.getOrThrow()
                it.b.getOrThrow()
                processAll(recorder)
                assertThat(recorder.versions(it.subject.first)).containsExactly(1, 2, 3)
                assertThat(recorder.versions(it.subject.second)).containsExactly(1, 2, 3)
            }
        }
    }

    @Test
    fun `processing several streams follows a history that is replaced meanwhile`() {
        val recorder = Recorder("recorder", streams = 10)
        store.projections.register(recorder)
        race(
            schema,
            prepare = {
                val ids = openAccount() to openAccount()
                processAll(recorder)
                accounts(store).handle(ids.first, Deposit(5))
                accounts(store).handle(ids.second, Deposit(5))
                ids
            },
            a = { store, _ -> store.projections.processNext(recorder) },
            b = { store, (id, _) ->
                store.events.replaceStream(accounts(store).streamId(id)) { events -> events.take(2).map { it.toNewEvent() } }
            },
        ) {
            it.a.getOrThrow()
            it.b.getOrThrow()
            processAll(recorder)
            assertThat(recorder.versions(it.subject.first)).containsExactly(1, 2)
            assertThat(recorder.versions(it.subject.second)).containsExactly(1, 2, 3)
        }
    }

    @Test
    fun `appending to several streams never blocks or overwrites another writer`() {
        race(
            schema,
            prepare = { listOf(openAccount(), openAccount(), UUID.randomUUID()) },
            a = { store, ids ->
                val streams = ids.map(accounts(store)::streamId)
                val latest = store.events.latest(streams)
                val deposit = listOf(NewEvent<Any>(MoneyDeposited(1)))
                store.events.appendAll(streams.map { StreamAppend(it, latest[it]?.revision ?: Revision.NONE, deposit) })
            },
            b = { store, ids -> accounts(store).handle(ids[1], Deposit(5)) },
        ) { result ->
            val versions = result.subject.map { store.events.read(accounts(store).streamId(it)).events.map { event -> event.version } }
            if (result.a.isSuccess) {
                assertThat(versions[0]).containsExactly(1, 2, 3)
                assertThat(versions[2]).containsExactly(1)
            } else {
                assertConflict(result.a)
                assertThat(versions[0]).containsExactly(1, 2)
                assertThat(versions[2]).isEmpty()
            }
            if (result.b.isFailure) assertConflict(result.b)
            assertThat(versions[1]).hasSize(2 + listOf(result.a, result.b).count { it.isSuccess })
        }
    }

    private class Handover(val id: UUID, val old: Recorder, val new: Recorder)

    private fun prepareHandover(): Handover {
        val name = "handover-${UUID.randomUUID()}"
        val old = Recorder(name, 1, Rollout.HANDOVER)
        val new = Recorder(name, 2, Rollout.HANDOVER)
        store.projections.register(old)
        store.projections.register(new)
        return Handover(openAccount(), old, new)
    }

    private fun assertHandedOver(subject: Handover) {
        accounts(store).handle(subject.id, Deposit(7))
        processAll(subject.old, subject.new)
        val lastVersion = load(subject.id).version
        assertThat(subject.old.versions(subject.id) + subject.new.versions(subject.id))
            .containsExactlyElementsOf((1..lastVersion).toList())
        assertThat(subject.new.versions(subject.id)).contains(lastVersion)
    }

    @Test
    fun `an event stored during a handover goes to exactly one version`() {
        race(
            schema,
            prepare = ::prepareHandover,
            a = { store, subject -> accounts(store).handle(subject.id, Deposit(5)) },
            b = { store, subject -> store.projections.handover(subject.new.id) },
        ) {
            it.a.getOrThrow()
            it.b.getOrThrow()
            assertHandedOver(it.subject)
        }
    }

    @Test
    fun `a handover during processing repeats and skips nothing`() {
        race(
            schema,
            prepare = ::prepareHandover,
            a = { store, subject -> store.projections.processNext(subject.old) },
            b = { store, subject ->
                store.projections.handover(subject.new.id)
                accounts(store).handle(subject.id, Deposit(5))
                store.projections.processNext(subject.new)
            },
        ) {
            it.a.getOrThrow()
            it.b.getOrThrow()
            assertHandedOver(it.subject)
        }
    }

    @Test
    fun `a waiting command succeeds when the transaction ahead of it is rolled back`() {
        val id = openAccount()
        val waiting = store.events.runCatching {
            transaction {
                accounts(store).handle(id, Withdraw(100))
                val other = startUntilBlocked { accounts(store).handle(id, Withdraw(100)) }
                assertThat(other.isDone).describedAs("waiting for the first transaction").isFalse()
                throw RolledBack(other)
            }
        }.exceptionOrNull() as RolledBack

        assertThat(waiting.other.outcome().getOrThrow().version).isEqualTo(3)
        assertThat(load(id).state.balance).isEqualTo(0)
    }

    private class RolledBack(val other: FutureTask<out Loaded<*>>) : RuntimeException()

    @Test
    fun `of two transactions that change aggregates in opposite order one is cancelled as a whole`() {
        val first = openAccount(balance = 0)
        val second = openAccount(balance = 0)
        lateinit var other: FutureTask<out Any>
        val result = runCatching {
            store.events.transaction {
                accounts(store).handle(first, Deposit(1))
                other = startUntilBlocked {
                    store.events.transaction {
                        accounts(store).handle(second, Deposit(10))
                        accounts(store).handle(first, Deposit(10))
                    }
                }
                accounts(store).handle(second, Deposit(1))
            }
        }
        val otherResult = other.outcome()

        assertThat(result.isSuccess).isNotEqualTo(otherResult.isSuccess)
        val winner = if (result.isSuccess) 1L else 10L
        assertThat(listOf(first, second).map { load(it).state.balance }).containsExactly(winner, winner)
        assertThat(result.exceptionOrNull() ?: otherResult.exceptionOrNull())
            .isInstanceOfAny(PessimisticLockingFailureException::class.java)
    }
}
