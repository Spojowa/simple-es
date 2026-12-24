package io.simplees.testing

import io.simplees.core.Aggregate
import io.simplees.core.AggregateRepository
import io.simplees.core.CommandRejectedException
import io.simplees.core.ConcurrencyException
import io.simplees.core.Snapshotting
import io.simplees.core.StreamId
import io.simplees.core.store.EventStore
import io.simplees.samples.Account
import io.simplees.samples.AccountCommand
import io.simplees.samples.AccountEvent
import io.simplees.samples.AccountOpened
import io.simplees.samples.AccountState
import io.simplees.samples.Deposit
import io.simplees.samples.MoneyDeposited
import io.simplees.samples.OpenAccount
import io.simplees.samples.Withdraw
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** Runs [block] on another thread while this one stands still, and returns its result. */
fun <T> elsewhere(block: () -> T): T = try {
    CompletableFuture.supplyAsync(block).get(10, TimeUnit.SECONDS)
} catch (e: ExecutionException) {
    throw e.cause!!
}

/**
 * Races between writers of one aggregate, which every event store must decide in the same way.
 *
 * The writer under test is stopped inside `decide`, after it has loaded the state and before it stores events.
 */
abstract class RaceContract {
    protected abstract fun createStore(): TestStore

    private val store by lazy { createStore().events }
    private val accounts by lazy { AggregateRepository(Account, store) }
    private val id = UUID.randomUUID()

    private class StoppingAccount(private val stop: (AccountState) -> Unit) :
        Aggregate<AccountCommand, AccountState, AccountEvent> by Account {
        override fun decide(command: AccountCommand, state: AccountState): List<AccountEvent> {
            stop(state)
            return Account.decide(command, state)
        }
    }

    /** Accounts whose commands are interrupted by [stop], which receives the state they are based on. */
    private fun stoppingAccounts(stop: (AccountState) -> Unit) = AggregateRepository(StoppingAccount(stop), store)

    @Test
    fun `a command based on an outdated state is rejected and not repeated`() {
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(id, Deposit(100))
        val decidedOn = mutableListOf<Long>()
        val slow = stoppingAccounts {
            decidedOn += it.balance
            elsewhere { accounts.handle(id, Deposit(1)) }
        }

        assertThatThrownBy { slow.handle(id, Withdraw(100)) }.isInstanceOf(ConcurrencyException::class.java)

        assertThat(decidedOn).containsExactly(100)
        assertThat(accounts.load(id).state.balance).isEqualTo(101)
        assertThat(accounts.load(id).version).isEqualTo(3)
    }

    @Test
    fun `a caller that asks for more attempts has the command decided on the new state`() {
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(id, Deposit(100))
        val decidedOn = mutableListOf<Long>()
        val slow = stoppingAccounts {
            decidedOn += it.balance
            if (decidedOn.size == 1) elsewhere { accounts.handle(id, Withdraw(100)) }
        }

        assertThatThrownBy { slow.handle(id, Withdraw(100), attempts = 2) }
            .isInstanceOf(CommandRejectedException::class.java).hasMessage("Insufficient funds")

        assertThat(decidedOn).containsExactly(100, 0)
        assertThat(accounts.load(id).state.balance).isEqualTo(0)
    }

    @Test
    fun `a command that is sent twice at the same time is handled once and both senders succeed`() {
        accounts.handle(id, OpenAccount("Ada"))
        val slow = stoppingAccounts { elsewhere { accounts.handle(id, Deposit(10), commandId = "request-1") } }

        assertThat(slow.handle(id, Deposit(10), commandId = "request-1").state.balance).isEqualTo(10)

        assertThat(accounts.load(id).version).isEqualTo(2)
    }

    @Test
    fun `gives up when every attempt is overtaken`() {
        accounts.handle(id, OpenAccount("Ada"))
        val slow = stoppingAccounts { elsewhere { accounts.handle(id, Deposit(1)) } }

        assertThatThrownBy { slow.handle(id, Deposit(1000), attempts = 3) }.isInstanceOf(ConcurrencyException::class.java)

        assertThat(accounts.load(id).state.balance).isEqualTo(3)
    }

    @Test
    fun `an aggregate is created only once`() {
        val slow = stoppingAccounts { elsewhere { accounts.handle(id, OpenAccount("Grace")) } }

        assertThatThrownBy { slow.handle(id, OpenAccount("Ada")) }.isInstanceOf(ConcurrencyException::class.java)

        assertThat(accounts.load(id).state.owner).isEqualTo("Grace")
        assertThat(accounts.load(id).version).isEqualTo(1)
    }

    @Test
    fun `of many commands based on the same state only one is stored`() {
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(id, Deposit(100))
        val everyoneHasLoaded = CyclicBarrier(8)
        val simultaneous = stoppingAccounts { everyoneHasLoaded.await(10, TimeUnit.SECONDS) }

        val threads = Executors.newFixedThreadPool(8)
        val results = List(8) { threads.submit<Result<Any>> { runCatching { simultaneous.handle(id, Withdraw(60)) } } }
            .map { it.get() }
        threads.shutdown()

        assertThat(results.count { it.isSuccess }).isEqualTo(1)
        assertThat(results.mapNotNull { it.exceptionOrNull() }).hasSize(7)
            .allSatisfy { assertThat(it).isInstanceOf(ConcurrencyException::class.java) }
        assertThat(accounts.load(id).state.balance).isEqualTo(40)
    }

    @Test
    fun `changes to other aggregates do not get in the way`() {
        val other = UUID.randomUUID()
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(other, OpenAccount("Grace"))
        val slow = stoppingAccounts { elsewhere { accounts.handle(other, Deposit(1)) } }

        assertThat(slow.handle(id, Deposit(5)).state.balance).isEqualTo(5)
    }

    @Test
    fun `a command is rejected when the history was replaced meanwhile, even at the same version`() {
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(id, Deposit(100))
        val slow = stoppingAccounts { elsewhere { replaceDeposits(accounts.streamId(id), with = 1) } }

        assertThatThrownBy { slow.handle(id, Withdraw(100)) }.isInstanceOf(ConcurrencyException::class.java)

        assertThat(accounts.load(id).state.balance).isEqualTo(1)
    }

    @Test
    fun `a snapshot of a history that is replaced while loading is not used`() {
        val stream = accounts.streamId(id)
        AggregateRepository(Account, store, Snapshotting.every(2)).run {
            handle(id, OpenAccount("Ada"))
            handle(id, Deposit(100))
        }
        val replacing = object : EventStore by store {
            override fun loadSnapshot(stream: StreamId) =
                store.loadSnapshot(stream).also { elsewhere { replaceDeposits(stream, with = 1) } }
        }
        assertThat(store.loadSnapshot(stream)).isNotNull()

        val loaded = AggregateRepository(Account, replacing, Snapshotting.every(2)).load(id)

        assertThat(loaded.state.balance).isEqualTo(1)
    }

    private fun replaceDeposits(stream: StreamId, with: Long) = store.replaceStream(stream) { events ->
        events.map { it.toNewEvent(if (it.event is AccountOpened) it.event else MoneyDeposited(with)) }
    }
}
