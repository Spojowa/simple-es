package io.simplees.testing

import io.simplees.core.AggregateRepository
import io.simplees.core.CommandRejectedException
import io.simplees.core.ConcurrencyException
import io.simplees.core.NewEvent
import io.simplees.core.Revision
import io.simplees.core.Snapshotting
import io.simplees.core.StreamId
import io.simplees.core.store.Snapshot
import io.simplees.core.store.StoreSealedException
import io.simplees.core.store.StoreState
import io.simplees.core.store.StreamAppend
import io.simplees.samples.Account
import io.simplees.samples.AccountOpened
import io.simplees.samples.AccountState
import io.simplees.samples.Course
import io.simplees.samples.CourseState
import io.simplees.samples.CreateCourse
import io.simplees.samples.Deposit
import io.simplees.samples.DropStudent
import io.simplees.samples.EnrollStudent
import io.simplees.samples.MoneyDeposited
import io.simplees.samples.OpenAccount
import io.simplees.samples.Withdraw
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.Executors

/** Behaviour that every event store must have. */
abstract class EventStoreContract {
    protected abstract fun createStore(): TestStore

    private val store by lazy { createStore().events }
    private val accounts by lazy { AggregateRepository(Account, store) }
    private val id = UUID.randomUUID()
    private val stream = StreamId("account", id)

    @Test
    fun `stores events and rebuilds the state from them`() {
        accounts.handle(id, OpenAccount("Ada"), mapOf("user" to "teller-1"))
        accounts.handle(id, Deposit(100))
        val result = accounts.handle(id, Withdraw(30))

        assertThat(result.state).isEqualTo(AccountState("Ada", 70))
        assertThat(accounts.load(id)).isEqualTo(result)
        val events = store.read(stream).events
        assertThat(events.map { it.version }).containsExactly(1, 2, 3)
        assertThat(events.map { it.position }).isSorted.doesNotHaveDuplicates()
        assertThat(events.first().event).isEqualTo(AccountOpened("Ada"))
        assertThat(events.first().metadata).isEqualTo(mapOf("user" to "teller-1"))
    }

    @Test
    fun `appends to several streams, all or nothing`() {
        accounts.handle(id, OpenAccount("Ada"))
        val other = StreamId("account", UUID.randomUUID())
        val unknown = StreamId("account", UUID.randomUUID())
        val deposits = List(2) { NewEvent<Any>(MoneyDeposited(5)) }

        store.appendAll(
            listOf(
                StreamAppend(stream, Revision(1), deposits),
                StreamAppend(other, Revision.NONE, listOf(NewEvent<Any>(AccountOpened("Grace"))) + deposits),
            ),
        )
        val latest = store.latest(listOf(stream, other, unknown))
        assertThat(latest.keys).containsExactlyInAnyOrder(stream, other)
        assertThat(latest.values.map { it.revision }).containsOnly(Revision(3))
        assertThat(latest.values.map { it.events.single().version }).containsOnly(3L)
        assertThat(accounts.load(id).state.balance).isEqualTo(10)
        assertThat(accounts.load(other.id).state).isEqualTo(AccountState("Grace", 10))
        assertThat(store.read(stream).events.map { it.position }).isSorted

        assertThatThrownBy {
            store.appendAll(listOf(StreamAppend(unknown, null, deposits), StreamAppend(stream, Revision(1), deposits)))
        }.isInstanceOf(ConcurrencyException::class.java)
        assertThat(store.latest(listOf(unknown))).isEmpty()
    }

    @Test
    fun `an unknown aggregate has its initial state`() {
        val loaded = accounts.load(id)

        assertThat(loaded.exists).isFalse()
        assertThat(loaded.state).isEqualTo(Account.initialState)
    }

    @Test
    fun `a rejected command stores nothing`() {
        accounts.handle(id, OpenAccount("Ada"))

        assertThatThrownBy { accounts.handle(id, Withdraw(1)) }
            .isInstanceOf(CommandRejectedException::class.java).hasMessage("Insufficient funds")
        assertThat(accounts.load(id).version).isEqualTo(1)
    }

    @Test
    fun `loads the state at an earlier version`() {
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(id, Deposit(100))
        accounts.handle(id, Deposit(50))

        val earlier = accounts.loadAt(id, 2)

        assertThat(earlier.state.balance).isEqualTo(100)
        assertThat(earlier.version).isEqualTo(2)
    }

    @Test
    fun `refuses to append at an outdated revision`() {
        accounts.handle(id, OpenAccount("Ada"))
        val outdated = store.read(stream).revision
        accounts.handle(id, Deposit(1))

        for (expected in listOf(outdated, Revision.NONE)) {
            assertThatThrownBy { store.append(stream, expected, listOf(NewEvent(MoneyDeposited(5)))) }
                .isInstanceOf(ConcurrencyException::class.java)
        }
        store.append(stream, null, listOf(NewEvent(MoneyDeposited(5))))
        assertThat(accounts.load(id).state.balance).isEqualTo(6)
    }

    @Test
    fun `concurrent commands are each applied exactly once`() {
        accounts.handle(id, OpenAccount("Ada"))
        val threads = Executors.newFixedThreadPool(8)
        val work = List(8) { Callable { repeat(10) { accounts.handle(id, Deposit(1), attempts = 1000) } } }
        threads.invokeAll(work).forEach { it.get() }
        threads.shutdown()

        assertThat(accounts.load(id).state.balance).isEqualTo(80)
        assertThat(accounts.load(id).version).isEqualTo(81)
    }

    @Test
    fun `an id cannot be shared by two aggregate types`() {
        accounts.handle(id, OpenAccount("Ada"))

        assertThatThrownBy { AggregateRepository(Course, store).handle(id, CreateCourse("Kotlin", 1)) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `a failed transaction leaves nothing behind`() {
        val committed = mutableListOf<StreamId>()
        store.addCommitListener { committed += it }

        assertThatThrownBy {
            store.transaction {
                accounts.handle(id, OpenAccount("Ada"))
                accounts.handle(UUID.randomUUID(), OpenAccount("Grace"))
                assertThat(committed).isEmpty()
                error("rollback")
            }
        }.hasMessage("rollback")

        assertThat(accounts.load(id).exists).isFalse()
        assertThat(committed).isEmpty()
        accounts.handle(id, OpenAccount("Ada"))
        assertThat(committed).containsExactly(stream)
    }

    @Test
    fun `keeps the time of copied events`() {
        val time = Instant.parse("2020-01-01T10:15:30.123456Z")
        store.append(stream, null, listOf(NewEvent(AccountOpened("Ada"), recordedAt = time)))

        assertThat(store.read(stream).events.single().recordedAt).isEqualTo(time)
    }

    @Test
    fun `takes a snapshot at every interval and loads from it`() {
        val courses = AggregateRepository(Course, store, Snapshotting.every(5))
        val courseStream = courses.streamId(id)
        val students = List(6) { UUID.randomUUID() }
        courses.handle(id, CreateCourse("Kotlin", 10))
        students.take(3).forEach { courses.handle(id, EnrollStudent(it)) }
        assertThat(store.loadSnapshot(courseStream)).isNull()
        courses.handle(id, EnrollStudent(students[3]))
        assertThat(store.loadSnapshot(courseStream)!!.revision.version).isEqualTo(5)
        courses.handle(id, EnrollStudent(students[4]))
        courses.handle(id, DropStudent(students[0]))

        assertThat(courses.load(id)).isEqualTo(AggregateRepository(Course, store).load(id))
        assertThat(courses.loadAt(id, 2).state.students).containsExactly(students[0])

        // A forged snapshot proves that snapshots are used, and that those of another schema are not.
        store.saveSnapshot(courseStream, Snapshot(Revision(7), 1, """{"title":"Forged","capacity":1,"students":[]}"""))
        assertThat(courses.load(id).state.title).isEqualTo("Forged")
        val newSchema = AggregateRepository(Course, store, Snapshotting.every<CourseState>(5, schemaVersion = 2))
        assertThat(newSchema.load(id).state.title).isEqualTo("Kotlin")
    }

    @Test
    fun `a repeated command is handled once`() {
        accounts.handle(id, OpenAccount("Ada"))
        val first = accounts.handle(id, Deposit(10), commandId = "request-1")
        accounts.handle(id, Deposit(5))

        val repeated = accounts.handle(id, Deposit(10), commandId = "request-1")

        assertThat(first.state.balance).isEqualTo(10)
        assertThat(repeated.state.balance).isEqualTo(15)
        assertThat(accounts.handle(id, Deposit(10), commandId = "request-2").state.balance).isEqualTo(25)
        assertThat(accounts.handle(UUID.randomUUID(), OpenAccount("Grace"), commandId = "request-1").version).isEqualTo(1)
    }

    @Test
    fun `a command can insist on the revision its sender has seen`() {
        accounts.handle(id, OpenAccount("Ada"))
        val seen = accounts.handle(id, Deposit(10)).revision
        accounts.handle(id, Deposit(5))

        assertThatThrownBy { accounts.handle(id, Withdraw(10), attempts = 5, expected = seen) }
            .isInstanceOf(ConcurrencyException::class.java)
        accounts.handle(id, Withdraw(10), expected = accounts.load(id).revision)
        assertThat(accounts.load(id).state.balance).isEqualTo(5)
    }

    @Test
    fun `events have an id that survives copying`() {
        accounts.handle(id, OpenAccount("Ada"))
        accounts.handle(id, Deposit(10))
        val before = store.read(stream).events.map { it.id }

        store.replaceStream(stream) { events -> events.map { it.toNewEvent() } }

        assertThat(before).doesNotHaveDuplicates()
        assertThat(store.read(stream).events.map { it.id }).isEqualTo(before)
    }

    @Test
    fun `an unreadable snapshot is ignored`() {
        val withSnapshots = AggregateRepository(Account, store, Snapshotting.every(2))
        withSnapshots.handle(id, OpenAccount("Ada"))
        withSnapshots.handle(id, Deposit(7))
        store.saveSnapshot(stream, Snapshot(Revision(2), 1, """{"owner":"Ada","balance":"seven"}"""))

        assertThat(withSnapshots.load(id).state).isEqualTo(AccountState("Ada", 7))
    }

    @Test
    fun `lists the streams of an aggregate type in pages`() {
        val ids = List(25) { UUID.randomUUID() }
        ids.forEach { accounts.handle(it, OpenAccount("owner")) }
        AggregateRepository(Course, store).handle(id, CreateCourse("Kotlin", 1))

        val pages = generateSequence(store.streams("account", limit = 10)) { page ->
            store.streams("account", after = page.last().id, limit = 10).takeIf { it.isNotEmpty() }
        }.toList()

        assertThat(pages.map { it.size }).containsExactly(10, 10, 5)
        assertThat(pages.flatten().map { it.id }).containsExactlyInAnyOrderElementsOf(ids)
    }

    @Test
    fun `replaces the history of a stream`() {
        val withSnapshots = AggregateRepository(Account, store, Snapshotting.every(2))
        withSnapshots.handle(id, OpenAccount("Ada"))
        withSnapshots.handle(id, Deposit(10))
        withSnapshots.handle(id, Deposit(20))
        val before = store.read(stream)

        val revision = store.replaceStream(stream) { events ->
            val deposits = events.map { it.event }.filterIsInstance<MoneyDeposited>()
            listOf(events[0].toNewEvent(AccountOpened("Ada Lovelace")), NewEvent(MoneyDeposited(deposits.sumOf { it.amount })))
        }

        assertThat(revision).isEqualTo(Revision(2, generation = 1))
        assertThat(store.loadSnapshot(stream)).isNull()
        assertThat(withSnapshots.load(id).state).isEqualTo(AccountState("Ada Lovelace", 30))
        assertThat(store.read(stream).events[0].recordedAt).isEqualTo(before.events[0].recordedAt)

        // Reaches the version the old history had, which must still not match.
        withSnapshots.handle(id, Deposit(1))
        assertThat(store.read(stream).revision.version).isEqualTo(before.revision.version)
        assertThatThrownBy { store.append(stream, before.revision, listOf(NewEvent(MoneyDeposited(1)))) }
            .isInstanceOf(ConcurrencyException::class.java)
    }

    @Test
    fun `a sealed store can be read but not written`() {
        accounts.handle(id, OpenAccount("Ada"))
        store.seal()

        assertThat(store.state()).isEqualTo(StoreState.SEALED)
        assertThat(accounts.load(id).exists).isTrue()
        assertThatThrownBy { accounts.handle(id, Deposit(1)) }.isInstanceOf(StoreSealedException::class.java)

        store.unseal()
        accounts.handle(id, Deposit(1))
        assertThatThrownBy { store.markMigrated() }.isInstanceOf(IllegalStateException::class.java)
        store.seal()
        store.markMigrated()
        assertThatThrownBy { store.unseal() }.isInstanceOf(IllegalStateException::class.java)
    }
}
