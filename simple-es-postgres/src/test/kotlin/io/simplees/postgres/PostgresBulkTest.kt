package io.simplees.postgres

import io.simplees.core.AggregateRepository
import io.simplees.core.RecordedEvent
import io.simplees.core.StreamId
import io.simplees.core.projection.Projection
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.ProjectionRunner
import io.simplees.core.projection.StreamEvents
import io.simplees.core.projection.caughtUp
import io.simplees.samples.Account
import io.simplees.samples.Deposit
import io.simplees.samples.OpenAccount
import io.simplees.testing.TestDatabase
import io.simplees.testing.await
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.jdbc.core.JdbcTemplate
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

/** Processing several streams in one transaction. */
class PostgresBulkTest {
    private val schema = newSchema()
    private val store = postgresStore(schema)
    private val accounts = AggregateRepository(Account, store.events)
    private val jdbc = JdbcTemplate(TestDatabase.dataSource)

    /** Writes every event it sees into a table, which a rollback empties again. */
    private inner class Seen(options: ProjectionOptions) : Projection {
        private val table = "${schema.tablePrefix}seen"
        override val id = ProjectionId("seen")
        override val aggregateTypes = setOf("account")
        override val options = options
        val broken: MutableSet<UUID> = ConcurrentHashMap.newKeySet()
        val chunks = CopyOnWriteArrayList<Int>()
        val brokenChunks = AtomicInteger()

        init {
            jdbc.execute("CREATE TABLE $table (id UUID, version BIGINT)")
        }

        override fun handle(stream: StreamId, events: List<RecordedEvent<Any>>) {
            events.forEach { jdbc.update("INSERT INTO $table VALUES (?, ?)", stream.id, it.version) }
            check(stream.id !in broken) { "injected failure" }
        }

        override fun handleAll(streams: List<StreamEvents>) {
            chunks += streams.size
            if (streams.any { it.stream.id in broken }) brokenChunks.incrementAndGet()
            super.handleAll(streams)
        }

        override fun reset(stream: StreamId) {
            jdbc.update("DELETE FROM $table WHERE id = ?", stream.id)
        }

        fun versions(): Map<UUID, List<Long>> = jdbc.query("SELECT * FROM $table ORDER BY version") { rs, _ ->
            rs.uuid("id") to rs.getLong("version")
        }.groupBy({ it.first }, { it.second })
    }

    private fun open(count: Int, deposits: Int = 2) = List(count) {
        UUID.randomUUID().also { id ->
            accounts.handle(id, OpenAccount("owner"))
            repeat(deposits) { accounts.handle(id, Deposit(1)) }
        }
    }

    private fun runUntilIdle(projection: Projection) =
        ProjectionRunner(store.events, store.projections, listOf(projection)).runUntilIdle()

    @Test
    fun `takes more streams at once as long as that is fast`() {
        val ids = open(100)
        val seen = Seen(ProjectionOptions(maxStreamsPerTransaction = 40, batchSize = 2))

        runUntilIdle(seen)

        assertThat(seen.versions()).isEqualTo(ids.associateWith { listOf(1L, 2L, 3L) })
        assertThat(seen.chunks.first()).isEqualTo(10)
        assertThat(seen.chunks.max()).isEqualTo(40)
        assertThat(store.projections.statuses().single().caughtUp).isTrue()
    }

    @Test
    fun `broken streams do not keep the others from being handled`() {
        val ids = open(60)
        val seen = Seen(ProjectionOptions(maxStreamsPerTransaction = 50, maxAttempts = 2, initialBackoff = Duration.ZERO))
        seen.broken += listOf(ids[7], ids[31], ids[32])

        runUntilIdle(seen)

        val healthy = ids - seen.broken
        assertThat(seen.versions()).isEqualTo(healthy.associateWith { listOf(1L, 2L, 3L) })
        val failures = store.projections.failures(seen.id)
        assertThat(failures.map { it.stream.id }).containsExactlyInAnyOrderElementsOf(seen.broken)
        assertThat(failures).allMatch { it.failures == 2 && it.parked && it.error.contains("injected failure") }

        seen.broken.clear()
        store.projections.retryFailed(seen.id)
        runUntilIdle(seen)
        assertThat(seen.versions()).isEqualTo(ids.associateWith { listOf(1L, 2L, 3L) })
    }

    @Test
    fun `a stream that has failed is retried alone`() {
        val ids = open(5)
        val seen = Seen(ProjectionOptions(maxStreamsPerTransaction = 10, initialBackoff = Duration.ofMillis(1)))
        seen.broken += ids[2]
        store.projections.register(seen)
        store.projections.backfillNext(seen)
        store.projections.processNext(seen)
        val before = seen.brokenChunks.get()
        assertThat(before).isPositive()

        repeat(3) {
            ids.forEach { id -> accounts.handle(id, Deposit(1)) }
            repeat(4) { store.projections.processNext(seen) }
        }

        assertThat(seen.brokenChunks.get()).isEqualTo(before)
        assertThat(seen.versions()).isEqualTo((ids - ids[2]).associateWith { (1L..6L).toList() })
    }

    @Test
    fun `replaced and replayed streams are reset`() {
        val ids = open(20)
        val seen = Seen(ProjectionOptions(maxStreamsPerTransaction = 20))
        runUntilIdle(seen)

        store.events.replaceStream(accounts.streamId(ids[3])) { events -> events.take(1).map { it.toNewEvent() } }
        store.events.replaceStream(accounts.streamId(ids[4])) { emptyList() }
        accounts.handle(ids[5], Deposit(1))
        runUntilIdle(seen)
        val expected = ids.associateWith { listOf(1L, 2L, 3L) } + (ids[3] to listOf(1L)) + (ids[5] to listOf(1L, 2, 3, 4)) - ids[4]
        assertThat(seen.versions()).isEqualTo(expected)

        store.projections.replayAll(seen.id)
        runUntilIdle(seen)
        assertThat(seen.versions()).isEqualTo(expected)
    }

    @Test
    fun `several workers share the work while events arrive`() {
        val ids = open(60)
        val seen = Seen(ProjectionOptions(maxStreamsPerTransaction = 20, concurrency = 4))
        ProjectionRunner(store.events, store.projections, listOf(seen), Duration.ofMillis(50)).use { runner ->
            runner.start()
            repeat(3) { ids.forEach { accounts.handle(it, Deposit(1)) } }
            await("everything is handled") { store.projections.statuses().single().caughtUp }
        }

        assertThat(seen.versions()).isEqualTo(ids.associateWith { (1L..6L).toList() })
    }
}
