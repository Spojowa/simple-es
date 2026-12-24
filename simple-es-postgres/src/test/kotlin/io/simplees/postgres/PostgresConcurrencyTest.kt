package io.simplees.postgres

import io.simplees.core.AggregateRepository
import io.simplees.core.RecordedEvent
import io.simplees.core.projection.AggregateProjection
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.ProjectionRunner
import io.simplees.core.projection.Rollout
import io.simplees.samples.Account
import io.simplees.samples.AccountEvent
import io.simplees.samples.BalanceProjection
import io.simplees.samples.Deposit
import io.simplees.samples.OpenAccount
import io.simplees.testing.TestDatabase
import io.simplees.testing.await
import io.simplees.testing.sampleEvents
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.jdbc.core.JdbcTemplate
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread

/** Several writers and application instances working on the same tables. */
class PostgresConcurrencyTest {
    private val schema = newSchema()
    private val store = postgresStore(schema)
    private val accounts = AggregateRepository(Account, store.events)
    private val jdbc = JdbcTemplate(TestDatabase.dataSource)

    /** Counts events in a table, which is only right if every event is handled exactly once. */
    private inner class CountingProjection(
        version: Int = 1,
        rollout: Rollout = Rollout.REBUILD,
        private val afterWrite: () -> Unit = {},
    ) : AggregateProjection<AccountEvent>(
        Account, "counting", version,
        ProjectionOptions(rollout, batchSize = 3, concurrency = 3, maxAttempts = 1000, initialBackoff = Duration.ofMillis(5)),
    ) {
        val table = "${schema.tablePrefix}count_v$version"

        init {
            jdbc.execute("CREATE TABLE IF NOT EXISTS $table (id UUID PRIMARY KEY, events BIGINT NOT NULL, last BIGINT NOT NULL)")
        }

        override fun project(id: UUID, events: List<RecordedEvent<AccountEvent>>) {
            jdbc.update(
                "INSERT INTO $table AS t VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET events = t.events + ?, last = ?",
                id, events.size, events.last().version, events.size, events.last().version,
            )
            afterWrite()
        }

        override fun reset(id: UUID) {
            jdbc.update("DELETE FROM $table WHERE id = ?", id)
        }

        fun counts(): Map<UUID, Long> =
            jdbc.query("SELECT id, events FROM $table") { rs, _ -> rs.uuid("id") to rs.getLong("events") }.toMap()
    }

    private fun runner(vararg projections: AggregateProjection<*>, poll: Duration = Duration.ofMillis(50)) = ProjectionRunner(
        PostgresEventStore(TestDatabase.dataSource, sampleEvents, schema),
        store.projections, projections.toList(), poll,
    )

    @Test
    fun `instances share the work and handle every event once, even when handlers fail`() {
        val calls = AtomicInteger()
        val projection = CountingProjection { if (calls.incrementAndGet() % 7 == 0) error("injected failure after writing") }
        val ids = List(10) { UUID.randomUUID() }
        val instances = List(3) { runner(projection).also { it.start() } }
        val writers = ids.map { id ->
            thread {
                accounts.handle(id, OpenAccount("owner"))
                repeat(19) { accounts.handle(id, Deposit(1)) }
            }
        }
        writers.forEach { it.join() }

        await("all events are counted", seconds = 30) { projection.counts() == ids.associateWith { 20L } }
        await("the queue is empty") { store.projections.status(projection.id)!!.pendingTasks == 0L }
        instances.forEach { it.close() }
        assertThat(projection.counts()).isEqualTo(ids.associateWith { 20L })
    }

    @Test
    fun `a handover under load gives every event to exactly one version`() {
        val v1 = CountingProjection(1, Rollout.HANDOVER)
        val v2 = CountingProjection(2, Rollout.HANDOVER)
        val instances = List(2) { runner(v1, v2).also { it.start() } }
        val ids = List(6) { UUID.randomUUID() }
        val finished = AtomicBoolean()
        val written = ConcurrentHashMap<UUID, Long>()
        val writers = ids.map { id ->
            thread {
                accounts.handle(id, OpenAccount("owner"))
                while (!finished.get()) written[id] = accounts.handle(id, Deposit(1)).version
            }
        }
        await("both versions are waiting") { v1.counts().size == ids.size }
        store.projections.handover(ProjectionId("counting", 2))
        await("the new version works") { v2.counts().size == ids.size }
        finished.set(true)
        writers.forEach { it.join() }

        await("both queues are empty", seconds = 30) {
            store.projections.statuses().all { it.pendingTasks == 0L && it.failedStreams == 0L }
        }
        instances.forEach { it.close() }
        val total = ids.associateWith { v1.counts().getValue(it) + v2.counts().getValue(it) }
        assertThat(total).isEqualTo(written.toMap())
    }

    @Test
    fun `a handover waits for running handlers`() {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val v1 = CountingProjection(1, Rollout.HANDOVER) {
            entered.countDown()
            release.await(20, TimeUnit.SECONDS)
        }
        val v2 = CountingProjection(2, Rollout.HANDOVER)
        runner(v1).use { runner ->
            runner.start()
            await("the first version is registered") { store.projections.status(v1.id) != null }
            store.projections.register(v2)
            accounts.handle(UUID.randomUUID(), OpenAccount("Ada"))
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue()

            val handover = thread { store.projections.handover(v2.id) }
            handover.join(300)
            assertThat(handover.isAlive).describedAs("the handover is waiting").isTrue()
            release.countDown()
            handover.join(5_000)
            assertThat(handover.isAlive).isFalse()
        }
        assertThat(store.projections.liveVersion("counting")).isEqualTo(2)
    }

    @Test
    fun `new projection versions registered under load miss nothing`() {
        val ids = ConcurrentHashMap.newKeySet<UUID>()
        val finished = AtomicBoolean()
        val writers = List(4) {
            thread { while (!finished.get()) UUID.randomUUID().let { id -> accounts.handle(id, OpenAccount("o")); ids += id } }
        }
        Thread.sleep(200)
        val projection = CountingProjection()
        runner(projection).use { runner ->
            runner.start()
            Thread.sleep(300)
            finished.set(true)
            writers.forEach { it.join() }
            await("every account is counted", seconds = 30) { projection.counts().size == ids.size }
        }
        assertThat(projection.counts()).isEqualTo(ids.associateWith { 1L })
    }

    @Test
    fun `a slow projection does not hold up writers`() {
        val id = UUID.randomUUID()
        accounts.handle(id, OpenAccount("Ada"))
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val projection = BalanceProjection { _, _ ->
            entered.countDown()
            release.await(20, TimeUnit.SECONDS)
        }
        runner(projection).use { runner ->
            runner.start()
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue()

            val threads = Executors.newSingleThreadExecutor()
            val write = threads.submit { accounts.handle(id, Deposit(7)) }
            try {
                write.get(5, TimeUnit.SECONDS)
            } finally {
                release.countDown()
                threads.shutdown()
            }
            await("the new event is handled too") { projection.balances[id] == 7L }
        }
    }

    @Test
    fun `a registration that has to wait lets other writers pass`() {
        val writing = CountDownLatch(1)
        val release = CountDownLatch(1)
        val long = thread {
            store.events.transaction {
                accounts.handle(UUID.randomUUID(), OpenAccount("Ada"))
                writing.countDown()
                release.await(20, TimeUnit.SECONDS)
            }
        }
        writing.await(10, TimeUnit.SECONDS)
        val registering = startUntilBlocked { store.projections.register(BalanceProjection()) }

        // Without giving way, this would wait until the long transaction ends.
        val writes = startUntilBlocked { repeat(5) { accounts.handle(UUID.randomUUID(), OpenAccount("Grace")) } }
        writes.get(5, TimeUnit.SECONDS)
        assertThat(registering.isDone).isFalse()

        release.countDown()
        long.join()
        registering.get(5, TimeUnit.SECONDS)
        assertThat(store.projections.statuses()).hasSize(1)
    }

    @Test
    fun `registration waits for running transactions, so backfill sees their events`() {
        val id = UUID.randomUUID()
        val projection = BalanceProjection()
        val registering = Thread { store.projections.register(projection) }
        store.events.transaction {
            accounts.handle(id, OpenAccount("Ada"))
            accounts.handle(id, Deposit(3))
            registering.start()
            registering.join(300)
            assertThat(registering.isAlive).describedAs("registration is waiting").isTrue()
            accounts.handle(id, Deposit(4))
        }
        registering.join(5_000)
        assertThat(registering.isAlive).isFalse()

        runner(projection).runUntilIdle()
        assertThat(projection.balances).isEqualTo(mapOf(id to 7L))
    }
}
