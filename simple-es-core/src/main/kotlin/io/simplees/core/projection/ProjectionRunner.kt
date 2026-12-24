package io.simplees.core.projection

import io.simplees.core.store.EventStore
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import java.time.Duration

/**
 * Runs projections in coroutines.
 *
 * A commit wakes the interested projections at once. Every [pollInterval] they also look for work on their own,
 * which picks up retries, events written by other instances, and anything left behind by a crash.
 *
 * @param maxConcurrency most streams processed at once over all projections; each uses one database connection
 */
class ProjectionRunner(
    eventStore: EventStore,
    private val store: ProjectionStore,
    projections: List<Projection>,
    private val pollInterval: Duration = Duration.ofSeconds(5),
    maxConcurrency: Int = 4,
) : AutoCloseable {
    private val log = LoggerFactory.getLogger(javaClass)
    private val dispatcher: CoroutineDispatcher = Dispatchers.IO.limitedParallelism(maxConcurrency)
    private var job: Job? = null

    private val workers = projections.map(::Worker)

    init {
        val duplicates = projections.groupBy { it.id }.filterValues { it.size > 1 }.keys
        require(duplicates.isEmpty()) { "Projections registered more than once: $duplicates" }
        eventStore.addCommitListener { stream ->
            workers.filter { it.projection.accepts(stream.aggregateType) }.forEach { it.wake() }
        }
    }

    /** Registers all projections and starts processing. */
    @Synchronized
    fun start() {
        if (job != null) return
        workers.sortedBy { it.projection.id.version }.forEach { store.register(it.projection) }
        reportMismatches()
        val supervisor = SupervisorJob()
        val scope = CoroutineScope(supervisor + dispatcher)
        workers.forEach { it.launchIn(scope) }
        job = supervisor
    }

    private fun reportMismatches() {
        val known = workers.map { it.projection.id }.toSet()
        val (retired, active) = store.statuses().partition { it.state == ProjectionState.RETIRED }
        retired.filter { it.id in known }.forEach {
            log.error("Projection {} was retired and does nothing. Remove it, or use a new version", it.id)
        }
        active.filter { it.id !in known }.forEach {
            log.warn(
                "Projection {} is not part of this application, but events are still queued for it ({} waiting). " +
                    "Retire it unless another application runs it", it.id, it.pendingTasks,
            )
        }
    }

    /** Stops processing after the streams being handled right now are finished. */
    @Synchronized
    override fun close() {
        val running = job ?: return
        runBlocking { running.cancelAndJoin() }
        job = null
    }

    /**
     * Processes everything that is due on the calling thread and returns. Meant for tests: with this instead of
     * [start], projections are deterministic. Retries scheduled for later are not awaited.
     */
    fun runUntilIdle() {
        val projections = workers.map { it.projection }.sortedBy { it.id.version }
        projections.forEach(store::register)
        do {
            var progressed = false
            for (projection in projections) {
                while (store.processNext(projection) || store.backfillNext(projection)) progressed = true
                promoteIfReady(projection)
            }
        } while (progressed)
    }

    private fun promoteIfReady(projection: Projection) {
        val options = projection.options
        if (options.autoPromote && options.rollout == Rollout.REBUILD && store.promoteIfReady(projection.id)) {
            log.info("Projection {} has caught up and is now live", projection.id)
        }
    }

    private inner class Worker(val projection: Projection) {
        // One token per coroutine: a wake-up during processing is kept, and surplus ones are dropped.
        private val signal = Channel<Unit>(projection.options.concurrency, BufferOverflow.DROP_OLDEST)

        fun wake() {
            signal.trySend(Unit)
        }

        fun launchIn(scope: CoroutineScope) = repeat(projection.options.concurrency) {
            scope.launch(CoroutineName("projection-${projection.id}")) {
                while (isActive) {
                    try {
                        drain()
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Throwable) {
                        // Errors too: a coroutine that ends here would never be started again.
                        log.error("Projection {} could not process its queue; trying again later", projection.id, e)
                    }
                    withTimeoutOrNull(pollInterval.toMillis()) { signal.receive() }
                }
            }
        }

        private fun CoroutineScope.drain() {
            var processed = 0
            while (isActive) {
                // Backfill in between as well, or steady traffic would keep it from ever finishing.
                if (processed++ % BACKFILL_EVERY == 0) store.backfillNext(projection)
                if (!store.processNext(projection) && !store.backfillNext(projection)) break
            }
            promoteIfReady(projection)
        }
    }

    private companion object {
        const val BACKFILL_EVERY = 100
    }
}
