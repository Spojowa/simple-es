package io.simplees.core.migration

import io.simplees.core.NewEvent
import io.simplees.core.RecordedEvent
import io.simplees.core.Revision
import io.simplees.core.StreamId
import io.simplees.core.newEventId
import io.simplees.core.projection.Projection
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.ProjectionState
import io.simplees.core.projection.ProjectionStatus
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.projection.Rollout
import io.simplees.core.projection.StreamEvents
import io.simplees.core.projection.caughtUp
import io.simplees.core.store.EventStore
import io.simplees.core.store.SealableEventStore
import io.simplees.core.store.StoreState
import io.simplees.core.store.StreamAppend
import java.time.Duration

/**
 * Moves all events to a new store while the old one stays in use.
 *
 * 1. Add [replication] to the projections running on the old store. It copies the existing streams and then
 *    follows new events.
 * 2. Let the application use a [SwitchableEventStore], and build new read models from the new store.
 * 3. Call [cutOver]. Writes are refused for the moment it takes to copy the last events.
 *
 * Copying is idempotent, so the stores may be in different databases.
 *
 * @param options by default, up to 100 aggregates are copied in one transaction. A higher
 *   [ProjectionOptions.concurrency] is faster but leaves less of the database to the application.
 * @param transform turns each event into zero or more events of the new store. It must be pure, because it can
 *   run more than once. Use [RecordedEvent.toNewEvent] to keep metadata and time.
 */
class StoreMigration(
    name: String,
    private val source: SealableEventStore,
    private val sourceProjections: ProjectionStore,
    private val target: EventStore,
    options: ProjectionOptions = ProjectionOptions(maxStreamsPerTransaction = 100),
    private val transform: (RecordedEvent<Any>) -> List<NewEvent<Any>> = { listOf(it.toNewEvent()) },
) {
    val name: String = name

    /** Whether the old store is still in use, and how far the replication is, null if it has not been started. */
    fun status(): Pair<StoreState, ProjectionStatus?> = source.state() to sourceProjections.status(replication.id)

    init {
        require(options.rollout == Rollout.REBUILD) { "Replication has to start from the first event" }
    }

    val replication: Projection = object : Projection {
        override val id = ProjectionId("store-migration:$name")
        override val aggregateTypes = Projection.ALL_AGGREGATES
        override val options = options

        override fun handle(stream: StreamId, events: List<RecordedEvent<Any>>) =
            handleAll(listOf(StreamEvents(stream, events)))

        override fun handleAll(streams: List<StreamEvents>) = target.transaction {
            val latest = target.latest(streams.map { it.stream })
            val appends = streams.mapNotNull { (stream, events) ->
                val copied = latest[stream]?.events?.lastOrNull()?.metadata?.get(SOURCE_VERSION)?.toLong() ?: 0
                val copies = events.filter { it.version > copied }.flatMap(::copy)
                if (copies.isEmpty()) null else StreamAppend(stream, latest[stream]?.revision ?: Revision.NONE, copies)
            }
            target.appendAll(appends)
        }

        private fun copy(original: RecordedEvent<Any>) = transform(original).mapIndexed { index, it ->
            // Only one of several events can keep the identity of the original.
            val id = if (index > 0 && it.id == original.id) newEventId() else it.id
            it.copy(id = id, metadata = it.metadata + (SOURCE_VERSION to original.version.toString()))
        }

        override fun reset(stream: StreamId) {
            if (target.read(stream, toVersion = 0).revision.version > 0) target.replaceStream(stream) { emptyList() }
        }
    }

    /**
     * Seals the old store, copies what is left and marks the old store as migrated.
     *
     * Process managers on the old store must have nothing left to do, because they could no longer send commands.
     * If that or the copying takes longer than [timeout], the old store is opened again and this throws
     * [IllegalStateException]; it can then simply be repeated.
     */
    fun cutOver(timeout: Duration = Duration.ofSeconds(30)) {
        val deadline = System.nanoTime() + timeout.toNanos()
        while (true) {
            source.seal()
            try {
                if (sideEffectsFinished()) {
                    copyRemaining(deadline)
                    source.markMigrated()
                    return
                }
            } catch (e: Throwable) {
                source.unseal()
                throw e
            }
            source.unseal()
            check(System.nanoTime() < deadline) { "Process managers on the old store are still busy" }
            Thread.sleep(POLL_MILLIS)
        }
    }

    private fun sideEffectsFinished() = sourceProjections.statuses()
        .filter { it.rollout == Rollout.HANDOVER && it.state in ACTIVE }
        .all { it.caughtUp }

    private fun copyRemaining(deadline: Long) {
        sourceProjections.retryFailed(replication.id)
        while (true) {
            while (sourceProjections.processNext(replication) || sourceProjections.backfillNext(replication)) {
                check(System.nanoTime() < deadline) { "Copying the remaining events took too long" }
            }
            val status = checkNotNull(sourceProjections.status(replication.id)) { "Replication was never started" }
            if (status.caughtUp) return
            check(System.nanoTime() < deadline) { "Replication cannot catch up: $status" }
            Thread.sleep(POLL_MILLIS)
        }
    }

    companion object {
        /** Metadata of copied events: the version of the original in the old store. */
        const val SOURCE_VERSION = "source-version"
        private const val POLL_MILLIS = 50L
        private val ACTIVE = setOf(
            ProjectionState.LIVE,
            ProjectionState.SUPERSEDED,
        )
    }
}
