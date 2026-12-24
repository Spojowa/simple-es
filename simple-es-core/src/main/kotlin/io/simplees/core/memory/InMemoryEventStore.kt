package io.simplees.core.memory

import io.simplees.core.ConcurrencyException
import io.simplees.core.EventMetadata
import io.simplees.core.EventTypes
import io.simplees.core.Instrumentation
import io.simplees.core.NewEvent
import io.simplees.core.RecordedEvent
import io.simplees.core.Revision
import io.simplees.core.SerializedEvent
import io.simplees.core.StoredEventType
import io.simplees.core.StreamId
import io.simplees.core.StreamSlice
import io.simplees.core.UnknownEventException
import io.simplees.core.projection.Projection
import io.simplees.core.projection.ProjectionFailure
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionState
import io.simplees.core.projection.ProjectionStatus
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.projection.Rollout
import io.simplees.core.projection.accepts
import io.simplees.core.projection.caughtUp
import io.simplees.core.store.CommitListener
import io.simplees.core.store.SealableEventStore
import io.simplees.core.store.Snapshot
import io.simplees.core.store.StoreSealedException
import io.simplees.core.store.StoreState
import org.slf4j.LoggerFactory
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * Event and projection store for tests, behaving like the PostgreSQL one.
 *
 * Events are kept as JSON, so tests also cover event registration and upcasting. Transactions run one at a time
 * and roll back this store's contents on failure, but not the data a projection keeps elsewhere.
 */
class InMemoryEventStore(
    private val eventTypes: EventTypes,
    private val clock: Clock = Clock.systemUTC(),
    private val instrumentation: Instrumentation = Instrumentation.NONE,
) : SealableEventStore, ProjectionStore {
    private val log = LoggerFactory.getLogger(javaClass)
    private val lock = ReentrantLock()
    private val listeners = CopyOnWriteArrayList<CommitListener>()
    private val committedStreams = linkedSetOf<StreamId>()

    // Immutable, so that a rollback only has to restore the previous reference.
    private var data = Data()

    override fun <T> transaction(block: () -> T): T {
        if (lock.isHeldByCurrentThread) return block()
        val (result, streams) = lock.withLock {
            val before = data
            try {
                val result = block()
                result to committedStreams.toList()
            } catch (e: Throwable) {
                data = before
                throw e
            } finally {
                committedStreams.clear()
            }
        }
        streams.forEach { stream -> listeners.forEach { it.onCommit(stream) } }
        return result
    }

    override fun addCommitListener(listener: CommitListener) {
        listeners += listener
    }

    override fun append(
        stream: StreamId,
        expected: Revision?,
        events: List<NewEvent<Any>>,
    ): List<RecordedEvent<Any>> = transaction {
        val started = System.nanoTime()
        requireWritable()
        val current = stream(stream) ?: StreamData(stream)
        if (expected != null && expected != current.revision) {
            instrumentation.conflicted(stream)
            throw ConcurrencyException(stream, expected)
        }
        val stored = store(events, current.revision.version)
        if (stored.isNotEmpty()) {
            put(current.copy(events = current.events + stored))
            schedule(stream)
            instrumentation.appended(stream, stored.size, Duration.ofNanos(System.nanoTime() - started))
        }
        stored.mapNotNull { it.toRecorded(stream) }
    }

    override fun read(stream: StreamId, afterVersion: Long, toVersion: Long): StreamSlice = transaction {
        val current = stream(stream) ?: return@transaction StreamSlice(Revision.NONE, emptyList())
        val events = current.events.filter { it.version > afterVersion && it.version <= toVersion }
        StreamSlice(current.revision, events.mapNotNull { it.toRecorded(stream) })
    }

    // Compared as text, because PostgreSQL orders UUIDs like that and unlike UUID.compareTo.
    override fun streams(aggregateType: String, after: UUID?, limit: Int): List<StreamId> = transaction {
        data.streams.values.map { it.id }
            .filter { it.aggregateType == aggregateType && (after == null || it.id.toString() > after.toString()) }
            .sortedBy { it.id.toString() }
            .take(limit)
    }

    override fun replaceStream(
        stream: StreamId,
        transform: (List<RecordedEvent<Any>>) -> List<NewEvent<Any>>,
    ): Revision = transaction {
        requireWritable()
        val current = requireNotNull(stream(stream)) { "Stream $stream does not exist" }
        val handovers = data.projections.values.filter { it.accepts(stream) && it.rollout == Rollout.HANDOVER }
        for (projection in handovers.filter { it.state != ProjectionState.STANDBY }) {
            val key = projection.id to stream
            check(key !in data.queue && data.progress[key]?.failed != true) {
                "Cannot replace $stream: projection ${projection.id} has not handled all of its events"
            }
        }
        val replacement = StreamData(
            stream,
            store(transform(current.events.mapNotNull { it.toRecorded(stream) }), afterVersion = 0),
            current.revision.generation + 1,
        )
        put(replacement)
        val skipped = Progress(replacement.revision.version, replacement.generation)
        data = data.copy(progress = data.progress + handovers.associate { (it.id to stream) to skipped })
        schedule(stream)
        replacement.revision
    }

    override fun loadSnapshot(stream: StreamId): Snapshot? = transaction { stream(stream)?.snapshot }

    override fun saveSnapshot(stream: StreamId, snapshot: Snapshot) = transaction {
        val current = requireNotNull(stream(stream)) { "Stream $stream does not exist" }
        val existing = current.snapshot
        if (existing == null || existing.revision.version <= snapshot.revision.version) {
            put(current.copy(snapshot = snapshot))
        }
    }

    override fun storedEventTypes(): List<StoredEventType> = transaction {
        data.streams.values.flatMap { it.events }.map { StoredEventType(it.event.type, it.event.schemaVersion) }
            .distinct().sortedWith(compareBy({ it.name }, { it.schemaVersion }))
    }

    override fun hasCommand(stream: StreamId, commandId: String) = transaction {
        stream(stream)?.events.orEmpty().any { it.metadata[EventMetadata.COMMAND_ID] == commandId }
    }

    override fun copiesOf(stream: StreamId): List<StreamId> = transaction {
        data.streams.values.filter { copy ->
            copy.events.any { it.metadata[EventMetadata.SOURCE_STREAM] == stream.toString() }
        }.map { it.id }
    }

    /** This store does not keep replaced events in the first place. */
    override fun purgeArchive(stream: StreamId) = 0

    override fun state(): StoreState = transaction { data.storeState }

    override fun seal() = transaction {
        check(data.storeState != StoreState.MIGRATED) { "The store has already been migrated" }
        data = data.copy(storeState = StoreState.SEALED)
    }

    override fun unseal() = transaction {
        check(data.storeState != StoreState.MIGRATED) { "The store has already been migrated" }
        data = data.copy(storeState = StoreState.ACTIVE)
    }

    override fun markMigrated() = transaction {
        check(data.storeState != StoreState.ACTIVE) { "Seal the store first" }
        data = data.copy(storeState = StoreState.MIGRATED)
    }

    override fun register(projection: Projection) = transaction {
        val existing = data.projections[projection.id]
        if (existing != null) {
            check(existing.aggregateTypes == projection.aggregateTypes && existing.rollout == projection.options.rollout) {
                "Projection ${projection.id} was registered with other aggregate types or rollout; use a new version"
            }
            return@transaction
        }
        val hasLive = live(projection.id.name) != null
        val handover = projection.options.rollout == Rollout.HANDOVER
        val registered = ProjectionData(
            id = projection.id,
            aggregateTypes = projection.aggregateTypes,
            rollout = projection.options.rollout,
            state = when {
                !hasLive -> ProjectionState.LIVE
                handover -> ProjectionState.STANDBY
                else -> ProjectionState.BUILDING
            },
            paused = projection.options.startPaused,
            startPosition = if (handover) nextPosition() else null,
        )
        put(registered)
        if (!handover) {
            val now = clock.instant()
            val tasks = data.streams.values.filter { projection.accepts(it.id.aggregateType) }
                .associate { (projection.id to it.id) to now }
            data = data.copy(queue = data.queue + tasks)
        }
    }

    override fun processNext(projection: Projection): Boolean {
        var claimed: StreamId? = null
        try {
            return transaction {
                val registered = projection(projection.id)
                if (registered.paused || registered.state in INACTIVE) return@transaction false
                val now = clock.instant()
                val key = data.queue.entries.firstOrNull { (key, due) -> key.first == projection.id && due <= now }?.key
                    ?: return@transaction false
                claimed = key.second
                data = data.copy(queue = data.queue - key)
                process(projection, registered, key.second)
                true
            }
        } catch (e: UnknownEventException) {
            defer(projection, claimed ?: throw e, e)
            return true
        } catch (e: Throwable) {
            recordFailure(projection, claimed ?: throw e, e)
            return true
        }
    }

    private fun process(projection: Projection, registered: ProjectionData, id: StreamId) {
        val started = System.nanoTime()
        val stream = stream(id)!!
        val key = projection.id to id
        val progress = data.progress[key]
        val replaced = progress != null && progress.generation != stream.generation
        if (replaced) projection.reset(id)
        val done = if (progress == null || replaced) 0 else progress.version
        val batch = stream.events
            .filter { it.version > done && registered.handles(it.position) }
            .take(projection.options.batchSize)
        val events = batch.mapNotNull { it.toRecorded(id) }
        if (events.isNotEmpty()) projection.handle(id, events)
        val updated = Progress(batch.lastOrNull()?.version ?: done, stream.generation)
        data = data.copy(progress = data.progress + (key to updated))
        if (batch.size == projection.options.batchSize) data = data.copy(queue = data.queue + (key to clock.instant()))
        instrumentation.projected(projection.id, batch.size, Duration.ofNanos(System.nanoTime() - started))
    }

    private fun defer(projection: Projection, stream: StreamId, cause: UnknownEventException) = transaction {
        val due = clock.instant() + projection.options.deferral
        data = data.copy(queue = data.queue + ((projection.id to stream) to due))
        log.warn("Projection {} leaves {} to a newer instance: {}", projection.id, stream, cause.message)
    }

    private fun recordFailure(projection: Projection, stream: StreamId, cause: Throwable) = transaction {
        val key = projection.id to stream
        val before = data.progress[key] ?: Progress(0, stream(stream)!!.generation)
        val attempts = before.failures + 1
        val failed = before.copy(failures = attempts, failedAt = clock.instant(), error = cause.toString())
        data = data.copy(progress = data.progress + (key to failed))
        instrumentation.projectionFailed(projection.id, stream, cause)
        if (attempts >= projection.options.maxAttempts) {
            data = data.copy(queue = data.queue - key)
            log.error("Projection {} failed {} times on {}; parked", projection.id, attempts, stream, cause)
        } else {
            val retryAt = clock.instant() + projection.options.backoff(attempts)
            data = data.copy(queue = data.queue + (key to retryAt))
            log.warn("Projection {} failed on {}; retrying at {}", projection.id, stream, retryAt, cause)
        }
    }

    /** Existing streams are queued by [register] already. */
    override fun backfillNext(projection: Projection) = false

    override fun promoteIfReady(id: ProjectionId): Boolean = transaction {
        val candidate = projection(id)
        val live = live(id.name)
        if (candidate.state != ProjectionState.BUILDING || live != null && live.id.version > id.version) {
            return@transaction false
        }
        status(id)!!.caughtUp.also { if (it) makeLive(candidate) }
    }

    override fun promote(id: ProjectionId) = transaction {
        val candidate = projection(id)
        check(candidate.rollout == Rollout.REBUILD) { "Projection $id takes over with handover()" }
        check(candidate.state != ProjectionState.RETIRED) { "Projection $id is retired" }
        check(candidate.state != ProjectionState.BUILDING || status(id)!!.caughtUp) { "Projection $id has not caught up" }
        makeLive(candidate)
    }

    override fun handover(to: ProjectionId): Long = transaction {
        val next = projection(to)
        check(next.state == ProjectionState.STANDBY) { "Projection $to is not waiting for a handover" }
        val marker = nextPosition()
        live(to.name)?.let { put(it.copy(state = ProjectionState.SUPERSEDED, endPosition = marker)) }
        put(next.copy(state = ProjectionState.LIVE, startPosition = marker))
        marker
    }

    override fun retire(id: ProjectionId) = transaction {
        val projection = projection(id)
        check(projection.state != ProjectionState.LIVE) { "Projection $id is live; promote another version first" }
        put(projection.copy(state = ProjectionState.RETIRED))
        data = data.copy(
            queue = data.queue.filterKeys { it.first != id },
            progress = data.progress.filterKeys { it.first != id },
        )
    }

    override fun pause(id: ProjectionId) = transaction { put(projection(id).copy(paused = true)) }

    override fun resume(id: ProjectionId) = transaction { put(projection(id).copy(paused = false)) }

    override fun retryFailed(id: ProjectionId): Int = transaction {
        val failed = data.progress.filter { (key, progress) -> key.first == id && progress.failed }.keys
        val now = clock.instant()
        data = data.copy(queue = data.queue + failed.associateWith { now })
        failed.size
    }

    override fun failures(id: ProjectionId, after: UUID?, limit: Int): List<ProjectionFailure> = transaction {
        data.progress.filter { (key, progress) -> key.first == id && progress.failed }
            .map { (key, progress) ->
                ProjectionFailure(
                    key.second, progress.version, progress.failures, progress.failedAt!!, progress.error!!,
                    parked = key !in data.queue,
                )
            }
            .filter { after == null || it.stream.id.toString() > after.toString() }
            .sortedBy { it.stream.id.toString() }
            .take(limit)
    }

    override fun retry(id: ProjectionId, stream: StreamId) = transaction {
        requireFailed(id, stream)
        enqueue(id, stream)
    }

    override fun skip(id: ProjectionId, stream: StreamId, toVersion: Long) = transaction {
        val failed = requireFailed(id, stream)
        require(toVersion > failed.version && toVersion <= stream(stream)!!.revision.version) {
            "$stream has no unhandled event $toVersion"
        }
        val skipped = Progress(toVersion, stream(stream)!!.generation)
        data = data.copy(progress = data.progress + ((id to stream) to skipped))
        enqueue(id, stream)
    }

    override fun replay(id: ProjectionId, stream: StreamId) = transaction {
        requireReplayable(id)
        requireNotNull(stream(stream)) { "Stream $stream does not exist" }
        restart(id, stream)
    }

    override fun replayAll(id: ProjectionId) = transaction {
        val projection = requireReplayable(id)
        data.streams.values.filter { projection.accepts(it.id) }.forEach { restart(id, it.id) }
    }

    private fun restart(id: ProjectionId, stream: StreamId) {
        val key = id to stream
        // A generation that no stream has makes the next run reset the stream first.
        if (key in data.progress) data = data.copy(progress = data.progress + (key to Progress(0, generation = -1)))
        enqueue(id, stream)
    }

    private fun enqueue(id: ProjectionId, stream: StreamId) {
        data = data.copy(queue = data.queue + ((id to stream) to clock.instant()))
    }

    private fun requireFailed(id: ProjectionId, stream: StreamId) =
        requireNotNull(data.progress[id to stream]?.takeIf { it.failed }) { "Projection $id has not failed on $stream" }

    private fun requireReplayable(id: ProjectionId) = projection(id).also {
        check(it.rollout == Rollout.REBUILD) { "Projection $id has side effects, which a replay would repeat" }
        check(it.state != ProjectionState.RETIRED) { "Projection $id is retired" }
    }

    override fun statuses(): List<ProjectionStatus> = transaction {
        data.projections.values.map { p ->
            ProjectionStatus(
                id = p.id,
                rollout = p.rollout,
                state = p.state,
                paused = p.paused,
                backfilled = true,
                pendingTasks = data.queue.keys.count { it.first == p.id }.toLong(),
                failedStreams = data.progress.count { (key, value) -> key.first == p.id && value.failed }.toLong(),
                oldestPendingAt = data.queue.filterKeys { it.first == p.id }.values.minOrNull(),
                startPosition = p.startPosition,
                endPosition = p.endPosition,
            )
        }
    }

    override fun liveVersion(name: String): Int? = transaction { live(name)?.id?.version }

    private fun requireWritable() {
        if (data.storeState != StoreState.ACTIVE) throw StoreSealedException()
    }

    private fun stream(id: StreamId): StreamData? = data.streams[id.id]?.also {
        require(it.id == id) { "Stream ${id.id} belongs to aggregate type '${it.id.aggregateType}', not '${id.aggregateType}'" }
    }

    private fun projection(id: ProjectionId) =
        checkNotNull(data.projections[id]) { "Projection $id is not registered" }

    private fun live(name: String) =
        data.projections.values.find { it.id.name == name && it.state == ProjectionState.LIVE }

    private fun makeLive(candidate: ProjectionData) {
        live(candidate.id.name)?.let { put(it.copy(state = ProjectionState.SUPERSEDED)) }
        put(candidate.copy(state = ProjectionState.LIVE))
    }

    private fun put(stream: StreamData) {
        data = data.copy(streams = data.streams + (stream.id.id to stream))
    }

    private fun put(projection: ProjectionData) {
        data = data.copy(projections = data.projections + (projection.id to projection))
    }

    private fun schedule(stream: StreamId) {
        val now = clock.instant()
        val tasks = data.projections.values
            .filter { it.state != ProjectionState.RETIRED && it.accepts(stream) }
            .associate { (it.id to stream) to now }
        data = data.copy(queue = data.queue + tasks)
        committedStreams += stream
    }

    private fun nextPosition(): Long {
        data = data.copy(lastPosition = data.lastPosition + 1)
        return data.lastPosition
    }

    private fun store(events: List<NewEvent<Any>>, afterVersion: Long) = events.mapIndexed { index, new ->
        StoredEvent(
            version = afterVersion + index + 1,
            position = nextPosition(),
            recordedAt = new.recordedAt ?: clock.instant(),
            metadata = new.metadata,
            event = eventTypes.serialize(new.event),
            id = new.id,
        )
    }

    private fun StoredEvent.toRecorded(stream: StreamId) = eventTypes.deserialize(event)?.let {
        RecordedEvent(stream, version, position, recordedAt, metadata, it, id)
    }

    private data class Data(
        val streams: Map<UUID, StreamData> = emptyMap(),
        val projections: Map<ProjectionId, ProjectionData> = emptyMap(),
        val progress: Map<Pair<ProjectionId, StreamId>, Progress> = emptyMap(),
        val queue: Map<Pair<ProjectionId, StreamId>, Instant> = emptyMap(),
        val lastPosition: Long = 0,
        val storeState: StoreState = StoreState.ACTIVE,
    )

    private data class StreamData(
        val id: StreamId,
        val events: List<StoredEvent> = emptyList(),
        val generation: Int = 0,
        val snapshot: Snapshot? = null,
    ) {
        val revision get() = Revision(events.size.toLong(), generation)
    }

    private data class StoredEvent(
        val version: Long,
        val position: Long,
        val recordedAt: Instant,
        val metadata: Map<String, String>,
        val event: SerializedEvent,
        val id: UUID,
    )

    private data class ProjectionData(
        val id: ProjectionId,
        val aggregateTypes: Set<String>,
        val rollout: Rollout,
        val state: ProjectionState,
        val paused: Boolean = false,
        val startPosition: Long? = null,
        val endPosition: Long? = null,
    ) {
        fun accepts(stream: StreamId) =
            aggregateTypes == Projection.ALL_AGGREGATES || stream.aggregateType in aggregateTypes

        fun handles(position: Long) =
            (startPosition == null || position >= startPosition) && (endPosition == null || position < endPosition)
    }

    private data class Progress(
        val version: Long,
        val generation: Int,
        val failures: Int = 0,
        val failedAt: Instant? = null,
        val error: String? = null,
    ) {
        val failed get() = failures > 0
    }

    private companion object {
        val INACTIVE = setOf(ProjectionState.STANDBY, ProjectionState.RETIRED)
    }
}
