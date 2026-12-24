package io.simplees.core.store

import io.simplees.core.NewEvent
import io.simplees.core.RecordedEvent
import io.simplees.core.Revision
import io.simplees.core.StoredEventType
import io.simplees.core.StreamId
import io.simplees.core.StreamSlice
import java.util.UUID

/** Called after a transaction that added events to [StreamId] has committed. */
fun interface CommitListener {
    fun onCommit(stream: StreamId)
}

/** Serialized aggregate state at [revision]. A snapshot is only a cache and can always be deleted. */
data class Snapshot(val revision: Revision, val schemaVersion: Int, val payload: String)

/** Events to append to [stream] if it is at [expected], or in any case if that is null. */
data class StreamAppend(val stream: StreamId, val expected: Revision?, val events: List<NewEvent<Any>>) {
    init {
        require(events.isNotEmpty()) { "Nothing to append to $stream" }
    }
}

interface EventStore {
    /**
     * Appends [events] atomically and schedules every projection interested in the stream.
     *
     * @param expected revision the caller based its decision on, or null to append regardless
     * @throws io.simplees.core.ConcurrencyException if the stream is not at [expected]
     * @throws StoreSealedException if the store no longer accepts writes
     */
    fun append(stream: StreamId, expected: Revision?, events: List<NewEvent<Any>>): List<RecordedEvent<Any>>

    /** Reads events with versions in `(afterVersion, toVersion]`. An unknown stream is empty at [Revision.NONE]. */
    fun read(stream: StreamId, afterVersion: Long = 0, toVersion: Long = Long.MAX_VALUE): StreamSlice

    /** Appends to several different streams, all or nothing. Faster than one [append] after the other. */
    fun appendAll(appends: List<StreamAppend>) = transaction {
        appends.forEach { append(it.stream, it.expected, it.events) }
    }

    /** The current revision and the last event of each of [streams]. Unknown streams are left out. */
    fun latest(streams: List<StreamId>): Map<StreamId, StreamSlice> = streams.associateWith {
        val revision = read(it, toVersion = 0).revision
        read(it, afterVersion = revision.version - 1)
    }.filterValues { it.revision != Revision.NONE }

    /**
     * Lists streams of [aggregateType] in a stable order, for example to migrate all of them. Pass the last id of one
     * page as [after] to get the next.
     */
    fun streams(aggregateType: String, after: UUID? = null, limit: Int = 1000): List<StreamId>

    /**
     * Replaces the whole history of a stream with the result of [transform]. The original events are archived.
     *
     * Rebuildable projections are reset for this stream and replayed. Projections with
     * [io.simplees.core.projection.Rollout.HANDOVER] never see the rewritten events, so they must have no
     * pending work for the stream; otherwise this throws [IllegalStateException].
     */
    fun replaceStream(stream: StreamId, transform: (List<RecordedEvent<Any>>) -> List<NewEvent<Any>>): Revision

    fun loadSnapshot(stream: StreamId): Snapshot?

    /** Saves [snapshot] unless a newer one exists. */
    fun saveSnapshot(stream: StreamId, snapshot: Snapshot)

    /** Every kind of event in the store, for example to check that a new version of the application can read them. */
    fun storedEventTypes(): List<StoredEventType>

    /** Whether [stream] has an event caused by the command [commandId]. */
    fun hasCommand(stream: StreamId, commandId: String): Boolean

    /** Streams of process managers that hold copies of events from [stream]. */
    fun copiesOf(stream: StreamId): List<StreamId>

    /** Deletes the original events that [replaceStream] has archived, and returns their number. This is final. */
    fun purgeArchive(stream: StreamId): Int

    /** Runs [block] in a transaction, joining the current one if there is one. */
    fun <T> transaction(block: () -> T): T

    fun addCommitListener(listener: CommitListener)
}

/** Life cycle of a store that is being replaced by another one. */
enum class StoreState {
    /** Normal operation. */
    ACTIVE,

    /** Readable, but rejects writes while the last events are copied to the successor. */
    SEALED,

    /** The successor has everything and must be used instead. This state is final. */
    MIGRATED,
}

class StoreSealedException : RuntimeException("The event store is sealed and does not accept writes")

/** An event store that can be shut down for writes, which is needed to migrate away from it. */
interface SealableEventStore : EventStore {
    fun state(): StoreState

    /** Waits for running appends, then rejects new ones. */
    fun seal()

    /** Accepts writes again after [seal]. Fails if the migration has completed. */
    fun unseal()

    fun markMigrated()
}
