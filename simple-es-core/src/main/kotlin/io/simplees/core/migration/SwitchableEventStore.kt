package io.simplees.core.migration

import io.simplees.core.ConcurrencyException
import io.simplees.core.NewEvent
import io.simplees.core.RecordedEvent
import io.simplees.core.Revision
import io.simplees.core.StreamId
import io.simplees.core.StreamSlice
import io.simplees.core.store.CommitListener
import io.simplees.core.store.EventStore
import io.simplees.core.store.SealableEventStore
import io.simplees.core.store.Snapshot
import io.simplees.core.store.StoreState
import java.util.UUID

/**
 * Uses [old] until its migration has completed and [new] from then on, in every application instance.
 *
 * Commands decided on the old store are never written to the new one: they fail with [ConcurrencyException] and
 * succeed when repeated. During the cut-over itself writes fail with
 * [io.simplees.core.store.StoreSealedException], which callers may retry shortly after.
 */
class SwitchableEventStore(private val old: SealableEventStore, private val new: EventStore) : EventStore {
    @Volatile
    private var migrated = false

    private fun current(): EventStore {
        if (!migrated && old.state() == StoreState.MIGRATED) migrated = true
        return if (migrated) new else old
    }

    private fun epochOf(store: EventStore) = if (store === new) 1 else 0

    override fun append(
        stream: StreamId,
        expected: Revision?,
        events: List<NewEvent<Any>>,
    ): List<RecordedEvent<Any>> {
        val store = current()
        // A stream without events looks the same in both stores, so NONE is valid in either.
        if (expected != null && expected != Revision.NONE && expected.epoch != epochOf(store)) {
            throw ConcurrencyException(stream, expected)
        }
        return store.append(stream, expected?.copy(epoch = 0), events)
    }

    override fun read(stream: StreamId, afterVersion: Long, toVersion: Long): StreamSlice {
        val store = current()
        val slice = store.read(stream, afterVersion, toVersion)
        return slice.copy(revision = slice.revision.copy(epoch = epochOf(store)))
    }

    override fun streams(aggregateType: String, after: UUID?, limit: Int) = current().streams(aggregateType, after, limit)

    override fun replaceStream(
        stream: StreamId,
        transform: (List<RecordedEvent<Any>>) -> List<NewEvent<Any>>,
    ): Revision {
        val store = current()
        return store.replaceStream(stream, transform).copy(epoch = epochOf(store))
    }

    override fun loadSnapshot(stream: StreamId): Snapshot? {
        val store = current()
        return store.loadSnapshot(stream)?.let { it.copy(revision = it.revision.copy(epoch = epochOf(store))) }
    }

    override fun saveSnapshot(stream: StreamId, snapshot: Snapshot) {
        val store = current()
        if (snapshot.revision.epoch == epochOf(store)) {
            store.saveSnapshot(stream, snapshot.copy(revision = snapshot.revision.copy(epoch = 0)))
        }
    }

    override fun storedEventTypes() = current().storedEventTypes()

    override fun hasCommand(stream: StreamId, commandId: String) = current().hasCommand(stream, commandId)

    override fun copiesOf(stream: StreamId) = current().copiesOf(stream)

    override fun purgeArchive(stream: StreamId) = current().purgeArchive(stream)

    override fun <T> transaction(block: () -> T): T = current().transaction(block)

    override fun addCommitListener(listener: CommitListener) {
        old.addCommitListener(listener)
        new.addCommitListener(listener)
    }
}
