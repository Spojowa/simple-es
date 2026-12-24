package io.simplees.core

import io.simplees.core.store.EventStore

/**
 * Removes personal data from the history of an aggregate for good.
 *
 * It rewrites the events of the aggregate and the copies that process managers keep, deletes the originals, and lets
 * read models replay the aggregate. Metadata is left alone. Backups, logs and data that projections have sent to
 * other systems are out of reach.
 *
 * ```
 * val eraser = PersonalDataEraser(store) { event ->
 *     if (event is AccountOpened) event.copy(owner = "erased") else event
 * }
 * eraser.erase(accounts.streamId(id))
 * ```
 *
 * @param mask returns the event without personal data, or the same one if it has none
 */
class PersonalDataEraser(private val store: EventStore, private val mask: (Any) -> Any) {
    /**
     * Erases [stream]. Like [EventStore.replaceStream], this fails while a projection with side effects has not
     * handled all events of the stream; nothing is changed then.
     */
    fun erase(stream: StreamId): Unit = store.transaction {
        rewrite(stream) { true }
        store.copiesOf(stream).forEach { copy ->
            rewrite(copy) { it.metadata[EventMetadata.SOURCE_STREAM] == stream.toString() }
        }
    }

    private fun rewrite(stream: StreamId, applies: (RecordedEvent<Any>) -> Boolean) {
        store.replaceStream(stream) { events ->
            events.map { if (applies(it)) it.toNewEvent(mask(it.event)) else it.toNewEvent() }
        }
        store.purgeArchive(stream)
    }
}
