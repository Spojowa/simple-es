package io.simplees.core

import java.time.Instant
import java.util.UUID

data class StreamId(val aggregateType: String, val id: UUID) {
    override fun toString() = "$aggregateType/$id"

    companion object {
        /** Reads what [toString] returns. */
        fun parse(text: String): StreamId {
            require('/' in text) { "'$text' is not of the form type/id" }
            return StreamId(text.substringBeforeLast('/'), UUID.fromString(text.substringAfterLast('/')))
        }
    }
}

/**
 * The exact state of a stream, used for optimistic concurrency.
 *
 * @property version number of the last event, 0 for a stream without events
 * @property generation incremented each time the stream's history is replaced
 * @property epoch identifies the store when [io.simplees.core.migration.SwitchableEventStore] moves between two
 */
data class Revision(val version: Long, val generation: Int = 0, val epoch: Int = 0) {
    companion object {
        val NONE = Revision(0)
    }
}

/** An event to append. [recordedAt] is only set when copying existing events. */
data class NewEvent<out E : Any>(
    val event: E,
    val metadata: Map<String, String> = emptyMap(),
    val recordedAt: Instant? = null,
)

/**
 * A stored event.
 *
 * @property position store-wide number. It increases within a stream, but across streams it does not
 *   reflect commit order, so it must not be used as a global cursor.
 */
data class RecordedEvent<out E : Any>(
    val stream: StreamId,
    val version: Long,
    val position: Long,
    val recordedAt: Instant,
    val metadata: Map<String, String>,
    val event: E,
) {
    /** Copies this event, keeping its metadata and time, optionally with another [event] body. */
    fun toNewEvent(event: Any = this.event): NewEvent<Any> = NewEvent(event, metadata, recordedAt)
}

/** Events of one stream together with the stream's current [revision]. */
data class StreamSlice(val revision: Revision, val events: List<RecordedEvent<Any>>)

/** Another writer changed the stream first, so nothing was stored. The caller decides whether to try again. */
class ConcurrencyException(val stream: StreamId, expected: Revision?) :
    RuntimeException("Stream $stream is no longer at expected revision $expected")
