package io.simplees.core

import java.security.SecureRandom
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

/** Metadata keys with a meaning to this library. Everything else belongs to the application. */
object EventMetadata {
    /** Shared by everything that goes back to the same request. Process managers pass it on. */
    const val CORRELATION_ID = "correlation-id"

    /** Id of the event that led to this one. */
    const val CAUSATION_ID = "causation-id"

    /** Id of the command that led to this event, so that a repeated command is recognised. */
    const val COMMAND_ID = "command-id"

    /** Set on events that a process manager keeps in its own stream: the stream they were copied from. */
    const val SOURCE_STREAM = "source-stream"
}

private val random = SecureRandom()

/** A new UUID (version 7). It starts with the time, which keeps database indexes compact. */
fun newEventId(): UUID {
    val time = System.currentTimeMillis() shl 16
    val high = time or 0x7000L or (random.nextLong() and 0xFFFL)
    val low = (random.nextLong() and 0x3FFFFFFFFFFFFFFFL) or Long.MIN_VALUE
    return UUID(high, low)
}

/** An event to append. [recordedAt] and [id] are only set when copying existing events. */
data class NewEvent<out E : Any>(
    val event: E,
    val metadata: Map<String, String> = emptyMap(),
    val recordedAt: Instant? = null,
    val id: UUID = newEventId(),
)

/**
 * A stored event.
 *
 * @property id identifies the event outside of this store, and is kept when it is copied to another one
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
    val id: UUID,
) {
    /** Copies this event, keeping its id, metadata and time, optionally with another [event] body. */
    fun toNewEvent(event: Any = this.event): NewEvent<Any> = NewEvent(event, metadata, recordedAt, id)
}

/** Events of one stream together with the stream's current [revision]. */
data class StreamSlice(val revision: Revision, val events: List<RecordedEvent<Any>>)

/** Another writer changed the stream first, so nothing was stored. The caller decides whether to try again. */
class ConcurrencyException(val stream: StreamId, expected: Revision?) :
    RuntimeException("Stream $stream is no longer at expected revision $expected")
