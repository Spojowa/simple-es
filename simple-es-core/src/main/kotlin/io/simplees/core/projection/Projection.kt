package io.simplees.core.projection

import io.simplees.core.Aggregate
import io.simplees.core.RecordedEvent
import io.simplees.core.StreamId
import java.time.Duration
import java.util.UUID

data class ProjectionId(val name: String, val version: Int = 1) {
    init {
        require(name.isNotBlank()) { "Projection name must not be blank" }
        require(version >= 1) { "Projection version must be at least 1" }
    }

    override fun toString() = "$name@v$version"

    companion object {
        /** Reads what [toString] returns. */
        fun parse(text: String): ProjectionId {
            val version = text.substringAfterLast("@v", "").toIntOrNull()
            requireNotNull(version) { "'$text' is not of the form name@v1" }
            return ProjectionId(text.substringBeforeLast("@v"), version)
        }
    }
}

/** The next [events] of one [stream]. */
data class StreamEvents(val stream: StreamId, val events: List<RecordedEvent<Any>>)

/** How a new version of a projection takes over from the previous one. */
enum class Rollout {
    /**
     * For read models. The new version replays all events into its own tables while the old one keeps serving,
     * and becomes live once it has caught up.
     */
    REBUILD,

    /**
     * For side effects that must not be repeated, such as e-mails and process managers. The first version starts
     * with new events only. A later version waits until [ProjectionStore.handover] picks a marker position: the
     * old version handles every event before it and the new version every event from it on.
     */
    HANDOVER,
}

/**
 * @property batchSize most events passed to one [Projection.handle] call
 * @property concurrency streams processed at the same time by one application instance
 * @property maxAttempts failures after which a stream is parked until a new event arrives or
 *   [ProjectionStore.retryFailed] is called
 * @property maxStreamsPerTransaction most streams handled in one transaction. More than one makes rebuilding a lot
 *   faster if the projection writes them together in [Projection.handleAll]. The store starts with a few and takes more
 *   while transactions stay short. When one fails, its streams are separated until only the broken ones are left out.
 *   Only for [Rollout.REBUILD], and only for effects that are rolled back with the transaction or can be repeated.
 * @property startPaused register the projection without processing anything until [ProjectionStore.resume] is called
 * @property autoPromote make a [Rollout.REBUILD] version live as soon as it has caught up
 */
data class ProjectionOptions(
    val rollout: Rollout = Rollout.REBUILD,
    val batchSize: Int = 100,
    val backfillBatchSize: Int = 500,
    val concurrency: Int = 2,
    val maxAttempts: Int = 10,
    val initialBackoff: Duration = Duration.ofSeconds(1),
    val maxBackoff: Duration = Duration.ofMinutes(5),
    val autoPromote: Boolean = true,
    val startPaused: Boolean = false,
    val maxStreamsPerTransaction: Int = 1,
) {
    init {
        require(batchSize > 0 && backfillBatchSize > 0) { "Batch sizes must be positive" }
        require(concurrency > 0) { "Concurrency must be positive" }
        require(maxAttempts > 0) { "maxAttempts must be positive" }
        require(maxStreamsPerTransaction in 1..1000) { "maxStreamsPerTransaction must be between 1 and 1000" }
        require(maxStreamsPerTransaction == 1 || rollout == Rollout.REBUILD) {
            "Side effects of several streams must not depend on each other"
        }
    }

    /** Delay before another attempt at an event this application does not know. */
    val deferral: Duration get() = maxOf(initialBackoff, Duration.ofSeconds(1))

    /** Delay before the retry that follows failure number [attempt], doubling each time. */
    fun backoff(attempt: Int): Duration {
        val factor = 1L shl (attempt - 1).coerceIn(0, 20)
        return minOf(initialBackoff.multipliedBy(factor), maxBackoff)
    }
}

/**
 * Handles events asynchronously, tracking progress for every stream separately.
 *
 * Events of one stream arrive in order and never concurrently; different streams are independent, so one failing
 * aggregate does not block the others. [handle] runs in the transaction that records progress: changes made
 * through the same database happen exactly once, any other effect at least once.
 */
interface Projection {
    val id: ProjectionId

    /** Aggregates whose events are handled, or [ALL_AGGREGATES]. Changing it requires a new version. */
    val aggregateTypes: Set<String>

    val options: ProjectionOptions get() = ProjectionOptions()

    fun handle(stream: StreamId, events: List<RecordedEvent<Any>>)

    /**
     * Handles several streams in one transaction. Override this to write them with fewer statements. See
     * [ProjectionOptions.maxStreamsPerTransaction].
     */
    fun handleAll(streams: List<StreamEvents>) = streams.forEach { handle(it.stream, it.events) }

    /**
     * Removes everything stored for [stream]. Called before the stream is replayed because its history was
     * replaced. Only needed for [Rollout.REBUILD].
     */
    fun reset(stream: StreamId)

    companion object {
        val ALL_AGGREGATES = setOf("*")
    }
}

/** Whether the projection handles events of [aggregateType]. */
fun Projection.accepts(aggregateType: String) =
    aggregateTypes == Projection.ALL_AGGREGATES || aggregateType in aggregateTypes

/** A [Projection] of a single aggregate type with typed events. */
abstract class AggregateProjection<E : Any>(
    aggregate: Aggregate<*, *, E>,
    name: String,
    version: Int = 1,
    override val options: ProjectionOptions = ProjectionOptions(),
) : Projection {
    final override val id = ProjectionId(name, version)
    final override val aggregateTypes = setOf(aggregate.name)

    abstract fun project(id: UUID, events: List<RecordedEvent<E>>)

    abstract fun reset(id: UUID)

    @Suppress("UNCHECKED_CAST") // Streams of this aggregate type only hold its events.
    final override fun handle(stream: StreamId, events: List<RecordedEvent<Any>>) =
        project(stream.id, events as List<RecordedEvent<E>>)

    final override fun reset(stream: StreamId) = reset(stream.id)
}
