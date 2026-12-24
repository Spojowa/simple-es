package io.simplees.core

import io.simplees.core.projection.ProjectionId
import java.time.Duration

/** Told about what the stores do, for metrics. Called on the working thread, so implementations must be quick. */
interface Instrumentation {
    /** [events] were added to [stream]. A surrounding transaction may still be rolled back afterwards. */
    fun appended(stream: StreamId, events: Int, duration: Duration) {}

    /** A write to [stream] was refused with a [ConcurrencyException]. */
    fun conflicted(stream: StreamId) {}

    /** Projection [id] has handled [events] of one stream. */
    fun projected(id: ProjectionId, events: Int, duration: Duration) {}

    /** Projection [id] could not handle events of [stream]. */
    fun projectionFailed(id: ProjectionId, stream: StreamId, cause: Throwable) {}

    companion object {
        val NONE = object : Instrumentation {}
    }
}
