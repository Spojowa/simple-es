package io.simplees.core.projection

import io.simplees.core.StreamId
import java.time.Instant
import java.util.UUID

enum class ProjectionState {
    /** Replaying history next to the live version. */
    BUILDING,

    /** Waiting for a handover from the live version. */
    STANDBY,

    /** The version readers should use. */
    LIVE,

    /** Replaced, but still updated, so that instances running older code and rollbacks keep working. */
    SUPERSEDED,

    /** Stopped for good. */
    RETIRED,
}

/**
 * @property pendingTasks queued work, including retries
 * @property failedStreams streams whose last attempt failed, whether they are waiting for a retry or parked
 * @property oldestPendingAt when the oldest queued work was queued, null if there is none
 * @property startPosition first event position handled, null for all
 * @property endPosition first event position no longer handled, null for no end
 */
data class ProjectionStatus(
    val id: ProjectionId,
    val rollout: Rollout,
    val state: ProjectionState,
    val paused: Boolean,
    val backfilled: Boolean,
    val pendingTasks: Long,
    val failedStreams: Long,
    val oldestPendingAt: Instant?,
    val startPosition: Long?,
    val endPosition: Long?,
)

/**
 * A stream whose last attempt failed.
 *
 * @property handledVersion last event version handled; one of those after it is the cause
 * @property failures failed attempts since then
 * @property parked whether it is no longer retried on its own
 */
data class ProjectionFailure(
    val stream: StreamId,
    val handledVersion: Long,
    val failures: Int,
    val failedAt: Instant,
    val error: String,
    val parked: Boolean,
)

val ProjectionStatus.caughtUp: Boolean
    get() = backfilled && pendingTasks == 0L && failedStreams == 0L

/** Persists projection progress and work, and administers versions. */
interface ProjectionStore {
    /** Makes the projection known, so that every append from now on schedules it. Safe to call repeatedly. */
    fun register(projection: Projection)

    /**
     * Processes one queued stream. Returns false when there was nothing to do. Failures are recorded for retry.
     *
     * An [io.simplees.core.UnknownEventException] is not a failure: the stream stays queued for an instance that
     * knows the event.
     */
    fun processNext(projection: Projection): Boolean

    /** Queues the next batch of existing streams. Returns false when there was nothing to queue. */
    fun backfillNext(projection: Projection): Boolean

    /** Promotes a building version that has caught up. Returns true if it became live. */
    fun promoteIfReady(id: ProjectionId): Boolean

    /** Every version ever registered. */
    fun statuses(): List<ProjectionStatus>

    fun status(id: ProjectionId): ProjectionStatus? = statuses().find { it.id == id }

    /** The version of projection [name] that readers should use. */
    fun liveVersion(name: String): Int?

    /** Makes a caught-up or superseded [Rollout.REBUILD] version live, which also allows rolling back. */
    fun promote(id: ProjectionId)

    /**
     * Moves a [Rollout.HANDOVER] projection to the waiting version [to].
     *
     * Returns the marker position: earlier events belong to the previous version, later ones to [to]. The two
     * versions work independently, so for one stream the new version may start before the old one has finished.
     */
    fun handover(to: ProjectionId): Long

    /** Stops a version that is not live and removes its progress. The read model's own tables are left alone. */
    fun retire(id: ProjectionId)

    fun pause(id: ProjectionId)

    fun resume(id: ProjectionId)

    /** Schedules every failed stream immediately and returns their number. */
    fun retryFailed(id: ProjectionId): Int

    /** Failed streams ordered by id. Pass the last id of one page as [after] to get the next. */
    fun failures(id: ProjectionId, after: UUID? = null, limit: Int = 100): List<ProjectionFailure>

    /** Schedules one failed [stream] immediately. */
    fun retry(id: ProjectionId, stream: StreamId)

    /**
     * Gives up on the events of a failed [stream] up to [toVersion], which the projection will never see, and
     * continues after them.
     */
    fun skip(id: ProjectionId, stream: StreamId, toVersion: Long)

    /**
     * Resets [stream] and handles all of its events again, for example after a handler was corrected. Only for
     * [Rollout.REBUILD], because side effects would be repeated.
     */
    fun replay(id: ProjectionId, stream: StreamId)

    /**
     * Like [replay] for every stream. Readers see each aggregate change when it is its turn; to keep serving the
     * old results until everything is done, add a new version of the projection instead.
     */
    fun replayAll(id: ProjectionId)
}
