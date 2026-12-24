package io.simplees.spring

import io.simplees.core.StreamId
import io.simplees.core.projection.ProjectionFailure
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionState
import io.simplees.core.projection.ProjectionStatus
import io.simplees.core.projection.ProjectionStore
import org.springframework.boot.actuate.endpoint.annotation.Endpoint
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation
import org.springframework.boot.actuate.endpoint.annotation.Selector
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation
import org.springframework.boot.health.contributor.AbstractHealthIndicator
import org.springframework.boot.health.contributor.Health

/**
 * Shows projections that need attention. They do not make the application unhealthy: restarting it, which is what
 * platforms do then, would not help.
 */
internal class ProjectionHealthIndicator(private val store: ProjectionStore) :
    AbstractHealthIndicator("Projections could not be read") {
    override fun doHealthCheck(builder: Health.Builder) {
        val failed = store.statuses().filter { it.state != ProjectionState.RETIRED && it.failedStreams > 0 }
        builder.up().withDetail("failedStreams", failed.associate { it.id.toString() to it.failedStreams })
    }
}

enum class ProjectionAction { PAUSE, RESUME, PROMOTE, HANDOVER, RETIRE, RETRY, SKIP, REPLAY }

/** Shows and administers projections. Projections are named like `balances@v1`, streams like `account/<id>`. */
@Endpoint(id = "simplees")
class ProjectionsEndpoint(private val store: ProjectionStore) {
    @ReadOperation
    fun projections(): List<ProjectionView> = store.statuses().map(::ProjectionView)

    @ReadOperation
    fun failures(@Selector projection: String): List<FailureView> =
        store.failures(ProjectionId.parse(projection)).map(::FailureView)

    /** Without a [stream], `RETRY` and `REPLAY` apply to all of them. */
    @WriteOperation
    fun act(@Selector projection: String, action: ProjectionAction, stream: String?, toVersion: Long?) {
        val id = ProjectionId.parse(projection)
        val target = stream?.let(StreamId::parse)
        when (action) {
            ProjectionAction.PAUSE -> store.pause(id)
            ProjectionAction.RESUME -> store.resume(id)
            ProjectionAction.PROMOTE -> store.promote(id)
            ProjectionAction.HANDOVER -> store.handover(id)
            ProjectionAction.RETIRE -> store.retire(id)
            ProjectionAction.RETRY -> if (target == null) store.retryFailed(id) else store.retry(id, target)
            ProjectionAction.REPLAY -> if (target == null) store.replayAll(id) else store.replay(id, target)
            ProjectionAction.SKIP -> store.skip(
                id, requireNotNull(target) { "stream is required" }, requireNotNull(toVersion) { "toVersion is required" },
            )
        }
    }

    class ProjectionView(status: ProjectionStatus) {
        val id = status.id.toString()
        val rollout = status.rollout
        val state = status.state
        val paused = status.paused
        val backfilled = status.backfilled
        val pendingTasks = status.pendingTasks
        val failedStreams = status.failedStreams
        val oldestPendingAt = status.oldestPendingAt
    }

    class FailureView(failure: ProjectionFailure) {
        val stream = failure.stream.toString()
        val handledVersion = failure.handledVersion
        val failures = failure.failures
        val failedAt = failure.failedAt
        val error = failure.error
        val parked = failure.parked
    }
}
