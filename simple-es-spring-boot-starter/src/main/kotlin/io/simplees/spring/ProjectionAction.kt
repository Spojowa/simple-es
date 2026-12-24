package io.simplees.spring

import io.simplees.core.StreamId
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionStore

enum class ProjectionAction {
    PAUSE, RESUME, PROMOTE, HANDOVER, RETIRE, RETRY, SKIP, REPLAY;

    /** Without a [stream], [RETRY] and [REPLAY] apply to all of them. [SKIP] needs [stream] and [toVersion]. */
    fun execute(store: ProjectionStore, id: ProjectionId, stream: StreamId? = null, toVersion: Long? = null) {
        when (this) {
            PAUSE -> store.pause(id)
            RESUME -> store.resume(id)
            PROMOTE -> store.promote(id)
            HANDOVER -> store.handover(id)
            RETIRE -> store.retire(id)
            RETRY -> if (stream == null) store.retryFailed(id) else store.retry(id, stream)
            REPLAY -> if (stream == null) store.replayAll(id) else store.replay(id, stream)
            SKIP -> store.skip(
                id, requireNotNull(stream) { "stream is required" }, requireNotNull(toVersion) { "toVersion is required" },
            )
        }
    }
}
