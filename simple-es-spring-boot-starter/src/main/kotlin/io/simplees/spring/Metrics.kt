package io.simplees.spring

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.MultiGauge
import io.micrometer.core.instrument.Tags
import io.simplees.core.Instrumentation
import io.simplees.core.StreamId
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionState
import io.simplees.core.projection.ProjectionStatus
import io.simplees.core.projection.ProjectionStore
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import java.time.Duration
import java.time.Instant
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit

/** What this application instance does. */
internal class MicrometerInstrumentation(private val registry: MeterRegistry) : Instrumentation {
    override fun appended(stream: StreamId, events: Int, duration: Duration) {
        registry.timer("simple.es.append", "aggregate", stream.aggregateType).record(duration)
        registry.counter("simple.es.events.appended", "aggregate", stream.aggregateType).increment(events.toDouble())
    }

    override fun conflicted(stream: StreamId) =
        registry.counter("simple.es.conflicts", "aggregate", stream.aggregateType).increment()

    override fun projected(id: ProjectionId, events: Int, duration: Duration) {
        registry.timer("simple.es.projection.handle", id.tags()).record(duration)
        registry.counter("simple.es.projection.events", id.tags()).increment(events.toDouble())
    }

    override fun projectionFailed(id: ProjectionId, stream: StreamId, cause: Throwable) =
        registry.counter("simple.es.projection.failures", id.tags()).increment()
}

private fun ProjectionId.tags(): Tags = Tags.of("projection", name, "version", version.toString())

/** The state of all projections in the database. Queried at intervals, so that scraping costs nothing. */
internal class ProjectionMetrics(
    private val store: ProjectionStore,
    registry: MeterRegistry,
    private val interval: Duration,
) : SmartLifecycle {
    private val log = LoggerFactory.getLogger(javaClass)
    private val pending = MultiGauge.builder("simple.es.projection.pending")
        .description("Queued work, one per change to an aggregate").register(registry)
    private val failed = MultiGauge.builder("simple.es.projection.failed")
        .description("Aggregates whose last attempt failed").register(registry)
    private val age = MultiGauge.builder("simple.es.projection.oldest.pending.age")
        .description("How long the oldest queued work has been waiting").baseUnit("seconds").register(registry)
    private var executor: ScheduledExecutorService? = null

    private fun refresh() {
        try {
            val statuses = store.statuses().filter { it.state != ProjectionState.RETIRED }
            val now = Instant.now()
            pending.show(statuses) { it.pendingTasks }
            failed.show(statuses) { it.failedStreams }
            age.show(statuses) { status ->
                status.oldestPendingAt?.let { Duration.between(it, now).toMillis().coerceAtLeast(0) / 1000.0 } ?: 0
            }
        } catch (e: Exception) {
            log.warn("Could not measure projections", e)
        }
    }

    private fun MultiGauge.show(statuses: List<ProjectionStatus>, value: (ProjectionStatus) -> Number) =
        register(statuses.map { MultiGauge.Row.of(it.id.tags(), value(it)) }, true)

    override fun start() {
        executor = Executors.newSingleThreadScheduledExecutor { task ->
            Thread(task, "simple-es-metrics").apply { isDaemon = true }
        }.also { it.scheduleWithFixedDelay(::refresh, 0, interval.toMillis(), TimeUnit.MILLISECONDS) }
    }

    override fun stop() {
        executor?.run {
            shutdownNow()
            awaitTermination(5, TimeUnit.SECONDS)
        }
        executor = null
    }

    override fun isRunning() = executor != null
}
