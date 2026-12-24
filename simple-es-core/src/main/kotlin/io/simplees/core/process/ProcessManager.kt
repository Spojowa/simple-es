package io.simplees.core.process

import io.simplees.core.Aggregate
import io.simplees.core.AggregateRepository
import io.simplees.core.CommandRejectedException
import io.simplees.core.EventMetadata
import io.simplees.core.NewEvent
import io.simplees.core.RecordedEvent
import io.simplees.core.StreamId
import io.simplees.core.migration.StoreMigration
import io.simplees.core.projection.Projection
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.Rollout
import io.simplees.core.store.EventStore
import java.util.UUID

/** A command for the aggregate instance [id]. */
data class Dispatch<C : Any>(val aggregate: Aggregate<C, *, *>, val id: UUID, val command: C)

/** Sends commands to the repository of their aggregate. */
class CommandGateway(repositories: List<AggregateRepository<*, *, *>>) {
    private val byName = repositories.associateBy { it.aggregate.name }

    fun <C : Any> send(dispatch: Dispatch<C>, metadata: Map<String, String> = emptyMap()) {
        @Suppress("UNCHECKED_CAST") // Aggregate names are unique, so the repository accepts this command type.
        val repository = byName[dispatch.aggregate.name] as AggregateRepository<C, *, *>?
            ?: error("No repository for aggregate '${dispatch.aggregate.name}'")
        repository.handle(dispatch.id, dispatch.command, metadata)
    }
}

/**
 * Coordinates several aggregates by turning events into commands.
 *
 * Every process instance has its own event stream holding the events it has seen, from which its state is
 * rebuilt. Recording an event and executing the resulting commands happen in one transaction.
 *
 * All methods are pure, so a process manager can be tested without any infrastructure.
 */
abstract class ProcessManager<S : Any>(
    val name: String,
    /** Aggregates whose events are handled. */
    val aggregateTypes: Set<String>,
    val version: Int = 1,
    val options: ProjectionOptions = ProjectionOptions(rollout = Rollout.HANDOVER),
) {
    abstract val initialState: S

    /** The process instance [event] belongs to, or null to ignore it. */
    abstract fun correlate(event: RecordedEvent<Any>): UUID?

    abstract fun evolve(state: S, event: Any): S

    /** Commands to send after [event] led to [state]. */
    abstract fun react(processId: UUID, state: S, event: Any): List<Dispatch<*>>

    /** Commands to send instead when a command was refused. By default the refusal is an error and is retried. */
    open fun onRejected(
        processId: UUID,
        state: S,
        rejected: Dispatch<*>,
        reason: CommandRejectedException,
    ): List<Dispatch<*>> = throw reason
}

/** Runs a [ProcessManager] as a projection. */
class ProcessManagerProjection<S : Any>(
    private val manager: ProcessManager<S>,
    private val store: EventStore,
    private val gateway: CommandGateway,
) : Projection {
    override val id = ProjectionId("process:${manager.name}", manager.version)
    override val aggregateTypes get() = manager.aggregateTypes
    override val options get() = manager.options

    init {
        require(options.rollout == Rollout.HANDOVER) {
            "Process manager '${manager.name}' must use Rollout.HANDOVER; replaying events would repeat its commands"
        }
    }

    /** The current state of a process instance. */
    fun state(processId: UUID): S = load(streamId(processId)).first

    override fun handle(stream: StreamId, events: List<RecordedEvent<Any>>) {
        for (event in events) {
            // Copied from another store, whose own process managers have already handled it.
            if (StoreMigration.SOURCE_VERSION in event.metadata) continue
            val processId = manager.correlate(event) ?: continue
            val processStream = streamId(processId)
            val (before, revision) = load(processStream)
            val state = manager.evolve(before, event.event)
            val cause = mapOf(
                PROCESS_ID to processId.toString(),
                EventMetadata.CAUSATION_ID to event.id.toString(),
                EventMetadata.CORRELATION_ID to
                    (event.metadata[EventMetadata.CORRELATION_ID] ?: event.id.toString()),
            )
            val copy = event.metadata - EventMetadata.COMMAND_ID + cause +
                (EventMetadata.SOURCE_STREAM to event.stream.toString())
            store.append(processStream, revision, listOf(NewEvent(event.event, copy)))
            manager.react(processId, state, event.event).forEach { send(processId, state, it, cause) }
        }
    }

    override fun reset(stream: StreamId) = error("Process managers cannot be replayed")

    private fun send(processId: UUID, state: S, dispatch: Dispatch<*>, metadata: Map<String, String>) {
        try {
            gateway.send(dispatch, metadata)
        } catch (e: CommandRejectedException) {
            manager.onRejected(processId, state, dispatch, e).forEach { gateway.send(it, metadata) }
        }
    }

    private fun load(stream: StreamId) = store.read(stream).let { slice ->
        slice.events.fold(manager.initialState) { state, e -> manager.evolve(state, e.event) } to slice.revision
    }

    // Derived, because a process often shares its id with the aggregate that started it.
    private fun streamId(processId: UUID): StreamId {
        val type = "process:${manager.name}"
        return StreamId(type, UUID.nameUUIDFromBytes("$type:$processId".toByteArray()))
    }

    companion object {
        const val PROCESS_ID = "process-id"
    }
}
