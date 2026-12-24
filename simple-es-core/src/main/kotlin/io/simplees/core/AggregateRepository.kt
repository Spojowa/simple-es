package io.simplees.core

import io.simplees.core.store.EventStore
import io.simplees.core.store.Snapshot
import org.slf4j.LoggerFactory
import tools.jackson.core.JacksonException
import tools.jackson.databind.json.JsonMapper
import java.util.UUID
import kotlin.reflect.KClass

/** State of an aggregate at [revision]. */
data class Loaded<S : Any>(val id: UUID, val state: S, val revision: Revision) {
    val version: Long get() = revision.version
    val exists: Boolean get() = version > 0
}

/**
 * Stores the state of an aggregate every [every] events so that long streams load quickly.
 *
 * Increase [schemaVersion] whenever the state class changes, or the way `evolve` computes it. Snapshots with
 * another version are ignored and rebuilt from events.
 */
class Snapshotting<S : Any>(
    val stateClass: KClass<S>,
    val every: Int,
    val schemaVersion: Int = 1,
    val mapper: JsonMapper = defaultJsonMapper(),
) {
    init {
        require(every > 0) { "Snapshot interval must be positive" }
    }

    companion object {
        inline fun <reified S : Any> every(events: Int, schemaVersion: Int = 1) =
            Snapshotting(S::class, events, schemaVersion)
    }
}

/** Loads aggregates and executes commands on them. */
class AggregateRepository<C : Any, S : Any, E : Any>(
    val aggregate: Aggregate<C, S, E>,
    private val store: EventStore,
    private val snapshotting: Snapshotting<S>? = null,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    fun streamId(id: UUID) = StreamId(aggregate.name, id)

    fun load(id: UUID): Loaded<S> = load(id, Long.MAX_VALUE)

    /** Loads the state as it was after event number [version]. */
    fun loadAt(id: UUID, version: Long): Loaded<S> {
        val loaded = load(id, version)
        return loaded.copy(revision = loaded.revision.copy(version = minOf(version, loaded.version)))
    }

    /**
     * Executes [command] and stores the resulting events.
     *
     * When another writer changes the aggregate in the meantime, nothing is stored and this throws
     * [ConcurrencyException]. Pass more [attempts] to have the command decided again on the new state instead, which
     * suits commands that do not depend on what the caller has seen before.
     *
     * @param expected revision the caller has seen, for example when the user opened a form. If the aggregate has
     *   changed since, this throws [ConcurrencyException] whatever the number of [attempts].
     * @param commandId identifies the request. When it is sent again, for example after a timeout, nothing is stored
     *   and the current state is returned.
     */
    fun handle(
        id: UUID,
        command: C,
        metadata: Map<String, String> = emptyMap(),
        attempts: Int = 1,
        expected: Revision? = null,
        commandId: String? = null,
    ): Loaded<S> {
        require(attempts > 0) { "attempts must be positive" }
        val allMetadata = if (commandId == null) metadata else metadata + (EventMetadata.COMMAND_ID to commandId)
        fun alreadyHandled() = commandId != null && store.hasCommand(streamId(id), commandId)

        var attempt = 1
        while (true) {
            if (alreadyHandled()) return load(id)
            try {
                return handleOnce(id, command, allMetadata, expected)
            } catch (e: ConcurrencyException) {
                // Otherwise decide again on the state the other writer produced.
                if (!alreadyHandled() && (expected != null || attempt++ == attempts)) throw e
            } catch (e: CommandRejectedException) {
                // Perhaps because the same command has just been stored, and it cannot be executed twice.
                if (!alreadyHandled()) throw e
            }
        }
    }

    private fun handleOnce(id: UUID, command: C, metadata: Map<String, String>, expected: Revision?): Loaded<S> {
        val current = load(id)
        if (expected != null && expected != current.revision) throw ConcurrencyException(streamId(id), expected)
        val events = aggregate.decide(command, current.state)
        if (events.isEmpty()) return current

        val updated = Loaded(
            id,
            events.fold(current.state, aggregate::evolve),
            current.revision.copy(version = current.version + events.size),
        )
        store.transaction {
            store.append(streamId(id), current.revision, events.map { NewEvent(it, metadata) })
            if (snapshotting != null && crossesInterval(current.version, updated.version, snapshotting.every)) {
                val payload = snapshotting.mapper.writeValueAsString(updated.state)
                store.saveSnapshot(streamId(id), Snapshot(updated.revision, snapshotting.schemaVersion, payload))
            }
        }
        return updated
    }

    private fun load(id: UUID, toVersion: Long): Loaded<S> {
        val stream = streamId(id)
        val snapshot = usableSnapshot(stream, toVersion)
        if (snapshot != null) {
            val slice = store.read(stream, snapshot.revision.version, toVersion)
            // The history may have been replaced after the snapshot was read.
            if (slice.revision.copy(version = 0) == snapshot.revision.copy(version = 0)) {
                val state = readState(stream, snapshot)
                if (state != null) return fold(id, state, slice)
            }
        }
        return fold(id, aggregate.initialState, store.read(stream, toVersion = toVersion))
    }

    private fun readState(stream: StreamId, snapshot: Snapshot): S? = try {
        snapshotting!!.mapper.readValue(snapshot.payload, snapshotting.stateClass.java)
    } catch (e: JacksonException) {
        log.warn("Ignoring an unreadable snapshot of {}; was its schemaVersion not increased?", stream, e)
        null
    }

    private fun usableSnapshot(stream: StreamId, toVersion: Long): Snapshot? {
        if (snapshotting == null) return null
        return store.loadSnapshot(stream)
            ?.takeIf { it.schemaVersion == snapshotting.schemaVersion && it.revision.version <= toVersion }
    }

    @Suppress("UNCHECKED_CAST") // The stream belongs to this aggregate, so it only holds its events.
    private fun fold(id: UUID, start: S, slice: StreamSlice): Loaded<S> =
        Loaded(id, slice.events.fold(start) { state, e -> aggregate.evolve(state, e.event as E) }, slice.revision)

    private fun crossesInterval(before: Long, after: Long, every: Int) = after / every > before / every
}
