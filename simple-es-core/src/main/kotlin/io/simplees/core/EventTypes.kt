package io.simplees.core

import tools.jackson.databind.json.JsonMapper
import tools.jackson.databind.node.ObjectNode
import tools.jackson.module.kotlin.kotlinModule
import kotlin.reflect.KClass

/** Changes the JSON of an event from one schema version to the next. */
typealias Upcaster = (ObjectNode) -> ObjectNode

/** A kind of event as it is stored. */
data class StoredEventType(val name: String, val schemaVersion: Int)

data class SerializedEvent(val type: String, val schemaVersion: Int, val payload: String)

open class EventTypeException(message: String) : RuntimeException(message)

/**
 * A stored event that this application does not know, usually because a newer version of it is being deployed.
 * Projections leave such events to other instances instead of counting a failure.
 */
class UnknownEventException(message: String) : EventTypeException(message)

/**
 * Maps event classes to stable stored names and upgrades old JSON when it is read.
 *
 * ```
 * val accountEvents = eventTypes {
 *     event<MoneyDeposited>("money-deposited", schemaVersion = 2) {
 *         upcast(from = 1) { json -> json.put("currency", "EUR") }
 *     }
 * }
 * ```
 *
 * Stored events never change; upcasters run on every read. Combine modules with `+`.
 */
class EventTypes private constructor(
    private val definitions: List<Definition>,
    private val mapper: JsonMapper,
    private val retired: Set<String>,
) {
    private val byClass = definitions.associateBy { it.eventClass }
    private val byName = definitions.flatMap { d -> (d.aliases + d.name).map { it to d } }.toMap()

    init {
        val names = definitions.flatMap { it.aliases + it.name } + retired
        val duplicates = names.groupBy { it }.filterValues { it.size > 1 }.keys
        require(duplicates.isEmpty()) { "Event names registered more than once: $duplicates" }
        require(byClass.size == definitions.size) { "An event class is registered more than once" }
    }

    /** Everything this application writes. */
    val current: List<StoredEventType> get() = definitions.map { StoredEventType(it.name, it.schemaVersion) }

    /** Those of [stored] that this application cannot read. */
    fun unreadable(stored: Collection<StoredEventType>): List<StoredEventType> = stored.filter {
        it.name !in retired && (byName[it.name]?.schemaVersion ?: 0) < it.schemaVersion
    }

    fun serialize(event: Any): SerializedEvent {
        val definition = byClass[event::class]
            ?: throw EventTypeException("Event class ${event::class.qualifiedName} is not registered")
        return SerializedEvent(definition.name, definition.schemaVersion, mapper.writeValueAsString(event))
    }

    /** Returns null for a retired event. */
    fun deserialize(stored: SerializedEvent): Any? {
        if (stored.type in retired) return null
        val definition = byName[stored.type]
            ?: throw UnknownEventException("Event type '${stored.type}' is not registered")
        if (stored.schemaVersion > definition.schemaVersion) {
            throw UnknownEventException(
                "Event '${stored.type}' has schema version ${stored.schemaVersion}, " +
                    "but this application only knows version ${definition.schemaVersion}",
            )
        }
        if (stored.schemaVersion == definition.schemaVersion) {
            return mapper.readValue(stored.payload, definition.eventClass.java)
        }
        val original = mapper.readTree(stored.payload) as ObjectNode
        val upcasted = (stored.schemaVersion until definition.schemaVersion)
            .fold(original) { json, version -> definition.upcasters.getValue(version)(json) }
        return mapper.treeToValue(upcasted, definition.eventClass.java)
    }

    operator fun plus(other: EventTypes): EventTypes = EventTypes(definitions + other.definitions, mapper, retired + other.retired)

    private class Definition(
        val eventClass: KClass<out Any>,
        val name: String,
        val schemaVersion: Int,
        val aliases: Set<String>,
        val upcasters: Map<Int, Upcaster>,
    )

    class Builder(private val mapper: JsonMapper) {
        private val definitions = mutableListOf<Definition>()
        private val retired = mutableSetOf<String>()

        /**
         * Lets the application ignore stored events whose class was deleted because they no longer matter. Aggregates
         * and projections do not see them. They stay in the database until their stream is replaced.
         *
         * @param names stored names, including former ones
         */
        fun retired(vararg names: String) {
            retired += names
        }

        /**
         * @param name stored name; keep it when the class is renamed or moved
         * @param schemaVersion increase it with every incompatible change and add an upcaster
         * @param aliases names this event was stored under in the past
         */
        inline fun <reified E : Any> event(
            name: String,
            schemaVersion: Int = 1,
            aliases: Set<String> = emptySet(),
            noinline configure: UpcasterBuilder.() -> Unit = {},
        ) = event(E::class, name, schemaVersion, aliases, configure)

        fun event(
            eventClass: KClass<out Any>,
            name: String,
            schemaVersion: Int = 1,
            aliases: Set<String> = emptySet(),
            configure: UpcasterBuilder.() -> Unit = {},
        ) {
            require(schemaVersion >= 1) { "Schema version of '$name' must be at least 1" }
            val upcasters = UpcasterBuilder().apply(configure).upcasters
            val required = (1 until schemaVersion).toSet()
            require(upcasters.keys == required) {
                "Event '$name' version $schemaVersion needs upcasters from versions $required, found ${upcasters.keys}"
            }
            definitions += Definition(eventClass, name, schemaVersion, aliases, upcasters)
        }

        internal fun build() = EventTypes(definitions.toList(), mapper, retired.toSet())
    }

    class UpcasterBuilder {
        internal val upcasters = mutableMapOf<Int, Upcaster>()

        /** Upgrades JSON from schema version [from] to `from + 1`. */
        fun upcast(from: Int, upcaster: Upcaster) {
            require(upcasters.put(from, upcaster) == null) { "Duplicate upcaster from version $from" }
        }
    }
}

/** JSON mapper with Kotlin support that is used unless another one is supplied. */
fun defaultJsonMapper(): JsonMapper = JsonMapper.builder().addModule(kotlinModule()).build()

fun eventTypes(mapper: JsonMapper = defaultJsonMapper(), configure: EventTypes.Builder.() -> Unit): EventTypes =
    EventTypes.Builder(mapper).apply(configure).build()
