package io.simplees.examples.versioning

import io.simplees.core.Aggregate
import io.simplees.core.NewEvent
import io.simplees.core.RecordedEvent
import io.simplees.core.eventTypes
import io.simplees.core.projection.AggregateProjection
import io.simplees.core.requireRule
import io.simplees.core.store.EventStore
import tools.jackson.databind.node.ObjectNode
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

data class Address(val street: String, val city: String)

sealed interface CustomerEvent
data class CustomerRegistered(val name: String, val address: Address) : CustomerEvent
data class CustomerRenamed(val name: String) : CustomerEvent
data class CustomerMoved(val address: Address) : CustomerEvent

/** No longer written. It can be deleted once [splitProfileUpdates] has replaced the last one. */
data class ProfileUpdated(val name: String? = null, val address: Address? = null) : CustomerEvent

val customerEvents = eventTypes {
    // Renamed from customer-created, and the address is no longer a single string.
    event<CustomerRegistered>("customer-registered", schemaVersion = 2, aliases = setOf("customer-created")) {
        upcast(from = 1, ::splitAddress)
    }
    event<ProfileUpdated>("profile-updated", schemaVersion = 2) {
        upcast(from = 1, ::splitAddress)
    }
    event<CustomerRenamed>("customer-renamed")
    event<CustomerMoved>("customer-moved")
}

/** `"address": "Main St 1, London"` becomes `"address": {"street": "Main St 1", "city": "London"}`. */
private fun splitAddress(json: ObjectNode): ObjectNode {
    val address = json.get("address")
    if (address == null || address.isNull) return json
    val (street, city) = address.asString().split(", ", limit = 2)
    json.putObject("address").put("street", street).put("city", city)
    return json
}

sealed interface CustomerCommand
data class RegisterCustomer(val name: String, val address: Address) : CustomerCommand
data class Move(val address: Address) : CustomerCommand

data class CustomerState(val name: String? = null, val address: Address? = null)

object Customer : Aggregate<CustomerCommand, CustomerState, CustomerEvent> {
    override val name = "customer"
    override val initialState = CustomerState()

    override fun decide(command: CustomerCommand, state: CustomerState): List<CustomerEvent> = when (command) {
        is RegisterCustomer -> {
            requireRule(state.name == null) { "Customer is already registered" }
            listOf(CustomerRegistered(command.name, command.address))
        }
        is Move -> {
            requireRule(state.name != null) { "Customer is not registered" }
            if (command.address == state.address) emptyList() else listOf(CustomerMoved(command.address))
        }
    }

    override fun evolve(state: CustomerState, event: CustomerEvent) = when (event) {
        is CustomerRegistered -> CustomerState(event.name, event.address)
        is CustomerRenamed -> state.copy(name = event.name)
        is CustomerMoved -> state.copy(address = event.address)
        is ProfileUpdated -> state.copy(name = event.name ?: state.name, address = event.address ?: state.address)
    }
}

/** Counts how often each customer has moved, which is hard to tell from profile updates. */
class MoveCounter : AggregateProjection<CustomerEvent>(Customer, "move-counter") {
    val moves = ConcurrentHashMap<UUID, Int>()

    override fun project(id: UUID, events: List<RecordedEvent<CustomerEvent>>) {
        moves.merge(id, events.count { it.event is CustomerMoved }, Int::plus)
    }

    override fun reset(id: UUID) {
        moves.remove(id)
    }
}

/**
 * Replaces every [ProfileUpdated] with the events that should have been written, and returns the number of streams
 * changed. An upcaster cannot do this, because it turns one event into exactly one other.
 *
 * Every stream is its own transaction, and finished streams are skipped, so this can run while the application is
 * in use and be repeated after an interruption.
 */
fun splitProfileUpdates(store: EventStore): Int {
    var changed = 0
    var page = store.streams(Customer.name)
    while (page.isNotEmpty()) {
        for (stream in page) {
            if (store.read(stream).events.none { it.event is ProfileUpdated }) continue
            store.replaceStream(stream) { events -> events.flatMap(::split) }
            changed++
        }
        page = store.streams(Customer.name, after = page.last().id)
    }
    return changed
}

private fun split(recorded: RecordedEvent<Any>): List<NewEvent<Any>> {
    val event = recorded.event as? ProfileUpdated ?: return listOf(recorded.toNewEvent())
    return listOfNotNull(event.name?.let(::CustomerRenamed), event.address?.let(::CustomerMoved))
        .map { recorded.toNewEvent(it) } // Keeps the time and metadata of the original.
}
