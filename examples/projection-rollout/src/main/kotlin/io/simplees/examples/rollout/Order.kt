package io.simplees.examples.rollout

import io.simplees.core.Aggregate
import io.simplees.core.eventTypes
import io.simplees.core.requireRule

sealed interface OrderCommand
data class PlaceOrder(val customer: String, val country: String, val total: Long) : OrderCommand
data object ShipOrder : OrderCommand

sealed interface OrderEvent
data class OrderPlaced(val customer: String, val country: String, val total: Long) : OrderEvent
data object OrderShipped : OrderEvent

enum class OrderState { NEW, PLACED, SHIPPED }

object Order : Aggregate<OrderCommand, OrderState, OrderEvent> {
    override val name = "order"
    override val initialState = OrderState.NEW

    override fun decide(command: OrderCommand, state: OrderState): List<OrderEvent> = when (command) {
        is PlaceOrder -> {
            requireRule(state == OrderState.NEW) { "Order is already placed" }
            listOf(OrderPlaced(command.customer, command.country, command.total))
        }
        is ShipOrder -> {
            requireRule(state == OrderState.PLACED) { "Order is $state" }
            listOf(OrderShipped)
        }
    }

    override fun evolve(state: OrderState, event: OrderEvent) = when (event) {
        is OrderPlaced -> OrderState.PLACED
        is OrderShipped -> OrderState.SHIPPED
    }
}

val orderEvents = eventTypes {
    event<OrderPlaced>("order-placed")
    event<OrderShipped>("order-shipped")
}
