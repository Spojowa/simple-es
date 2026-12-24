package io.simplees.test

import io.simplees.core.Aggregate

/** An aggregate after [events], for testing rules without a store. */
class AggregateScenario<C : Any, S : Any, E : Any>(private val aggregate: Aggregate<C, S, E>, events: List<E>) {
    val state: S = events.fold(aggregate.initialState, aggregate::evolve)

    /** The events [command] leads to. Throws what the aggregate throws when it refuses the command. */
    fun on(command: C): List<E> = aggregate.decide(command, state)
}

/** For example `assertEquals(listOf(MoneyDeposited(5)), Account.given(AccountOpened("Ada")).on(Deposit(5)))`. */
fun <C : Any, S : Any, E : Any> Aggregate<C, S, E>.given(vararg events: E) = AggregateScenario(this, events.toList())
