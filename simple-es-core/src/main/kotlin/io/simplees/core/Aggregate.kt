package io.simplees.core

/**
 * The rules of one kind of aggregate, written as two pure functions.
 *
 * [decide] checks a command against the current state and returns the events it causes.
 * [evolve] applies one event to the state. Neither may perform I/O, so aggregates can be
 * tested without any infrastructure.
 *
 * @param C command type, usually a sealed interface
 * @param S immutable state type
 * @param E event type, usually a sealed interface
 */
interface Aggregate<in C : Any, S : Any, E : Any> {
    /** Stable name stored with every stream. Never change it once events exist. */
    val name: String

    val initialState: S

    /** Returns the resulting events, or throws [CommandRejectedException] when a rule forbids the command. */
    fun decide(command: C, state: S): List<E>

    fun evolve(state: S, event: E): S
}

/** A business rule refused a command. Extend it to give rejections a type. */
open class CommandRejectedException(message: String) : RuntimeException(message)

/** Throws [CommandRejectedException] with [message] unless [condition] holds. */
inline fun requireRule(condition: Boolean, message: () -> String) {
    if (!condition) throw CommandRejectedException(message())
}
