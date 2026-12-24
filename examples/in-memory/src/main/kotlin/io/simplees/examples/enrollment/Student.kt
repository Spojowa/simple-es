package io.simplees.examples.enrollment

import io.simplees.core.Aggregate
import io.simplees.core.requireRule
import java.util.UUID

sealed interface StudentCommand
data class RegisterStudent(val name: String) : StudentCommand
data class RequestSeat(val studentId: UUID, val courseId: UUID) : StudentCommand
data class ConfirmSeat(val courseId: UUID) : StudentCommand
data class RefuseSeat(val courseId: UUID, val reason: String) : StudentCommand

sealed interface StudentEvent
data class StudentRegistered(val name: String) : StudentEvent
data class SeatRequested(val studentId: UUID, val courseId: UUID) : StudentEvent
data class SeatConfirmed(val courseId: UUID) : StudentEvent
data class SeatRefused(val courseId: UUID, val reason: String) : StudentEvent

enum class SeatStatus { REQUESTED, CONFIRMED, REFUSED }

data class StudentState(val name: String? = null, val seats: Map<UUID, SeatStatus> = emptyMap())

/** A student may take part in at most [MAX_COURSES] courses. */
object Student : Aggregate<StudentCommand, StudentState, StudentEvent> {
    const val MAX_COURSES = 2

    override val name = "student"
    override val initialState = StudentState()

    override fun decide(command: StudentCommand, state: StudentState): List<StudentEvent> = when (command) {
        is RegisterStudent -> {
            requireRule(state.name == null) { "Student is already registered" }
            listOf(StudentRegistered(command.name))
        }
        is RequestSeat -> {
            requireRule(state.name != null) { "Student is not registered" }
            val active = state.seats.filterValues { it != SeatStatus.REFUSED }.keys
            requireRule(command.courseId !in active) { "Seat was already requested" }
            requireRule(active.size < MAX_COURSES) { "A student can take at most $MAX_COURSES courses" }
            listOf(SeatRequested(command.studentId, command.courseId))
        }
        is ConfirmSeat -> listOf(SeatConfirmed(command.courseId))
        is RefuseSeat -> listOf(SeatRefused(command.courseId, command.reason))
    }

    override fun evolve(state: StudentState, event: StudentEvent) = when (event) {
        is StudentRegistered -> state.copy(name = event.name)
        is SeatRequested -> state.copy(seats = state.seats + (event.courseId to SeatStatus.REQUESTED))
        is SeatConfirmed -> state.copy(seats = state.seats + (event.courseId to SeatStatus.CONFIRMED))
        is SeatRefused -> state.copy(seats = state.seats + (event.courseId to SeatStatus.REFUSED))
    }
}
