package io.simplees.examples.enrollment

import io.simplees.core.Aggregate
import io.simplees.core.requireRule
import java.util.UUID

sealed interface CourseCommand
data class OpenCourse(val title: String, val capacity: Int) : CourseCommand
data class ReserveSeat(val courseId: UUID, val studentId: UUID) : CourseCommand

sealed interface CourseEvent
data class CourseOpened(val title: String, val capacity: Int) : CourseEvent
data class SeatReserved(val courseId: UUID, val studentId: UUID) : CourseEvent

data class CourseState(val title: String? = null, val capacity: Int = 0, val students: Set<UUID> = emptySet())

object Course : Aggregate<CourseCommand, CourseState, CourseEvent> {
    override val name = "course"
    override val initialState = CourseState()

    override fun decide(command: CourseCommand, state: CourseState): List<CourseEvent> = when (command) {
        is OpenCourse -> {
            requireRule(state.title == null) { "Course is already open" }
            listOf(CourseOpened(command.title, command.capacity))
        }
        is ReserveSeat -> {
            requireRule(state.title != null) { "Course does not exist" }
            requireRule(state.students.size < state.capacity) { "Course is full" }
            listOf(SeatReserved(command.courseId, command.studentId))
        }
    }

    override fun evolve(state: CourseState, event: CourseEvent) = when (event) {
        is CourseOpened -> state.copy(title = event.title, capacity = event.capacity)
        is SeatReserved -> state.copy(students = state.students + event.studentId)
    }
}
