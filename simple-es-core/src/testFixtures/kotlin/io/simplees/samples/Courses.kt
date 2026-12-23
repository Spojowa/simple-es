package io.simplees.samples

import io.simplees.core.Aggregate
import io.simplees.core.eventTypes
import io.simplees.core.requireRule
import java.util.UUID

sealed interface CourseCommand
data class CreateCourse(val title: String, val capacity: Int) : CourseCommand
data class EnrollStudent(val studentId: UUID) : CourseCommand
data class DropStudent(val studentId: UUID) : CourseCommand

sealed interface CourseEvent
data class CourseCreated(val title: String, val capacity: Int) : CourseEvent
data class StudentEnrolled(val studentId: UUID) : CourseEvent
data class StudentDropped(val studentId: UUID) : CourseEvent

data class CourseState(val title: String? = null, val capacity: Int = 0, val students: Set<UUID> = emptySet())

object Course : Aggregate<CourseCommand, CourseState, CourseEvent> {
    override val name = "course"
    override val initialState = CourseState()

    override fun decide(command: CourseCommand, state: CourseState): List<CourseEvent> {
        requireRule((state.title == null) == (command is CreateCourse)) { "Course must be created exactly once" }
        return when (command) {
            is CreateCourse -> listOf(CourseCreated(command.title, command.capacity))
            is EnrollStudent -> {
                if (command.studentId in state.students) return emptyList()
                requireRule(state.students.size < state.capacity) { "Course is full" }
                listOf(StudentEnrolled(command.studentId))
            }
            is DropStudent ->
                if (command.studentId in state.students) listOf(StudentDropped(command.studentId)) else emptyList()
        }
    }

    override fun evolve(state: CourseState, event: CourseEvent) = when (event) {
        is CourseCreated -> state.copy(title = event.title, capacity = event.capacity)
        is StudentEnrolled -> state.copy(students = state.students + event.studentId)
        is StudentDropped -> state.copy(students = state.students - event.studentId)
    }
}

val courseEvents = eventTypes {
    event<CourseCreated>("course-created")
    event<StudentEnrolled>("student-enrolled")
    event<StudentDropped>("student-dropped")
}
