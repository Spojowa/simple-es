package io.simplees.examples.enrollment

import io.simplees.core.AggregateRepository
import io.simplees.core.RecordedEvent
import io.simplees.core.eventTypes
import io.simplees.core.memory.InMemoryEventStore
import io.simplees.core.process.CommandGateway
import io.simplees.core.process.ProcessManagerProjection
import io.simplees.core.projection.AggregateProjection
import io.simplees.core.projection.ProjectionRunner
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

val schoolEvents = eventTypes {
    event<StudentRegistered>("student-registered")
    event<SeatRequested>("seat-requested")
    event<SeatConfirmed>("seat-confirmed")
    event<SeatRefused>("seat-refused")
    event<CourseOpened>("course-opened")
    event<SeatReserved>("seat-reserved")
}

data class CourseSummary(val title: String, val free: Int)

/** Read model: free seats per course. */
class CourseCatalog : AggregateProjection<CourseEvent>(Course, "course-catalog") {
    val courses = ConcurrentHashMap<UUID, CourseSummary>()

    override fun project(id: UUID, events: List<RecordedEvent<CourseEvent>>) {
        for (recorded in events) {
            when (val event = recorded.event) {
                is CourseOpened -> courses[id] = CourseSummary(event.title, event.capacity)
                is SeatReserved -> courses.computeIfPresent(id) { _, course -> course.copy(free = course.free - 1) }
            }
        }
    }

    override fun reset(id: UUID) {
        courses.remove(id)
    }
}

/** The whole application, wired by hand. */
class School {
    val store = InMemoryEventStore(schoolEvents)
    val students = AggregateRepository(Student, store)
    val courses = AggregateRepository(Course, store)
    val catalog = CourseCatalog()

    private val enrollment =
        ProcessManagerProjection(Enrollment(), store, CommandGateway(listOf(students, courses)))

    val projections = ProjectionRunner(store, store, listOf(catalog, enrollment))

    init {
        // Registers them. A process manager handles events from its registration on, so this comes first.
        projections.runUntilIdle()
    }
}
