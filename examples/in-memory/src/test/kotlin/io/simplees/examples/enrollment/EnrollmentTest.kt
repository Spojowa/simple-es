package io.simplees.examples.enrollment

import io.simplees.core.CommandRejectedException
import io.simplees.core.process.Dispatch
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.UUID

/** The three levels at which event-sourced code can be tested, none of which needs infrastructure. */
class EnrollmentTest {
    private val ada = UUID.randomUUID()
    private val kotlin = UUID.randomUUID()

    // 1. An aggregate is a pure function: given events, when a command arrives, then expect events.

    private fun student(vararg events: StudentEvent) = events.fold(Student.initialState, Student::evolve)

    @Test
    fun `a registered student can request a seat`() {
        val given = student(StudentRegistered("Ada"))

        assertThat(Student.decide(RequestSeat(ada, kotlin), given)).containsExactly(SeatRequested(ada, kotlin))
    }

    @Test
    fun `a student can take two courses, not counting refused ones`() {
        val refused = student(
            StudentRegistered("Ada"), SeatRequested(ada, UUID.randomUUID()), SeatRequested(ada, kotlin), SeatRefused(kotlin, "full"),
        )
        assertThat(Student.decide(RequestSeat(ada, UUID.randomUUID()), refused)).hasSize(1)

        val busy = Student.evolve(refused, SeatRequested(ada, UUID.randomUUID()))
        assertThatThrownBy { Student.decide(RequestSeat(ada, UUID.randomUUID()), busy) }
            .isInstanceOf(CommandRejectedException::class.java).hasMessage("A student can take at most 2 courses")
    }

    // 2. A process manager is pure as well: an event goes in, commands come out.

    @Test
    fun `the process refuses the seat when the course is full`() {
        val process = Enrollment()
        val request = SeatRequested(ada, kotlin)
        val state = process.evolve(process.initialState, request)

        val commands = process.react(UUID.randomUUID(), state, request)
        assertThat(commands).containsExactly(Dispatch(Course, kotlin, ReserveSeat(kotlin, ada)))

        val compensation = process.onRejected(UUID.randomUUID(), state, commands.single(), CommandRejectedException("Course is full"))
        assertThat(compensation).containsExactly(Dispatch(Student, ada, RefuseSeat(kotlin, "Course is full")))
    }

    // 3. Everything together on the in-memory store.

    @Test
    fun `only as many students as there are seats get one`() {
        val school = School()
        val students = List(5) { UUID.randomUUID() }
        school.courses.handle(kotlin, OpenCourse("Kotlin", capacity = 3))
        students.forEach {
            school.students.handle(it, RegisterStudent("student"))
            school.students.handle(it, RequestSeat(it, kotlin))
        }
        school.projections.runUntilIdle()

        val outcome = students.map { school.students.load(it).state.seats[kotlin] }.groupingBy { it }.eachCount()
        assertThat(outcome).isEqualTo(mapOf(SeatStatus.CONFIRMED to 3, SeatStatus.REFUSED to 2))
        assertThat(school.catalog.courses[kotlin]).isEqualTo(CourseSummary("Kotlin", free = 0))
    }
}
