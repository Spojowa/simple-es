package io.simplees.examples.enrollment

import io.simplees.core.CommandRejectedException
import io.simplees.core.RecordedEvent
import io.simplees.core.process.Dispatch
import io.simplees.core.process.ProcessManager
import java.util.UUID

data class EnrollmentState(val request: SeatRequested? = null)

/**
 * Two rules live in two aggregates: the student knows how many courses they take, the course knows its free seats.
 * This process asks the course for a seat and tells the student the outcome.
 */
class Enrollment : ProcessManager<EnrollmentState>("enrollment", setOf(Student.name, Course.name)) {
    override val initialState = EnrollmentState()

    override fun correlate(event: RecordedEvent<Any>): UUID? = when (val body = event.event) {
        is SeatRequested -> processId(body.studentId, body.courseId)
        is SeatReserved -> processId(body.studentId, body.courseId)
        else -> null
    }

    override fun evolve(state: EnrollmentState, event: Any) =
        if (event is SeatRequested) EnrollmentState(event) else state

    override fun react(processId: UUID, state: EnrollmentState, event: Any): List<Dispatch<*>> = when (event) {
        is SeatRequested -> listOf(Dispatch(Course, event.courseId, ReserveSeat(event.courseId, event.studentId)))
        is SeatReserved -> listOf(Dispatch(Student, event.studentId, ConfirmSeat(event.courseId)))
        else -> emptyList()
    }

    override fun onRejected(
        processId: UUID,
        state: EnrollmentState,
        rejected: Dispatch<*>,
        reason: CommandRejectedException,
    ): List<Dispatch<*>> {
        val request = state.request ?: throw reason
        return listOf(Dispatch(Student, request.studentId, RefuseSeat(request.courseId, reason.message ?: "Refused")))
    }

    private fun processId(studentId: UUID, courseId: UUID): UUID =
        UUID.nameUUIDFromBytes("$studentId/$courseId".toByteArray())
}
