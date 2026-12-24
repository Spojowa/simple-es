package io.simplees.examples.enrollment

import io.simplees.core.CommandRejectedException
import java.util.UUID

fun main() {
    val school = School()
    val kotlin = UUID.randomUUID()
    val databases = UUID.randomUUID()
    val ada = UUID.randomUUID()
    val grace = UUID.randomUUID()

    println("Ada and Grace both want the only seat of the Kotlin course")
    school.courses.handle(kotlin, OpenCourse("Kotlin", capacity = 1))
    school.courses.handle(databases, OpenCourse("Databases", capacity = 10))
    school.students.handle(ada, RegisterStudent("Ada"))
    school.students.handle(grace, RegisterStudent("Grace"))
    school.students.handle(ada, RequestSeat(ada, kotlin))
    school.students.handle(grace, RequestSeat(grace, kotlin))
    println("  before the process manager ran: ${seats(school, ada, grace)}")

    // A real application calls projections.start() once, and everything below happens in the background.
    school.projections.runUntilIdle()
    println("  after it ran:                   ${seats(school, ada, grace)}")

    println("\nGrace takes the Databases course instead")
    school.students.handle(grace, RequestSeat(grace, databases))
    school.projections.runUntilIdle()
    println("  ${seats(school, ada, grace)}")

    println("\nA command that breaks a rule is rejected and stores nothing")
    try {
        school.students.handle(ada, RequestSeat(ada, kotlin))
    } catch (e: CommandRejectedException) {
        println("  ${e.message}")
    }

    println("\nCourse catalog, kept up to date by a projection")
    school.catalog.courses.values.sortedBy { it.title }.forEach { println("  ${it.title}: ${it.free} free") }

    println("\nEverything that ever happened to Grace")
    school.store.read(school.students.streamId(grace)).events.forEach { println("  ${it.version}. ${it.event}") }

    println("\nHer state after event 2 was")
    println("  ${school.students.loadAt(grace, 2).state}")
}

private fun seats(school: School, vararg ids: UUID) =
    ids.map { school.students.load(it).state }.joinToString { "${it.name}=${it.seats.values}" }
