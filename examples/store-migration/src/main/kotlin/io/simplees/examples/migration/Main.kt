package io.simplees.examples.migration

import io.simplees.examples.support.withPostgres

fun main() = withPostgres { dataSource ->
    val scenario = MigrationScenario(dataSource)
    scenario.createHistory()
    println("The old store holds ${scenario.count("es_event")} events, nearly all of them useless location pings")

    scenario.run(log = ::println)

    println("Result")
    println("  events in the old store: ${scenario.count("es_event")}, in the new one: ${scenario.count("es2_event")}")
    println("  scans made: ${scenario.totalScans()}, lost: ${scenario.lostScans()}")
    println("  writes that had to be repeated during the switch: ${scenario.refusedDuringCutOver}")
}
