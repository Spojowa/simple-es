package io.simplees.test

import io.simplees.core.EventTypes
import io.simplees.core.SerializedEvent
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import tools.jackson.databind.node.ArrayNode
import tools.jackson.databind.node.ObjectNode
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.createDirectories
import kotlin.io.path.exists
import kotlin.io.path.listDirectoryEntries
import kotlin.io.path.name
import kotlin.io.path.nameWithoutExtension
import kotlin.io.path.readText
import kotlin.io.path.writeText

/**
 * Finds changes to event classes that would make stored events unreadable or lose part of them.
 *
 * [directory] holds one JSON file for every schema version of every event, and belongs under version control. A missing
 * file is written by the first run. From then on [verify] fails if the application can no longer read it.
 *
 * @param recordMissing whether to write missing files; on a build server, which sets `CI`, they are an error instead
 */
class EventSamples(private val directory: Path, private val recordMissing: Boolean = System.getenv("CI") == null) {
    private val mapper = JsonMapper()

    /** @param examples one event of every class that is registered in [types] */
    fun verify(types: EventTypes, vararg examples: Any) {
        val problems = mutableListOf<String>()
        val serialized = examples.map(types::serialize)
        types.current.filter { type -> serialized.none { it.type == type.name } }
            .mapTo(problems) { "There is no example of '${it.name}'" }

        for (example in serialized) {
            val file = directory.resolve(example.type).resolve("v${example.schemaVersion}.json")
            if (file.exists()) continue
            if (recordMissing) {
                file.parent.createDirectories()
                val json = mapper.readTree(example.payload)
                file.writeText(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(json) + "\n")
            } else {
                problems += "$file is missing; run this test locally and commit it"
            }
        }
        if (directory.exists()) samples().forEach { problems += check(types, it) }
        if (problems.isNotEmpty()) throw AssertionError(problems.joinToString("\n"))
    }

    private fun samples(): List<Path> = directory.listDirectoryEntries().filter(Files::isDirectory)
        .flatMap { it.listDirectoryEntries("v*.json") }.sorted()

    private fun check(types: EventTypes, file: Path): List<String> {
        val stored = SerializedEvent(file.parent.name, file.nameWithoutExtension.removePrefix("v").toInt(), file.readText())
        val label = "${stored.type} v${stored.schemaVersion}"
        val again = try {
            types.serialize(types.deserialize(stored) ?: return emptyList())
        } catch (e: Exception) {
            return listOf("$label can no longer be read: ${e.message}")
        }
        if (again.schemaVersion != stored.schemaVersion || again.type != stored.type) return emptyList()
        return lost(mapper.readTree(stored.payload), mapper.readTree(again.payload), "").map {
            "$label loses '$it'; increase its schemaVersion and add an upcaster"
        }
    }

    /** Paths whose value differs in [after]. New fields are fine. */
    private fun lost(before: JsonNode, after: JsonNode?, path: String): List<String> = when {
        before is ObjectNode && after is ObjectNode ->
            before.properties().flatMap { (name, value) -> lost(value, after.get(name), "$path/$name") }
        before is ArrayNode && after is ArrayNode && before.size() == after.size() ->
            (0 until before.size()).flatMap { lost(before.get(it), after.get(it), "$path/$it") }
        before == after || before.isNull && after == null -> emptyList()
        else -> listOf(path)
    }
}
