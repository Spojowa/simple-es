package io.simplees.test

import io.simplees.core.Aggregate
import io.simplees.core.eventTypes
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

class EventSamplesTest {
    @TempDir
    lateinit var directory: Path

    data class Moved(val street: String, val city: String)
    data class MovedWithCountry(val street: String, val city: String, val country: String? = null)
    data class MovedRenamed(val street: String?, val town: String?)
    data class MovedOther(val number: Int)

    private val original = eventTypes { event<Moved>("moved") }
    private val samples get() = EventSamples(directory, recordMissing = true)

    private fun recordOriginal() = samples.verify(original, Moved("Main St", "London"))

    @Test
    fun `records a sample once and accepts it from then on`() {
        assertThatThrownBy { EventSamples(directory, recordMissing = false).verify(original, Moved("Main St", "London")) }
            .hasMessageContaining("is missing")
        recordOriginal()

        assertThat(directory.resolve("moved/v1.json")).content().contains("Main St")
        EventSamples(directory, recordMissing = false).verify(original, Moved("Other St", "Paris"))
    }

    @Test
    fun `an additional optional field is compatible`() {
        recordOriginal()

        samples.verify(eventTypes { event<MovedWithCountry>("moved") }, MovedWithCountry("Main St", "London", "UK"))
    }

    @Test
    fun `a renamed field is not`() {
        recordOriginal()

        assertThatThrownBy { samples.verify(eventTypes { event<MovedRenamed>("moved") }, MovedRenamed("a", "b")) }
            .isInstanceOf(AssertionError::class.java).hasMessageContaining("moved v1 loses '/city'")
    }

    @Test
    fun `a renamed field is fine with an upcaster, and an upcaster that does not work is found`() {
        recordOriginal()

        samples.verify(
            eventTypes { event<MovedRenamed>("moved", 2) { upcast(1) { json -> json.set("town", json.remove("city")); json } } },
            MovedRenamed("a", "b"),
        )
        assertThat(directory.resolve("moved/v2.json")).exists()
        assertThatThrownBy {
            samples.verify(eventTypes { event<MovedOther>("moved", 2) { upcast(1) { json -> json.put("number", "x") } } }, MovedOther(1))
        }.hasMessageContaining("moved v1 can no longer be read")
    }

    @Test
    fun `an event without an example or a deleted event is reported`() {
        recordOriginal()

        assertThatThrownBy { samples.verify(original) }.hasMessageContaining("no example of 'moved'")
        assertThatThrownBy { samples.verify(eventTypes { }) }.hasMessageContaining("'moved' is not registered")
        samples.verify(eventTypes { retired("moved") })
    }

    private object Counter : Aggregate<Int, Int, Int> {
        override val name = "counter"
        override val initialState = 0
        override fun decide(command: Int, state: Int) = listOf(command + state)
        override fun evolve(state: Int, event: Int) = event
    }

    @Test
    fun `aggregates are tested with events and a command`() {
        assertThat(Counter.given(1, 5).state).isEqualTo(5)
        assertThat(Counter.given(1, 5).on(2)).containsExactly(7)
    }
}
