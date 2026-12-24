package io.simplees.core

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.time.LocalDate

class EventTypesTest {
    @Test
    fun `knows which stored events it cannot read`() {
        data class A(val x: Int)
        val types = eventTypes {
            event<A>("a", schemaVersion = 2, aliases = setOf("old-a")) { upcast(1) { it } }
            retired("gone")
        }
        val readable = listOf(StoredEventType("a", 1), StoredEventType("a", 2), StoredEventType("old-a", 1), StoredEventType("gone", 9))
        val unreadable = listOf(StoredEventType("a", 3), StoredEventType("b", 1))

        assertThat(types.unreadable(readable + unreadable)).isEqualTo(unreadable)
        assertThat((types + eventTypes { }).deserialize(SerializedEvent("gone", 9, "{}"))).isNull()
    }

    data class PricePaid(val amount: BigDecimal, val currency: String, val on: LocalDate? = null)
    data object ShopClosed

    private val types = eventTypes {
        event<PricePaid>("price-paid", schemaVersion = 3, aliases = setOf("paid")) {
            upcast(from = 1) { json -> json.put("currency", "EUR") }
            upcast(from = 2) { json -> json.set("amount", json.remove("price")); json }
        }
        event<ShopClosed>("shop-closed")
    }

    @Test
    fun `reads back what it wrote`() {
        for (event in listOf(PricePaid(BigDecimal("1.10"), "USD", LocalDate.of(2026, 1, 31)), ShopClosed)) {
            assertThat(types.deserialize(types.serialize(event))).isEqualTo(event)
        }
        assertThat(types.serialize(ShopClosed)).isEqualTo(SerializedEvent("shop-closed", 1, "{}"))
    }

    @Test
    fun `upcasts step by step from any old version`() {
        val expected = PricePaid(BigDecimal("5"), "EUR")

        assertThat(types.deserialize(SerializedEvent("price-paid", 1, """{"price":5}"""))).isEqualTo(expected)
        assertThat(types.deserialize(SerializedEvent("price-paid", 2, """{"price":5,"currency":"EUR"}""")))
            .isEqualTo(expected)
    }

    @Test
    fun `reads events stored under a former name`() {
        assertThat(types.deserialize(SerializedEvent("paid", 1, """{"price":5}""")))
            .isEqualTo(PricePaid(BigDecimal("5"), "EUR"))
    }

    @Test
    fun `ignores fields it does not know`() {
        assertThat(types.deserialize(SerializedEvent("price-paid", 3, """{"amount":5,"currency":"EUR","note":"x"}""")))
            .isEqualTo(PricePaid(BigDecimal("5"), "EUR"))
    }

    @Test
    fun `refuses what it cannot understand`() {
        assertThatThrownBy { types.serialize("text") }.hasMessageContaining("not registered")
        assertThatThrownBy { types.deserialize(SerializedEvent("unknown", 1, "{}")) }.hasMessageContaining("not registered")
        assertThatThrownBy { types.deserialize(SerializedEvent("shop-closed", 2, "{}")) }
            .hasMessageContaining("only knows version 1")
    }

    @Test
    fun `finds mistakes in the registration`() {
        assertThatThrownBy { eventTypes { event<PricePaid>("price-paid", schemaVersion = 3) { upcast(1) { it } } } }
            .hasMessageContaining("needs upcasters")
        assertThatThrownBy { types + eventTypes { event<String>("paid") } }.hasMessageContaining("more than once")
        assertThatThrownBy { eventTypes { event<ShopClosed>("a"); event<ShopClosed>("b") } }
            .hasMessageContaining("more than once")
    }
}
