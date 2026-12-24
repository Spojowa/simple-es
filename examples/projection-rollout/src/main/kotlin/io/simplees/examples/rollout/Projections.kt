package io.simplees.examples.rollout

import io.simplees.core.RecordedEvent
import io.simplees.core.projection.AggregateProjection
import io.simplees.core.projection.ProjectionOptions
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.projection.Rollout
import org.springframework.jdbc.core.JdbcTemplate
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList

/** Read model of the first release. */
class OrderListV1(private val jdbc: JdbcTemplate) : AggregateProjection<OrderEvent>(Order, "order-list", version = 1) {
    init {
        jdbc.execute("CREATE TABLE IF NOT EXISTS order_list_v1 (id UUID PRIMARY KEY, customer TEXT, shipped BOOLEAN)")
    }

    override fun project(id: UUID, events: List<RecordedEvent<OrderEvent>>) = events.forEach {
        when (val event = it.event) {
            is OrderPlaced -> jdbc.update("INSERT INTO order_list_v1 VALUES (?, ?, FALSE)", id, event.customer)
            is OrderShipped -> jdbc.update("UPDATE order_list_v1 SET shipped = TRUE WHERE id = ?", id)
        }
    }

    override fun reset(id: UUID) {
        jdbc.update("DELETE FROM order_list_v1 WHERE id = ?", id)
    }
}

/** Adds the country. It has its own table, which is filled from the first event on. */
class OrderListV2(
    private val jdbc: JdbcTemplate,
    options: ProjectionOptions = ProjectionOptions(maxAttempts = 2, initialBackoff = Duration.ofMillis(10)),
) : AggregateProjection<OrderEvent>(Order, "order-list", version = 2, options) {
    /** The bug in this example: the first build of this version cannot cope with an empty country. */
    @Volatile
    var acceptsEmptyCountry = false

    init {
        jdbc.execute(
            "CREATE TABLE IF NOT EXISTS order_list_v2 (id UUID PRIMARY KEY, customer TEXT, country TEXT, shipped BOOLEAN)",
        )
    }

    override fun project(id: UUID, events: List<RecordedEvent<OrderEvent>>) = events.forEach {
        when (val event = it.event) {
            is OrderPlaced -> {
                check(acceptsEmptyCountry || event.country.isNotEmpty()) { "Order without a country" }
                val country = event.country.ifEmpty { "unknown" }
                jdbc.update("INSERT INTO order_list_v2 VALUES (?, ?, ?, FALSE)", id, event.customer, country)
            }
            is OrderShipped -> jdbc.update("UPDATE order_list_v2 SET shipped = TRUE WHERE id = ?", id)
        }
    }

    override fun reset(id: UUID) {
        jdbc.update("DELETE FROM order_list_v2 WHERE id = ?", id)
    }
}

/** Reads from whichever version is live, so that switching and going back need no deployment. */
class OrderList(private val jdbc: JdbcTemplate, private val projections: ProjectionStore) {
    fun all(): List<String> = when (val version = projections.liveVersion("order-list")) {
        1 -> jdbc.query("SELECT * FROM order_list_v1 ORDER BY customer") { rs, _ -> rs.getString("customer") }
        2 -> jdbc.query("SELECT * FROM order_list_v2 ORDER BY customer") { rs, _ ->
            "${rs.getString("customer")} (${rs.getString("country")})"
        }
        else -> error("No reader for version $version of the order list")
    }
}

/** Sends mails, which must never be repeated for old orders. Hence [Rollout.HANDOVER]. */
class ConfirmationMail(version: Int, private val text: String, private val outbox: MutableList<String>) :
    AggregateProjection<OrderEvent>(Order, "confirmation-mail", version, ProjectionOptions(Rollout.HANDOVER)) {

    override fun project(id: UUID, events: List<RecordedEvent<OrderEvent>>) {
        events.map { it.event }.filterIsInstance<OrderPlaced>().forEach { outbox += "$text ${it.customer}" }
    }

    override fun reset(id: UUID) = error("Never called for this rollout")
}

fun newOutbox(): MutableList<String> = CopyOnWriteArrayList()
