package io.simplees.examples.rollout

import io.simplees.core.AggregateRepository
import io.simplees.core.projection.Projection
import io.simplees.core.projection.ProjectionRunner
import io.simplees.core.projection.ProjectionState
import io.simplees.postgres.PostgresEventStore
import io.simplees.postgres.PostgresProjectionStore
import io.simplees.postgres.PostgresSchema
import org.springframework.jdbc.core.JdbcTemplate
import java.time.Duration
import java.util.UUID
import javax.sql.DataSource

/** The parts of the application that stay the same between releases. */
class Shop(dataSource: DataSource) {
    private val schema = PostgresSchema().also { it.migrate(dataSource) }
    val jdbc = JdbcTemplate(dataSource)
    val store = PostgresEventStore(dataSource, orderEvents, schema)
    val projections = PostgresProjectionStore(dataSource, orderEvents, schema)
    val orders = AggregateRepository(Order, store)
    val orderList = OrderList(jdbc, projections)
    val outbox = newOutbox()

    fun place(customer: String, country: String = "DE"): UUID =
        UUID.randomUUID().also { orders.handle(it, PlaceOrder(customer, country, total = 100)) }

    /** One release of the application, running until it is closed. */
    fun release(vararg active: Projection) =
        ProjectionRunner(store, projections, active.toList(), pollInterval = Duration.ofMillis(200)).also { it.start() }

    /** Whether every projection has handled all it can. Parked orders do not count, nor does a waiting version. */
    fun idle() = projections.statuses()
        .filter { it.state != ProjectionState.STANDBY }
        .all { it.pendingTasks == 0L && it.backfilled }
}
