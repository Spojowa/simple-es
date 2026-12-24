package io.simplees.examples.rollout

import io.simplees.core.projection.ProjectionState
import io.simplees.examples.support.await
import io.simplees.examples.support.withPostgres
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class ProjectionRolloutTest {
    @Test
    fun `a new read model goes live only when it is complete`(): Unit = withPostgres { dataSource ->
        val shop = Shop(dataSource)
        val v1 = OrderListV1(shop.jdbc)
        val v2 = OrderListV2(shop.jdbc)
        shop.place("Ada")
        shop.place("Bob", country = "")
        shop.release(v1).use { await("the first release is idle") { shop.orderList.all().size == 2 } }

        shop.release(v1, v2).use {
            await("Bob's order is parked") { shop.projections.status(v2.id).let { it != null && it.failedStreams == 1L && it.pendingTasks == 0L } }
            assertThat(shop.orderList.all()).containsExactly("Ada", "Bob")

            v2.acceptsEmptyCountry = true
            shop.projections.retryFailed(v2.id)
            await("version 2 is live") { shop.projections.liveVersion("order-list") == 2 }
            assertThat(shop.orderList.all()).containsExactly("Ada (DE)", "Bob (unknown)")
            assertThat(shop.projections.status(v1.id)!!.state).isEqualTo(ProjectionState.SUPERSEDED)
        }
    }

    @Test
    fun `every order is confirmed by exactly one mail`(): Unit = withPostgres { dataSource ->
        val shop = Shop(dataSource)
        val v1 = ConfirmationMail(1, "old", shop.outbox)
        val v2 = ConfirmationMail(2, "new", shop.outbox)
        shop.release(v1, v2).use {
            await("both are registered") { shop.projections.status(v2.id) != null }
            repeat(20) { shop.place("customer-$it") }
            shop.projections.handover(v2.id)
            repeat(20) { shop.place("customer-${it + 20}") }
            await("all mails are sent") { shop.outbox.size >= 40 && shop.idle() }
        }

        assertThat(shop.outbox).containsExactlyInAnyOrderElementsOf(
            List(40) { "${if (it < 20) "old" else "new"} customer-$it" },
        )
    }
}
