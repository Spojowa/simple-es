package io.simplees.examples.rollout

import io.simplees.examples.support.await
import io.simplees.examples.support.withPostgres

fun main() = withPostgres { dataSource ->
    val shop = Shop(dataSource)
    fun status() = shop.projections.statuses().forEach {
        println("    ${it.id}: ${it.state}, pending ${it.pendingTasks}, failed ${it.failedStreams}")
    }

    println("Release 1")
    val listV1 = OrderListV1(shop.jdbc)
    val mailV1 = ConfirmationMail(1, "Thanks,", shop.outbox)
    shop.release(listV1, mailV1).use {
        shop.place("Ada")
        shop.place("Bob", country = "") // An old mistake in the data.
        await("release 1 is idle", shop::idle)
        println("  orders: ${shop.orderList.all()}")
        println("  mails:  ${shop.outbox}")
    }

    println("\nThe application is down, but an import still writes an order")
    shop.place("Cleo")

    println("\nRelease 2 has new versions of both projections and catches up")
    val listV2 = OrderListV2(shop.jdbc)
    val mailV2 = ConfirmationMail(2, "Thank you very much,", shop.outbox)
    shop.release(listV1, mailV1, listV2, mailV2).use {
        await("release 2 is idle") { shop.projections.status(mailV2.id) != null && shop.idle() }
        status()
        println("  The new list failed for Bob's order, so it was not put into use")
        println("  orders: ${shop.orderList.all()}")

        println("\n  The bug is fixed and failed orders are tried again")
        listV2.acceptsEmptyCountry = true
        shop.projections.retryFailed(listV2.id)
        await("the new list is live") { shop.projections.liveVersion("order-list") == 2 }
        println("  orders: ${shop.orderList.all()}")

        println("\n  Going back to version 1 and forward again takes one call each")
        shop.projections.promote(listV1.id)
        println("  orders: ${shop.orderList.all()}")
        shop.projections.promote(listV2.id)

        println("\n  Mails are handed over at a marker, so nobody gets a second one")
        shop.projections.handover(mailV2.id)
        shop.place("Dora")
        await("release 2 is idle", shop::idle)
        println("  mails:  ${shop.outbox}")

        println("\n  Once nobody needs version 1 any more it is retired")
        shop.projections.retire(listV1.id)
        shop.projections.retire(mailV1.id)
        status()
    }
}
