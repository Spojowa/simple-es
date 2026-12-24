# Projection rollout: a web shop

Two releases of an application, one after the other, on the same database.

```bash
./gradlew :examples:projection-rollout:run
```

```bash
./gradlew :examples:projection-rollout:test
```

## What happens

1. Release 1 runs a list of orders and a confirmation mail.
2. While it is down, an order is written. The next start catches up with it.
3. Release 2 brings a new order list that also has the country. It is filled from the first event on while version 1 keeps
   answering queries. It fails for one order, so it is **not** put into use. The warning in the output is that failure.
4. The bug is fixed, the failed order is tried again, and version 2 goes live by itself.
5. One call goes back to version 1, another forward again. This works because version 1 is still kept up to date.
6. The mails are handed over at a marker: version 1 has sent those for all earlier orders, version 2 sends the later ones,
   and nobody receives two.
7. The old versions are retired.

## What to look at

[Projections.kt](src/main/kotlin/io/simplees/examples/rollout/Projections.kt) has both kinds side by side. `OrderListV2` uses
the default `Rollout.REBUILD`, meant for read models. `ConfirmationMail` uses `Rollout.HANDOVER`, meant for effects that
must not happen again. `OrderList` shows how queries choose the live version.

Adding to the outbox stands for calling a mail server. Such calls are not part of the database transaction, so if the
application crashes between the call and the commit, the call is made again. Give it an idempotency key if that matters.
