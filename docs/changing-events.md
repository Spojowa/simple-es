# Changing events

Stored events are facts and stay as they are. Prefer the first option in this list that works.

1. **Add an optional field.** Nothing else to do. Give it a default value.

2. **Upcast.** For renamed, split or restructured fields, increase the schema version and upgrade old JSON when it is read:

   ```kotlin
   event<MoneyDeposited>("money-deposited", schemaVersion = 2, aliases = setOf("deposited")) {
       upcast(from = 1) { json -> json.put("currency", "EUR") }
   }
   ```

   Classes can be renamed and moved freely, because only the name in quotes is stored. `aliases` lists former names.

3. **Add a new event** if the meaning changes. Keep handling the old one in `evolve`.

4. **Retire an event** that no longer matters. Aggregates and projections do not see it any more:

   ```kotlin
   eventTypes { retired("newsletter-opened") }
   ```

5. **Replace a stream** to merge, split or correct the events of one aggregate:

   ```kotlin
   store.replaceStream(accounts.streamId(id)) { events ->
       events.filterNot { it.event is Obsolete }.map { it.toNewEvent() }
   }
   ```

   The originals move to an archive table. Read models replay the aggregate; projections with side effects do not.
   To go through all aggregates, take them in pages and put each page in a transaction:

   ```kotlin
   var page = store.streams("account", limit = 100)
   while (page.isNotEmpty()) {
       store.transaction { page.forEach { store.replaceStream(it, ::corrected) } }
       page = store.streams("account", after = page.last().id, limit = 100)
   }
   ```

   Pages are sorted by id, so these transactions cannot block each other. For millions of aggregates, a new store is faster.

6. **Move to a new store** to transform everything, or to change to another database. `StoreMigration` copies all events
   and follows new ones while the application keeps working. See [the runbook](runbooks.md#move-to-a-new-store).

The examples [event-versioning](../examples/event-versioning) and [store-migration](../examples/store-migration) show all of
this running.

## Deploying a changed event

An old instance cannot read events of a newer schema version. While both run at once:

- Projections of old instances leave such events to the new ones.
- Loading an aggregate with such an event fails in old instances.

If that is not acceptable, deploy twice: first a version that can read the new event but still writes the old one, then
the version that writes it.

At startup the application reports events in the database that it cannot read, for example after an event class was
deleted. With `simple-es.event-type-check=fail` it refuses to start. To catch mistakes before that, keep
[samples of all events](testing.md#event-schemas).
