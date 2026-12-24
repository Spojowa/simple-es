# Store migration: parcel tracking

An application moves to a new event store while four threads keep using it.

```bash
./gradlew :examples:store-migration:run
```

```bash
./gradlew :examples:store-migration:test
```

An earlier release wrote the location of every parcel every few minutes. Those events are useless and fill the store, so
the new store does not get them.

## What happens

1. `StoreMigration` copies all parcels in the background and follows new events, leaving out the location pings.
2. `cutOver()` closes the old store for writing, copies the last events and marks it as migrated.
3. The `SwitchableEventStore` in the application notices and uses the new store from then on, without a restart.

At the end the example compares the scans made with those in the new store; none may be missing. It also prints how many
writes had to be repeated. They hit the short moment in which neither store accepts writes and received a
`StoreSealedException`.

## What to look at

- `withoutPings` in [Parcel.kt](src/main/kotlin/io/simplees/examples/migration/Parcel.kt) is the transformation. It can also
  change events or split them.
- [MigrationScenario.kt](src/main/kotlin/io/simplees/examples/migration/MigrationScenario.kt) has the setup, the switch, and
  how a writer handles the closed store.

Both stores are in one database here, with different table prefixes. They can also be in two databases.

## Before doing this for real

- Run your read models on the new store before switching, so they are ready. Process managers there ignore copied events
  and only start with new ones.
- Process managers on the old store must be finished; `cutOver` waits for that and gives up after its timeout, leaving the
  old store in use.
- There is no way back once the switch is complete, because the old store no longer receives events.
