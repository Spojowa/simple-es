# Runbooks

Actions are methods of `ProjectionStore`. They are also available in the
[administration interface](administration.md) and through the [Actuator endpoint](configuration.md#actuator-endpoint). The SQL assumes the default table prefix `es_`.

## A projection has failed

1. Look at the failures and their errors: `failures(id)`.
2. Was the cause temporary? Call `retryFailed(id)`, or `retry(id, stream)` for one aggregate. Aggregates that are not parked
   are retried on their own.
3. Is the handler wrong? Deploy the correction, then retry. If it has already written wrong data, use `replay(id, stream)` or
   `replayAll(id)`. With `HANDOVER` that is not possible; correct the consequences by hand.
4. Is it a single event that can never be handled? `skip(id, stream, toVersion)` gives up on the events up to that version.
   The projection never sees them, so check what is missing now.

## A projection falls behind

`simple.es.projection.oldest.pending.age` keeps growing.

1. Is it running at all? Look for `paused`, and for instances with `simple-es.projections.enabled=false`.
2. Is it part of any deployed application? One that was removed from the code but not retired still collects work, and the
   log warns about it at startup. `retire` it.
3. Does the log say "leaves … to a newer instance"? Then no running instance knows the event. Deploy one that does, or
   [retire the event type](changing-events.md).
4. Is the handler slow? See `simple.es.projection.handle`. Increase the `concurrency` of the projection and
   `simple-es.projections.max-concurrency`, and check that the connection pool is large enough for both.

## Roll out a new version of a read model

1. Add the new version next to the old one, with tables of its own, and deploy. It becomes live when it has caught up.
2. Something is wrong? `promote` the old version, which has been kept up to date.
3. All is well? `retire` the old version, and remove it from the code with the next deployment.

A version is not promoted while one of its aggregates fails. Set `autoPromote = false` to decide yourself when to switch.

## Roll out a new version of a process manager

1. Deploy the new version next to the old one. It waits.
2. Call `handover` with the new version. Earlier events belong to the old one and later ones to the new one. The old one
   finishes its work.
3. Once the old one has no pending or failed work, `retire` it and remove it from the code.

## Move to a new store

1. Register `StoreMigration.replication` as a projection on the old store, let the application use a
   `SwitchableEventStore`, and deploy.
2. Wait until the replication and the read models on the new store have caught up.
3. Call `cutOver()`. Writes fail with `StoreSealedException` for a moment. If it cannot finish in time, the old store is
   opened again and you can repeat it.

### How long it takes

Up to 100 aggregates are copied in one transaction, adapting to the speed of the database. On a laptop with PostgreSQL in
Docker and 10 small events per aggregate, that copied 5,000 aggregates per second with the default `concurrency` of 2, and
10,000 with up to 1000 per transaction and a concurrency of 8. Measure with your own data: larger events, more indexes and a
remote database are slower.

```kotlin
StoreMigration("v2", old, oldProjections, new, ProjectionOptions(maxStreamsPerTransaction = 1000, concurrency = 8))
```

Each worker uses a connection, and one more if the new store is in another database. Raise
`simple-es.projections.max-concurrency` as well. The application competes for the same database, so start low and watch the
response times. `pause` stops the copying at any time, and `resume` continues where it was.

### Aborting

To abort before step 3, retire the replication and delete the new tables. **After step 3 there is no way back**, because
new events exist only in the new store. Take a backup first, and keep the old tables until you are sure.

## Erase personal data

```kotlin
PersonalDataEraser(store) { event -> if (event is AccountOpened) event.copy(owner = "erased") else event }
    .erase(accounts.streamId(id))
```

This rewrites the events, the copies that process managers keep and the archive, and lets read models replay the
aggregate. It fails without changing anything while a projection with side effects has work left for the aggregate; try
again later.

Not covered: metadata, logs, backups, and other systems that projections have informed. After restoring a backup, erase
again.

## Back up and restore

Use a consistent backup of the whole database, such as `pg_dump` or continuous archiving. Events, progress and read models
in the same database fit together after a restore.

Systems outside the database have then seen events that no longer exist, and will get some again. Read models elsewhere:
`replayAll`. Side effects are repeated for events after the backup, so receivers should recognise the event id.

## Upgrade PostgreSQL

`pg_upgrade` and dump and restore need no special steps.

**Logical replication does not carry over sequences** before PostgreSQL 19. Without this step, new events get positions that
are already taken, and handovers go wrong. Run it on the new database after replication has stopped and before the
application starts:

<!-- PostgresUpgradeTest runs this block. -->
```sql
SELECT setval('es_position_seq', 1 + GREATEST(
    (SELECT max(position) FROM es_event),
    (SELECT max(position) FROM es_event_archive),
    (SELECT max(GREATEST(start_position, end_position)) FROM es_projection),
    1));
SELECT setval(pg_get_serial_sequence('es_projection', 'projection_id'),
    1 + COALESCE((SELECT max(projection_id) FROM es_projection), 1));
SELECT setval(pg_get_serial_sequence('es_projection_queue', 'task_id'),
    1 + COALESCE((SELECT max(task_id) FROM es_projection_queue), 1));
```

## Upgrade this library

The tables are updated at startup. Instances of the previous version keep working meanwhile, so rolling deployments are
fine; do not skip versions in one. Adding columns and indexes locks the event table while it runs. With many millions of
events, set `simple-es.migrate=false` and apply the change log in a maintenance window.

## The application hangs at startup with "Waiting for changelog lock"

An instance was killed while it updated the tables. Make sure that no other instance is starting, then:

```sql
UPDATE es_changelog_lock SET locked = false, lockgranted = NULL, lockedby = NULL;
```
