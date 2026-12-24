# Projections and processes

A projection turns events into something else: a table to query, a search index, an e-mail. It runs in the background,
usually within milliseconds after the commit.

```kotlin
class Balances(private val jdbc: JdbcTemplate) : AggregateProjection<AccountEvent>(Account, "balances", version = 1) {
    override fun project(id: UUID, events: List<RecordedEvent<AccountEvent>>) { /* update the table */ }
    override fun reset(id: UUID) { /* delete the rows of this account */ }
}
```

With Spring Boot a bean is enough. Implement `Projection` directly to handle several aggregate types.

## What you can rely on

- Progress is tracked per aggregate. Events of one aggregate arrive in order and never concurrently.
- There is **no order between aggregates**. Do not rely on an account being projected before a transfer that mentions it.
- `project` runs in the transaction that records progress. Changes to the same database happen exactly once. Anything
  else, such as a remote call, happens at least once.
- A failing aggregate is retried with growing delays and then parked. Others carry on. See
  [the runbook](runbooks.md#a-projection-has-failed).

`ProjectionOptions` sets batch size, concurrency, retries and the rollout.

## New versions

Never edit a projection whose results would change. Add a second one with a higher version; both run side by side.
`Rollout` decides how the new one takes over:

| | `REBUILD` (default) | `HANDOVER` |
|---|---|---|
| For | Read models | Side effects that must not be repeated |
| New version starts with | All events | Events after the handover |
| Takes over | On its own once it has caught up, or with `promote` | When you call `handover` |
| Undo | `promote` the old version | Hand over to another new version |
| Replay | Yes | No |

Use tables of their own for each version, and ask which one to read:

```kotlin
val table = "balances_v${projectionStore.liveVersion("balances")}"
```

A corrected handler that leaves the tables as they are does not need a new version:
`ProjectionStore.replayAll` handles everything again in place. Readers then see each aggregate change when it is its turn.

## Process managers

A process manager reacts to events of several aggregates with commands. It has a stream of its own, and the events it has
seen and the commands it sends are stored in one transaction. See `TransferProcess` in the
[bank example](../examples/spring-boot-postgres/src/main/kotlin/io/simplees/examples/bank/Transfer.kt).

When an aggregate refuses a command, `onRejected` decides what to do instead. Without it, the refusal is an error and is
retried. Conflicts with other writers are retried in any case.
