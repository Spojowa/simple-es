# simple-es

Event sourcing for Kotlin and Spring, stored in PostgreSQL.

| Module | Contents |
|---|---|
| `simple-es-core` | Aggregates, process managers, projections, event versioning, and an in-memory store for tests. No Spring. |
| `simple-es-postgres` | The PostgreSQL store, built on Spring JDBC, with its schema managed by Liquibase. |
| `simple-es-spring-boot-starter` | Auto-configuration for Spring Boot 4. |

Needs Java 17 or later. Tested with PostgreSQL 15.

[examples](examples) holds small applications to run, including projection rollouts and event migrations.

## Getting started

An aggregate is two pure functions: `decide` turns a command into events, `evolve` applies an event to the state.

```kotlin
sealed interface AccountCommand
data class OpenAccount(val owner: String) : AccountCommand
data class Withdraw(val amount: Long) : AccountCommand

sealed interface AccountEvent
data class AccountOpened(val owner: String) : AccountEvent
data class MoneyWithdrawn(val amount: Long) : AccountEvent

data class AccountState(val owner: String? = null, val balance: Long = 0)

object Account : Aggregate<AccountCommand, AccountState, AccountEvent> {
    override val name = "account"
    override val initialState = AccountState()

    override fun decide(command: AccountCommand, state: AccountState) = when (command) {
        is OpenAccount -> listOf(AccountOpened(command.owner))
        is Withdraw -> {
            requireRule(state.balance >= command.amount) { "Insufficient funds" }
            listOf(MoneyWithdrawn(command.amount))
        }
    }

    override fun evolve(state: AccountState, event: AccountEvent) = when (event) {
        is AccountOpened -> state.copy(owner = event.owner)
        is MoneyWithdrawn -> state.copy(balance = state.balance - event.amount)
    }
}
```

With the starter, the application contributes beans and the rest is configured on its `DataSource`:

```kotlin
@Configuration
class Banking {
    @Bean
    fun events() = eventTypes {
        event<AccountOpened>("account-opened")
        event<MoneyWithdrawn>("money-withdrawn")
    }

    @Bean
    fun accounts(store: EventStore) = AggregateRepository(Account, store, Snapshotting.every(100))
}
```

```kotlin
accounts.handle(id, OpenAccount("Ada"))
val balance = accounts.load(id).state.balance
```

Commands join a surrounding `@Transactional`.

### Concurrent changes

Concurrency is optimistic. A command is stored only if the aggregate is still at the revision the decision was based on.
Otherwise nothing is stored and `handle` throws `ConcurrencyException`. The caller decides what to do then: tell the user,
or have the command decided again on the new state:

```kotlin
accounts.handle(id, Deposit(100), attempts = 3)
```

A transaction that changes several aggregates can also deadlock with another one that changes them in a different order.
PostgreSQL then cancels one of them, which Spring reports as a `PessimisticLockingFailureException`.

| Property | Default | |
|---|---|---|
| `simple-es.schema` | connection default | Database schema |
| `simple-es.table-prefix` | `es_` | Start of every table name |
| `simple-es.migrate` | `true` | Create and update the tables at startup |
| `simple-es.projections.enabled` | `true` | Process projections in this instance |
| `simple-es.projections.poll-interval` | `5s` | How often to look for missed work and retries |
| `simple-es.projections.max-concurrency` | `4` | Streams processed at once, each using one connection |

Without Spring Boot, call `PostgresSchema(schema, prefix).migrate(dataSource)` and create `PostgresEventStore` and
`PostgresProjectionStore` yourself. To run the migration from your own change log, include
`db/changelog/simple-es/changelog.sql` and set the parameters described at its top.

## Projections

A projection tracks its progress for every aggregate separately. It runs in a coroutine as soon as a commit adds
events. The poll finds whatever that missed: a crash, a retry that is due, or events written by another instance.

```kotlin
class Balances(private val jdbc: JdbcTemplate) : AggregateProjection<AccountEvent>(Account, "balances", version = 1) {
    override fun project(id: UUID, events: List<RecordedEvent<AccountEvent>>) { /* update the table */ }
    override fun reset(id: UUID) { /* delete the rows of this account */ }
}
```

- Events of one aggregate arrive in order and never concurrently. Different aggregates are independent, so there is no
  order between them.
- `project` runs in the transaction that records progress. Changes to the same database therefore happen exactly once;
  anything else, such as a remote call, at least once.
- A failing aggregate is retried with increasing delays and then parked. The others carry on. Parked aggregates are
  tried again on their next event or by `ProjectionStore.retryFailed`.
- `ProjectionStore.statuses()` shows pending and failed work.

### Changing a projection

Add a second bean with a higher version. What happens next depends on its `Rollout`:

**`REBUILD`**, the default, is for read models. The new version replays all events into its own tables while the old one
keeps serving. Once it has caught up it becomes live; ask `ProjectionStore.liveVersion("balances")` which one to read.
The old version stays up to date until you `retire` it, so you can `promote` it again to go back.

**`HANDOVER`** is for side effects that must not be repeated. The first version only sees events from its registration
on. A later version waits until you call `handover`, which reserves a marker position in the event sequence: every
earlier event belongs to the old version and every later one to the new version, even while both are running.

## Process managers

A process manager turns events of several aggregates into commands. It has its own stream of the events it has seen,
and its commands run in the same transaction. See `TransferProcess` in
[Banking.kt](simple-es-core/src/testFixtures/kotlin/io/simplees/samples/Banking.kt) for a money transfer that refunds
the sender when the recipient cannot be credited.

Process managers always use `HANDOVER`.

## Changing events

From the smallest change to the largest:

1. **Upcast.** Stored events stay as they are and old JSON is upgraded when read. Adding an optional field needs nothing.

   ```kotlin
   event<MoneyDeposited>("money-deposited", schemaVersion = 2) {
       upcast(from = 1) { json -> json.put("currency", "EUR") }
   }
   ```

   Old instances cannot read events of a newer version, so deploy the reading side first if both run at once.

2. **Replace a stream.** `EventStore.replaceStream` rewrites the history of one aggregate, for example to merge or split
   events; `EventStore.streams` lists the aggregates to go through. The originals move to an archive table, and read models replay the aggregate.

3. **Move to a new store.** `StoreMigration` copies everything through a transformation into a second store, which can be
   other tables or another database, and keeps following the old one. When the new read models are ready, `cutOver`
   blocks writes briefly, copies the rest, and every instance using a `SwitchableEventStore` moves over.

   During the cut-over writes fail with `StoreSealedException`; retry them. Process managers on the old store have to
   finish first, and `cutOver` waits for that.

## Testing

`InMemoryEventStore` is both the event store and the projection store. `ProjectionRunner.runUntilIdle()` processes
projections on the calling thread, so tests need no waiting:

```kotlin
val store = InMemoryEventStore(events)
val accounts = AggregateRepository(Account, store)
val balances = BalanceProjection()
val runner = ProjectionRunner(store, store, listOf(balances))

accounts.handle(id, OpenAccount("Ada"))
runner.runUntilIdle()
```

It passes the same contract tests as the PostgreSQL store.

Races are tested without relying on luck. [Interleaving.kt](simple-es-postgres/src/test/kotlin/io/simplees/postgres/Interleaving.kt)
wraps the `DataSource` and stops one operation before each of its SQL statements in turn while a second one runs, then
checks what must hold whoever wins.

## Building

```bash
./gradlew build
```

Needs a JDK 27 and a running Docker for Testcontainers. The published library still runs on Java 17. `./gradlew publishToMavenLocal` makes the library available to
other local projects.
