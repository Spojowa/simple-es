# Aggregates and commands

An aggregate is two pure functions. `decide` checks a command against the current state and returns events. `evolve`
applies one event to the state. Neither performs I/O.

```kotlin
object Account : Aggregate<AccountCommand, AccountState, AccountEvent> {
    override val name = "account" // Stored with every stream. Never change it.
    override val initialState = AccountState()

    override fun decide(command: AccountCommand, state: AccountState) = when (command) {
        is Withdraw -> {
            requireRule(state.balance >= command.amount) { "Insufficient funds" }
            listOf(MoneyWithdrawn(command.amount))
        }
        // ...
    }

    override fun evolve(state: AccountState, event: AccountEvent) = when (event) {
        is MoneyWithdrawn -> state.copy(balance = state.balance - event.amount)
        // ...
    }
}
```

`requireRule` throws `CommandRejectedException`. Extend that class to give rejections a type.

Rules belong in `decide` only. `evolve` must accept every event that was ever stored, even if today's rules would not
allow it.

## Executing commands

```kotlin
val accounts = AggregateRepository(Account, store)

accounts.handle(id, Withdraw(100))
accounts.load(id).state.balance
accounts.loadAt(id, version = 5).state.balance
```

Commands join a surrounding `@Transactional`.

## Concurrent changes

Concurrency is optimistic. Events are stored only if the aggregate is still at the revision the decision was based on.
Otherwise nothing is stored and `handle` throws `ConcurrencyException`. What happens then is up to the caller:

| Situation | Call |
|---|---|
| The user has to decide again | `handle(id, command)`, and report the conflict |
| The command is right whatever happened, such as a deposit | `handle(id, command, attempts = 3)` |
| The user must have seen the latest state, for example in a form | `handle(id, command, expected = revisionTheUserSaw)` |

### Several aggregates

For many unrelated aggregates, execute each command in its own transaction, which is what happens without a surrounding
one. They cannot get in each other's way then.

If all or nothing must be stored, put them in one transaction and **sort them by id**, in every place that does so:

```kotlin
store.transaction {
    changes.sortedBy { it.id }.forEach { accounts.handle(it.id, it.command, attempts = 3) }
}
```

Transactions that change the same aggregates in different orders can deadlock. PostgreSQL then cancels one of them, and
Spring throws `PessimisticLockingFailureException`. `attempts` does not help, because the whole transaction is lost and
has to be repeated by whoever started it. Keep such transactions short, since the aggregates stay locked until the end.

## Repeated requests

A client that gets no answer sends its request again, and the first one may have succeeded. Give the request an id and
the command is stored once:

```kotlin
accounts.handle(id, Deposit(100), commandId = request.getHeader("Idempotency-Key"))
```

A repetition returns the current state. The id is only compared within the aggregate. A command that leads to no events
leaves no trace, so it is decided again.

## Metadata

Pass anything that is not part of the event itself, such as the user, as metadata:

```kotlin
accounts.handle(id, command, metadata = mapOf("user" to userName, EventMetadata.CORRELATION_ID to requestId))
```

Process managers copy the correlation id to everything they cause, and record the event they reacted to under
`EventMetadata.CAUSATION_ID`.

## Uniqueness across aggregates

An aggregate cannot see others, so it cannot tell whether an e-mail address is taken. Use a table with a unique
constraint, written in the same transaction:

```kotlin
@Transactional
fun register(command: Register) {
    jdbc.update("INSERT INTO email_address (address) VALUES (?)", command.email) // Fails if it is taken.
    users.handle(command.id, command)
}
```

## Snapshots

Loading reads all events of an aggregate, which is fast up to several hundred. Beyond that, store the state now and then:

```kotlin
AggregateRepository(Account, store, Snapshotting.every(100, schemaVersion = 1))
```

Increase `schemaVersion` whenever the state class or `evolve` changes. Snapshots are only a cache: old and unreadable ones
are ignored and the state is computed from events.
