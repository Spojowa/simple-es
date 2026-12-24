# simple-es

Event sourcing for Kotlin and Spring, stored in PostgreSQL.

| Module | Contents |
|---|---|
| `simple-es-core` | Aggregates, process managers, projections, event versioning, and an in-memory store for tests. No Spring. |
| `simple-es-postgres` | The PostgreSQL store, built on Spring JDBC, with its schema managed by Liquibase. |
| `simple-es-spring-boot-starter` | Auto-configuration for Spring Boot 4, with metrics and an Actuator endpoint. |
| `simple-es-admin` | Optional web interface for administrators. |
| `simple-es-test` | Helpers for testing aggregates and event schemas. |

Needs Java 17 or later. Tested with PostgreSQL 15, 18 and 19.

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

Commands join a surrounding `@Transactional`. If another writer changed the aggregate first, `handle` throws
`ConcurrencyException` and stores nothing; pass `attempts = 3` to decide again on the new state instead.

## Guide

| | |
|---|---|
| [Aggregates and commands](docs/aggregates.md) | Writing aggregates, concurrency, repeated requests, snapshots |
| [Projections and processes](docs/projections.md) | Read models, side effects, process managers |
| [Changing events](docs/changing-events.md) | Schema versions, retired events, rewriting history, moving to a new store |
| [Testing](docs/testing.md) | Aggregates, projections and event schemas |
| [Configuration](docs/configuration.md) | Properties, use without Spring Boot, metrics, the Actuator endpoint |
| [Administration interface](docs/administration.md) | An optional web page for events, projections and migrations |
| [Runbooks](docs/runbooks.md) | Failed projections, deployments, erasing personal data, database upgrades |

See the [changelog](CHANGELOG.md) for what may change between versions.

## Building

```bash
./gradlew build
```

Needs a JDK 27, Node.js 22 or newer for the administration interface, and a running Docker for Testcontainers. The published library still runs on Java 17. `./gradlew publishToMavenLocal` makes the library available to
other local projects.

To run the tests on another version of PostgreSQL, add for example `-PpostgresVersion=18`.

Races are tested without relying on luck. [Interleaving.kt](simple-es-postgres/src/test/kotlin/io/simplees/postgres/Interleaving.kt)
wraps the `DataSource` and stops one operation before each of its SQL statements in turn while a second one runs, then
checks what must hold whoever wins.
