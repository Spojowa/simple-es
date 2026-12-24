# Testing

## Aggregates

Aggregates need no infrastructure. `simple-es-test` adds a short form:

```kotlin
val events = Account.given(AccountOpened("Ada"), MoneyDeposited(100)).on(Withdraw(30))
assertThat(events).containsExactly(MoneyWithdrawn(30))

assertThatThrownBy { Account.given(AccountOpened("Ada")).on(Withdraw(30)) }.hasMessage("Insufficient funds")
```

## Projections and processes

`InMemoryEventStore` is both the event store and the projection store, and passes the same tests as the PostgreSQL one.
`runUntilIdle` processes projections on the calling thread, so there is nothing to wait for:

```kotlin
val store = InMemoryEventStore(events)
val accounts = AggregateRepository(Account, store)
val balances = BalanceProjection()
val runner = ProjectionRunner(store, store, listOf(balances))

accounts.handle(id, OpenAccount("Ada"))
runner.runUntilIdle()
```

It runs one transaction at a time, so it cannot show deadlocks between transactions that change several aggregates.

## Event schemas

This test fails when a change to an event class would make stored events unreadable, or lose part of them:

```kotlin
@Test
fun `stored events stay readable`() {
    EventSamples(Path.of("src/test/resources/events")).verify(
        accountEvents,
        AccountOpened("Ada"), MoneyDeposited(100), MoneyWithdrawn(30), // one of every class
    )
}
```

The first run writes a JSON file for every event; commit them. After an incompatible change, increase the schema version
and add an upcaster. The test then writes a second file and keeps checking the first.
