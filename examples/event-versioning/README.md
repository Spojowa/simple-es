# Event versioning: customers

The second release of an application has to live with events written by the first.

```bash
./gradlew :examples:event-versioning:run
```

```bash
./gradlew :examples:event-versioning:test
```

The output prints the rows of the event table before and after each step.

## 1. Upcasting

The first release stored `"address": "Main St 1, London"`. The second wants street and city, and calls the first event
`customer-registered` instead of `customer-created`. Neither needs a change in the database: the old JSON is converted
whenever it is read, and the old name is kept as an alias. This is enough for most changes.

## 2. Replacing streams

`ProfileUpdated` turned out to be a bad event. It says that something changed, not what happened, so nobody can tell how
often a customer has moved. It should have been `CustomerRenamed` and `CustomerMoved`.

An upcaster cannot help, because one event has to become two. `splitProfileUpdates` therefore goes through all customers
and replaces their streams. Afterwards:

- the state of every customer is the same as before,
- the projection that counts moves has replayed the changed customers and is now right,
- the original events are in the table `es_event_archive`.

It can run while the application is in use, and can be repeated after an interruption.

## What to look at

- [Before.kt](src/main/kotlin/io/simplees/examples/versioning/Before.kt) and
  [After.kt](src/main/kotlin/io/simplees/examples/versioning/After.kt): the two releases.
- [EventVersioningTest.kt](src/test/kotlin/io/simplees/examples/versioning/EventVersioningTest.kt): the first test keeps
  old JSON as text. Have one like it in every project, or a later change can break old events unnoticed.
