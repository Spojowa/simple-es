# Changelog

## 0.1.0

First version: event sourcing for Kotlin and Spring, stored in PostgreSQL.

- **Aggregates** as pure functions, with optimistic concurrency, snapshots and commands that are safe to repeat.
- **Projections** that run in the background for each aggregate, with retries, and rebuilds without downtime.
- **Process managers** that react to events with new commands.
- **Changing events:** schema versions, retired events, rewriting history, erasing personal data, and moving to a new store
  while the application runs.
- **Spring Boot starter** with metrics, health and an Actuator endpoint.
- **Administration interface**, optional, to browse events, compare states and manage projections.
- **Test helpers**, and an in-memory store for tests without a database.

Needs Java 17 and, for the starter, Spring Boot 4. Tested with PostgreSQL 15, 18 and 19.

To install it, unzip the attached file into your project and follow the
[README](https://github.com/Spojowa/simple-es#installation).

## Compatibility

Until 1.0, a minor version may change the Kotlin API; this file says how to adapt. These promises hold from the first
release on:

- **Stored events stay readable** by every later version.
- **Tables are upgraded automatically** from any earlier release. Changes keep instances of the previous release working, so
  that rolling deployments are possible.
- Names of metrics, properties and Actuator actions only change in a minor version, not in a patch.

The HTTP API behind the administration interface is internal and can change at any time.
