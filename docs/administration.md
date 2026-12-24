# Administration interface

An optional web page for looking into the event store and for operating projections:

- **Aggregates**: search by type, id and creation date; see the state after any version, compare two versions, and read all
  events, newest first.
- **Events**: search by type, aggregate, version, date, event id or correlation id, and follow what an event has caused.
  Events in an old format are shown as stored and as the application sees them.
- **Projections**: queue, age of the oldest work, and failures with their errors. Start, pause, retry, skip, replay, make
  live, hand over and retire.
- **Migrations**: progress of a move to a new store, and the switch to it.
- **Log**: who did what.

## Set up

Nothing is served without the dependency *and* the property:

```kotlin
implementation("io.github.spojowa:simple-es-admin:<version>")
```

```yaml
simple-es.admin.enabled: true
```

It is then available under `/simple-es` of the application, and needs Spring Security. Give your users one of these roles:

| Role | May |
|---|---|
| `SIMPLE_ES_VIEWER` | See everything, **including the content of all events** |
| `SIMPLE_ES_ADMIN` | Also change things |

The interface checks the roles itself, whatever the security rules of the application say. Add a rule for the path anyway, so
that Spring Security returns to the page after the login:

```kotlin
http.authorizeHttpRequests {
    it.requestMatchers("/simple-es/**").authenticated()
    // ...
}
```

| Property | Default | |
|---|---|---|
| `simple-es.admin.enabled` | `false` | Serve the interface |
| `simple-es.admin.path` | `/simple-es` | Where |
| `simple-es.admin.viewer-role`, `simple-es.admin.admin-role` | see above | Use roles you already have |
| `simple-es.admin.unsecured` | `false` | For development without Spring Security: read-only, and only for requests from the same machine |

It works with Spring MVC. An application with WebFlux can use the [Actuator endpoint](configuration.md#actuator-endpoint).

## What the application contributes

Beans decide what can be shown and done. There is no way to define a projection or a migration in the interface, because
both are code.

- An `AggregateRepository` for each aggregate type, to show its state.
- A `PersonalDataEraser`, to offer erasing personal data. See [the runbook](runbooks.md#erase-personal-data).
- A `StoreMigration`, to show it and to switch over. Its `replication` has to be a bean, too.
- `ProjectionOptions(startPaused = true)`, for a projection or replication that an administrator should start.

## Good to know

- Searches are cancelled after 10 seconds. Combinations of filters that match few events in a very large store may need an
  additional date or id.
- State is computed by the version of the application that serves the page.
- Results of actions appear in the log even if they were refused. Looking at events is not logged.
