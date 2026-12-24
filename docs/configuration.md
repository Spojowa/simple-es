# Configuration

| Property | Default | |
|---|---|---|
| `simple-es.schema` | connection default | Database schema |
| `simple-es.table-prefix` | `es_` | Start of every table name |
| `simple-es.migrate` | `true` | Create and update the tables at startup; if not, only check them |
| `simple-es.event-type-check` | `warn` | When the database holds events the application cannot read: `off`, `warn` or `fail` |
| `simple-es.projections.enabled` | `true` | Process projections in this instance |
| `simple-es.projections.poll-interval` | `5s` | How often to look for missed work and retries |
| `simple-es.projections.max-concurrency` | `4` | Streams processed at once, each using one connection |
| `simple-es.metrics.interval` | `15s` | How often the state of the projections is measured |

The properties of the web interface are described [there](administration.md#set-up).

The application contributes beans: one or more `EventTypes`, an `AggregateRepository` per aggregate, and any `Projection`
and `ProcessManager`. Every bean of the library can be replaced by one of your own.

Without Spring Boot, call `PostgresSchema(schema, prefix).migrate(dataSource)` and create `PostgresEventStore`,
`PostgresProjectionStore` and `ProjectionRunner` yourself. To create the tables from your own change log, include
`db/changelog/simple-es/changelog.sql` and set the parameters described at its top.

## Metrics

Available when the application has Spring Boot Actuator.

| Metric | Tags | |
|---|---|---|
| `simple.es.projection.oldest.pending.age` | projection, version | Seconds the oldest queued work has been waiting |
| `simple.es.projection.pending` | projection, version | Queued work |
| `simple.es.projection.failed` | projection, version | Aggregates whose last attempt failed |
| `simple.es.projection.handle` | projection, version | Time spent on a batch of events |
| `simple.es.projection.events` | projection, version | Events handled |
| `simple.es.projection.failures` | projection, version | Failed attempts |
| `simple.es.append` | aggregate | Time to store events |
| `simple.es.events.appended` | aggregate | Events stored |
| `simple.es.conflicts` | aggregate | Writes refused with `ConcurrencyException` |

The first three describe the database, so every instance reports the same values; use their maximum. Good alerts are an
oldest pending age of several minutes and any failed aggregate that does not go away.

The health indicator lists failed projections but stays `UP`, because restarting the application would not help.

## Actuator endpoint

Expose `simplees` with `management.endpoints.web.exposure.include` and protect it like the other endpoints.

```bash
curl localhost:8080/actuator/simplees
```

```bash
curl localhost:8080/actuator/simplees/balances@v1
```

```bash
curl localhost:8080/actuator/simplees/balances@v1 -H 'content-type: application/json' -d '{"action":"retry"}'
```

The first lists projections, the second the failures of one of them. Actions are `pause`, `resume`, `promote`,
`handover`, `retire`, `retry`, `replay` and `skip`. Add `"stream":"account/<id>"` to retry or replay one aggregate; `skip`
also needs `"toVersion"`.
