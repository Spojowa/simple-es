# Spring Boot and PostgreSQL: a bank

A REST application with accounts and transfers between them.

```bash
./gradlew :examples:spring-boot-postgres:bootRun
```

Spring Boot starts the database from [compose.yaml](compose.yaml) and stops it with the application. The data is still
there next time. The port is 8080; set the environment variable `SERVER_PORT` for another one.

```bash
./gradlew :examples:spring-boot-postgres:test
```

## Try it

Open two accounts and note their ids. Amounts are in cents.

```bash
curl -s localhost:8080/accounts -H 'content-type: application/json' -d '{"owner":"Ada"}'
```

```bash
curl -s localhost:8080/accounts -H 'content-type: application/json' -d '{"owner":"Grace"}'
```

Put the ids in place of `ADA` and `GRACE`:

```bash
curl -s localhost:8080/accounts/ADA/deposits -H 'content-type: application/json' -d '{"cents":10000}'
```

```bash
curl -s localhost:8080/transfers -H 'content-type: application/json' -d '{"from":"ADA","to":"GRACE","cents":3000}'
```

| Request | Answer |
|---|---|
| `GET /accounts` | All accounts, from the read model |
| `GET /accounts/{id}` | One account, computed from its events |
| `GET /accounts/{id}?version=2` | The same account after its second event |
| `GET /accounts/{id}/history` | Its events |
| `POST /accounts/{id}/withdrawals` | Refused with status 422 if the balance is too low, or 409 if the account changed meanwhile |
| `GET /transfers/{id}` | Whether the transfer has completed, or why it failed |
| `GET /projections` | State of the projections, including pending and failed work |

A transfer to an id that does not exist fails, and the money goes back to the sender. The sender's history then shows both
the withdrawal and the refund.

## Look inside

Open <http://localhost:8080/simple-es> and sign in as `admin` with the password `admin`, or as `viewer` with `viewer`, who
cannot change anything. There you can:

- open an account, compare its state between versions, and erase its owner's name,
- find the events of one transfer: open any of them and follow *Related events*,
- replay the read model `account-overview@v1`.

To look at the tables instead, run this in the `examples/spring-boot-postgres` directory while the application is running:

```bash
docker compose exec postgres psql -U bank -c 'SELECT version, event_type, payload FROM events.es_event ORDER BY position'
```

Some events appear twice: the process manager keeps the events it has seen in a stream of its own.

And to delete the database, after stopping the application:

```bash
docker compose down -v
```

## What to look at

- [BankApplication.kt](src/main/kotlin/io/simplees/examples/bank/BankApplication.kt) holds all the configuration: the event
  names and one repository per aggregate. The starter creates the event tables and runs the projections.
- [Transfer.kt](src/main/kotlin/io/simplees/examples/bank/Transfer.kt) has the process manager that moves the money and
  refunds it when needed.
- [AccountOverview.kt](src/main/kotlin/io/simplees/examples/bank/AccountOverview.kt) is the read model, an ordinary table
  updated in the same transaction as the projection's progress.
- [Administration.kt](src/main/kotlin/io/simplees/examples/bank/Administration.kt) sets up the logins and what erasing an
  account means.
- [application.yaml](src/main/resources/application.yaml) puts the event tables into a schema of their own.
