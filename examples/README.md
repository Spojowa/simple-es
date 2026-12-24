# Examples

Small applications that use simple-es. Each has its own README, a `main` to run, and tests.

| Example | Shows | Needs Docker |
|---|---|---|
| [in-memory](in-memory) | Aggregates, a process manager, a read model, and how to test them | no |
| [spring-boot-postgres](spring-boot-postgres) | A REST application on PostgreSQL: transfers, read model in SQL, history | yes |
| [projection-rollout](projection-rollout) | New projection versions, going back, failures, side effects that must not repeat | yes |
| [event-versioning](event-versioning) | Changing event formats: upcasting, renaming, replacing whole streams | yes |
| [store-migration](store-migration) | Moving to a new event store while the application is in use | yes |

Start with `in-memory`; the others build on the same ideas.

## Running

You need a JDK 27, and Docker for all but the first. Run everything from the root of the repository:

```bash
./gradlew :examples:in-memory:run
```

```bash
./gradlew :examples:in-memory:test
```

The console examples start a throwaway PostgreSQL by themselves and remove it when they finish.

## In IntelliJ IDEA

Open the root of the repository, not one of the examples. They are part of the same Gradle build, so they are imported
together with the library. "Link Gradle Project" is not needed, and does not work for a single example.

## Which library version is used

The examples use the library's sources from this repository, so a change to the library is picked up by the next run and
nothing has to be published. In your own project, depend on `io.github.spojowa:simple-es-spring-boot-starter`, or on
`simple-es-core` alone, with a version.
