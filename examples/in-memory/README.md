# In-memory: course enrollment

Students request seats in courses. No database, no Spring, no Docker.

```bash
./gradlew :examples:in-memory:run
```

```bash
./gradlew :examples:in-memory:test
```

## What to look at

- [Student.kt](src/main/kotlin/io/simplees/examples/enrollment/Student.kt) and
  [Course.kt](src/main/kotlin/io/simplees/examples/enrollment/Course.kt) are the aggregates. Each protects its own rule:
  a student takes at most two courses, and a course has a limited number of seats.
- [Enrollment.kt](src/main/kotlin/io/simplees/examples/enrollment/Enrollment.kt) is the process manager between them. It
  reserves a seat for a request, and refuses the request when the course is full.
- [School.kt](src/main/kotlin/io/simplees/examples/enrollment/School.kt) names the events, defines the course catalog as a
  projection, and wires everything together.
- [EnrollmentTest.kt](src/test/kotlin/io/simplees/examples/enrollment/EnrollmentTest.kt) shows the three levels of tests:
  an aggregate alone, a process manager alone, and everything together.

`runUntilIdle()` processes projections on the calling thread, which keeps the example and its tests predictable. An
application calls `start()` once instead, and they run in the background.
