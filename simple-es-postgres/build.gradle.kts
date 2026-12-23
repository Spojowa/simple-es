description = "PostgreSQL event and projection store"

dependencies {
    api(project(":simple-es-core"))
    api("org.springframework:spring-jdbc")
    implementation("org.liquibase:liquibase-core")
    implementation("org.springframework:spring-context") // required by Liquibase's Spring integration
    implementation("org.slf4j:slf4j-api")
    runtimeOnly("org.postgresql:postgresql")

    testFixturesApi("org.testcontainers:testcontainers-postgresql")
    testFixturesApi("com.zaxxer:HikariCP")
    testFixturesImplementation("org.postgresql:postgresql")

    testImplementation(testFixtures(project(":simple-es-core")))
}

tasks.test {
    // Each fork starts its own PostgreSQL container.
    maxParallelForks = (Runtime.getRuntime().availableProcessors() / 2).coerceIn(1, 3)
}
