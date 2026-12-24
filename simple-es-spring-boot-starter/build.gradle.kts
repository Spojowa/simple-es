description = "Spring Boot auto-configuration for simple-es"

dependencies {
    api(project(":simple-es-postgres"))
    api("org.springframework.boot:spring-boot-starter-jdbc")

    // Metrics, health and the endpoint appear only when the application has Actuator.
    compileOnly("org.springframework.boot:spring-boot-starter-actuator")
    testImplementation("org.springframework.boot:spring-boot-starter-actuator")

    testImplementation(testFixtures(project(":simple-es-core")))
    testImplementation(testFixtures(project(":simple-es-postgres")))
    testImplementation("org.springframework.boot:spring-boot-starter-test")
}
