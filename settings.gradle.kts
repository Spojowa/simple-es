rootProject.name = "simple-es"

include("simple-es-core", "simple-es-postgres", "simple-es-spring-boot-starter", "simple-es-test", "simple-es-admin")

include(
    "examples:support",
    "examples:in-memory",
    "examples:spring-boot-postgres",
    "examples:projection-rollout",
    "examples:event-versioning",
    "examples:store-migration",
)

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}
