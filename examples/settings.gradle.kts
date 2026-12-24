rootProject.name = "simple-es-examples"

// Uses the library's sources next door. Remove this line, and add versions, to use published artifacts.
includeBuild("..")

include("support", "in-memory", "spring-boot-postgres", "projection-rollout", "event-versioning", "store-migration")

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
    versionCatalogs {
        create("libs") { from(files("../gradle/libs.versions.toml")) }
    }
}
