rootProject.name = "simple-es"

include("simple-es-core", "simple-es-postgres", "simple-es-spring-boot-starter")

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}
