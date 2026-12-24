plugins {
    application
}

application {
    mainClass = "io.simplees.examples.migration.MainKt"
}

dependencies {
    implementation(project(":simple-es-postgres"))
    implementation(project(":examples:support"))
}
