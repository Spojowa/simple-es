plugins {
    application
}

application {
    mainClass = "io.simplees.examples.versioning.MainKt"
}

dependencies {
    implementation(project(":simple-es-postgres"))
    implementation(project(":examples:support"))
}
