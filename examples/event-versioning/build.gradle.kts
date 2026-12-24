plugins {
    application
}

application {
    mainClass = "io.simplees.examples.versioning.MainKt"
}

dependencies {
    implementation("io.simplees:simple-es-postgres")
    implementation(project(":support"))
}
