plugins {
    application
}

application {
    mainClass = "io.simplees.examples.migration.MainKt"
}

dependencies {
    implementation("io.simplees:simple-es-postgres")
    implementation(project(":support"))
}
