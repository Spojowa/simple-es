plugins {
    application
}

application {
    mainClass = "io.simplees.examples.rollout.MainKt"
}

dependencies {
    implementation(project(":simple-es-postgres"))
    implementation(project(":examples:support"))
}
