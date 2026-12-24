plugins {
    application
}

application {
    mainClass = "io.simplees.examples.rollout.MainKt"
}

dependencies {
    implementation("io.simplees:simple-es-postgres")
    implementation(project(":support"))
}
