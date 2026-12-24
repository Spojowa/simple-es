plugins {
    application
}

application {
    mainClass = "io.simplees.examples.enrollment.MainKt"
}

dependencies {
    implementation("io.simplees:simple-es-core")
    runtimeOnly("org.slf4j:slf4j-nop")
}
