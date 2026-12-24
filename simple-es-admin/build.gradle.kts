description = "Optional web interface for administrators"

dependencies {
    api(project(":simple-es-spring-boot-starter"))
    implementation("org.springframework.boot:spring-boot-webmvc")
    compileOnly("jakarta.servlet:jakarta.servlet-api")
    // Without Spring Security the interface only works for local development.
    compileOnly("org.springframework.boot:spring-boot-starter-security")

    testImplementation(testFixtures(project(":simple-es-core")))
    testImplementation(testFixtures(project(":simple-es-postgres")))
    testImplementation("org.springframework.boot:spring-boot-starter-webmvc")
    testImplementation("org.springframework.boot:spring-boot-starter-security")
    testImplementation("org.springframework.boot:spring-boot-starter-security-test")
    testImplementation("org.springframework.boot:spring-boot-starter-webmvc-test")
}

// The interface is a SvelteKit application in ui/. Building it needs Node.js; using the published module does not.
val npmInstall = tasks.register<Exec>("npmInstall") {
    workingDir = file("ui")
    commandLine("npm", "ci", "--no-fund", "--no-audit")
    inputs.files("ui/package.json", "ui/package-lock.json")
    outputs.file("ui/node_modules/.package-lock.json")
}

val uiSources = fileTree("ui") { exclude("node_modules", ".svelte-kit", "build") }

val buildUi = tasks.register<Exec>("buildUi") {
    dependsOn(npmInstall)
    workingDir = file("ui")
    commandLine("npm", "run", "build")
    inputs.files(uiSources)
    outputs.dir("ui/build")
}

val checkUi = tasks.register<Exec>("checkUi") {
    dependsOn(npmInstall)
    mustRunAfter(buildUi) // Both write to .svelte-kit.
    workingDir = file("ui")
    commandLine("sh", "-c", "npm run check && npm test")
    inputs.files(uiSources)
    outputs.upToDateWhen { true }
}

tasks.processResources {
    from(buildUi) { into("io/simplees/admin/ui") }
}

tasks.check {
    dependsOn(checkUi)
}
