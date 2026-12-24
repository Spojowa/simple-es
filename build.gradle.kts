import org.jetbrains.kotlin.gradle.dsl.JvmTarget
import org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension
import org.jetbrains.kotlin.gradle.dsl.KotlinVersion

plugins {
    alias(libs.plugins.kotlin.jvm) apply false
    alias(libs.plugins.kotlin.spring) apply false
    alias(libs.plugins.spring.boot) apply false
}

// The published modules. The examples are set up in examples/build.gradle.kts.
configure(subprojects.filter { it.name.startsWith("simple-es-") }) {
    apply(plugin = "org.jetbrains.kotlin.jvm")
    apply(plugin = "java-library")
    apply(plugin = "java-test-fixtures")
    apply(plugin = "maven-publish")

    extensions.configure<KotlinJvmProjectExtension> {
        jvmToolchain(27)
        compilerOptions {
            // Spring Boot 4 supports Java 17, so the library does too.
            jvmTarget.set(JvmTarget.JVM_17)
            freeCompilerArgs.addAll("-Xjsr305=strict", "-Xjdk-release=17")
            // Spring Boot 4.2 applications get the Kotlin 2.4 standard library, so nothing newer may be used.
            languageVersion.set(KotlinVersion.KOTLIN_2_4)
            apiVersion.set(KotlinVersion.KOTLIN_2_4)
            allWarningsAsErrors.set(true)
            // Spring reads the parameter names of endpoints.
            javaParameters.set(true)
        }
    }
    extensions.configure<JavaPluginExtension> {
        withSourcesJar()
    }
    tasks.withType<JavaCompile>().configureEach {
        options.release.set(17)
    }

    dependencies {
        val bom = platform(rootProject.libs.spring.boot.bom)
        "api"(bom)
        "testFixturesApi"(bom)
        "testImplementation"("org.junit.jupiter:junit-jupiter")
        "testImplementation"("org.assertj:assertj-core")
        "testRuntimeOnly"("org.junit.platform:junit-platform-launcher")
        "testRuntimeOnly"("ch.qos.logback:logback-classic")
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        // Other versions: ./gradlew test -PpostgresVersion=18
        providers.gradleProperty("postgresVersion").orNull?.let { systemProperty("postgres.image", "postgres:$it-alpine") }
        testLogging {
            events("failed", "skipped")
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        }
    }

    // Test fixtures are sample domains for this build only; they are not published.
    val javaComponent = components["java"] as AdhocComponentWithVariants
    listOf("testFixturesApiElements", "testFixturesRuntimeElements").forEach { name ->
        javaComponent.withVariantsFromConfiguration(configurations[name]) { skip() }
    }
    extensions.configure<PublishingExtension> {
        publications.create<MavenPublication>("maven") {
            from(javaComponent)
            versionMapping { allVariants { fromResolutionResult() } }
        }
    }
}
