plugins {
    `java-library`
}

dependencies {
    implementation("org.testcontainers:testcontainers-postgresql")
    implementation("com.zaxxer:HikariCP")
    implementation("org.slf4j:jul-to-slf4j") // Liquibase uses java.util.logging
    runtimeOnly("org.postgresql:postgresql")
    runtimeOnly("ch.qos.logback:logback-classic")
}
