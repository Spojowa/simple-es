package io.simplees.spring

import io.micrometer.core.instrument.MeterRegistry
import io.simplees.core.Instrumentation
import io.simplees.core.projection.ProjectionStore
import org.springframework.boot.actuate.autoconfigure.endpoint.condition.ConditionalOnAvailableEndpoint
import org.springframework.boot.actuate.endpoint.annotation.Endpoint
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.health.autoconfigure.contributor.ConditionalOnEnabledHealthIndicator
import org.springframework.boot.health.contributor.HealthIndicator
import org.springframework.context.SmartLifecycle
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

/** Metrics, health and an endpoint for applications with Spring Boot Actuator. */
@AutoConfiguration(
    after = [SimpleEsAutoConfiguration::class],
    afterName = [
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration",
    ],
)
@ConditionalOnBean(ProjectionStore::class)
class SimpleEsActuatorAutoConfiguration {

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(MeterRegistry::class)
    @ConditionalOnBean(MeterRegistry::class)
    class Metrics {
        @Bean
        @ConditionalOnMissingBean
        fun simpleEsInstrumentation(registry: MeterRegistry): Instrumentation = MicrometerInstrumentation(registry)

        @Bean
        fun simpleEsProjectionMetrics(store: ProjectionStore, registry: MeterRegistry, properties: SimpleEsProperties): SmartLifecycle =
            ProjectionMetrics(store, registry, properties.metrics.interval)
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(HealthIndicator::class, ConditionalOnEnabledHealthIndicator::class)
    class Health {
        @Bean
        @ConditionalOnEnabledHealthIndicator("simple-es")
        fun simpleEsHealthIndicator(store: ProjectionStore): HealthIndicator = ProjectionHealthIndicator(store)
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(Endpoint::class, ConditionalOnAvailableEndpoint::class)
    class Endpoints {
        @Bean
        @ConditionalOnAvailableEndpoint(ProjectionsEndpoint::class)
        fun simpleEsProjectionsEndpoint(store: ProjectionStore) = ProjectionsEndpoint(store)
    }
}
