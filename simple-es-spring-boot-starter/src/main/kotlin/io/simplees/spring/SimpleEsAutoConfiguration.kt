package io.simplees.spring

import io.simplees.core.AggregateRepository
import io.simplees.core.EventTypes
import io.simplees.core.Instrumentation
import io.simplees.core.process.CommandGateway
import io.simplees.core.process.ProcessManager
import io.simplees.core.process.ProcessManagerProjection
import io.simplees.core.projection.Projection
import io.simplees.core.projection.ProjectionRunner
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.store.EventStore
import io.simplees.postgres.PostgresEventStore
import io.simplees.postgres.PostgresProjectionStore
import io.simplees.postgres.PostgresSchema
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration
import org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration
import org.springframework.context.SmartLifecycle
import org.springframework.context.annotation.Bean
import org.springframework.transaction.PlatformTransactionManager
import javax.sql.DataSource

/**
 * Sets up event sourcing on the application's data source.
 *
 * The application contributes beans: at least one [EventTypes] (several are combined), an [AggregateRepository]
 * per aggregate, and any [Projection] and [ProcessManager].
 */
@AutoConfiguration(
    after = [DataSourceAutoConfiguration::class, DataSourceTransactionManagerAutoConfiguration::class],
    afterName = ["org.springframework.boot.hibernate.autoconfigure.HibernateJpaAutoConfiguration"],
)
@ConditionalOnBean(DataSource::class, EventTypes::class)
@EnableConfigurationProperties(SimpleEsProperties::class)
class SimpleEsAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    fun postgresSchema(properties: SimpleEsProperties, dataSource: DataSource): PostgresSchema =
        PostgresSchema(properties.schema, properties.tablePrefix).also { if (properties.migrate) it.migrate(dataSource) }

    @Bean
    @ConditionalOnMissingBean(EventStore::class)
    fun eventStore(
        dataSource: DataSource,
        eventTypes: ObjectProvider<EventTypes>,
        schema: PostgresSchema,
        transactionManager: PlatformTransactionManager,
        instrumentation: ObjectProvider<Instrumentation>,
        properties: SimpleEsProperties,
    ): PostgresEventStore {
        if (!properties.migrate) schema.verify(dataSource)
        val types = eventTypes.combined()
        val store = PostgresEventStore(
            dataSource, types, schema, transactionManager,
            instrumentation = instrumentation.getIfAvailable { Instrumentation.NONE },
        )
        properties.eventTypeCheck.verify(types, store)
        return store
    }

    @Bean
    @ConditionalOnMissingBean(ProjectionStore::class)
    fun projectionStore(
        dataSource: DataSource,
        eventTypes: ObjectProvider<EventTypes>,
        schema: PostgresSchema,
        transactionManager: PlatformTransactionManager,
        instrumentation: ObjectProvider<Instrumentation>,
    ) = PostgresProjectionStore(
        dataSource, eventTypes.combined(), schema, transactionManager,
        instrumentation.getIfAvailable { Instrumentation.NONE },
    )

    @Bean
    @ConditionalOnMissingBean
    fun commandGateway(repositories: ObjectProvider<AggregateRepository<*, *, *>>) =
        CommandGateway(repositories.orderedStream().toList())

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    fun projectionRunner(
        eventStore: EventStore,
        projectionStore: ProjectionStore,
        projections: ObjectProvider<Projection>,
        processManagers: ObjectProvider<ProcessManager<*>>,
        gateway: CommandGateway,
        properties: SimpleEsProperties,
    ) = ProjectionRunner(
        eventStore,
        projectionStore,
        projections.orderedStream().toList() +
            processManagers.orderedStream().toList().map { ProcessManagerProjection(it, eventStore, gateway) },
        properties.projections.pollInterval,
        properties.projections.maxConcurrency,
    )

    @Bean
    @ConditionalOnProperty("simple-es.projections.enabled", matchIfMissing = true)
    fun projectionLifecycle(runner: ProjectionRunner): SmartLifecycle = ProjectionLifecycle(runner)

    private fun ObjectProvider<EventTypes>.combined() = orderedStream().toList().reduce(EventTypes::plus)
}

/** Starts projections once all beans are ready and stops them before the data source closes. */
private class ProjectionLifecycle(private val runner: ProjectionRunner) : SmartLifecycle {
    @Volatile
    private var running = false

    override fun start() {
        runner.start()
        running = true
    }

    override fun stop() {
        runner.close()
        running = false
    }

    override fun isRunning() = running
}
