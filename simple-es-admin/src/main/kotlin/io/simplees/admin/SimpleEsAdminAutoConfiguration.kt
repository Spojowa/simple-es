package io.simplees.admin

import io.simplees.core.AggregateRepository
import io.simplees.core.EventTypes
import io.simplees.core.PersonalDataEraser
import io.simplees.core.migration.StoreMigration
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.store.EventStore
import io.simplees.postgres.PostgresAdministration
import io.simplees.postgres.PostgresSchema
import io.simplees.spring.SimpleEsAutoConfiguration
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.ApplicationContext
import org.springframework.context.annotation.Bean
import org.springframework.http.CacheControl
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.util.ClassUtils
import org.springframework.web.servlet.config.annotation.InterceptorRegistry
import org.springframework.web.servlet.config.annotation.ResourceHandlerRegistry
import org.springframework.web.servlet.config.annotation.ViewControllerRegistry
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer
import java.time.Duration
import javax.sql.DataSource

/** Serves the interface under `simple-es.admin.path`. It leaves every other path of the application alone. */
@AutoConfiguration(after = [SimpleEsAutoConfiguration::class])
@ConditionalOnProperty("simple-es.admin.enabled", havingValue = "true")
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnBean(EventStore::class, ProjectionStore::class, PostgresSchema::class)
@EnableConfigurationProperties(SimpleEsAdminProperties::class)
class SimpleEsAdminAutoConfiguration {
    @Bean
    internal fun simpleEsAdminAccess(properties: SimpleEsAdminProperties, context: ApplicationContext): AdminAccess {
        val secured = ClassUtils.isPresent("org.springframework.security.web.SecurityFilterChain", context.classLoader)
        check(secured || properties.unsecured) {
            "The simple-es admin interface shows all events and needs Spring Security. " +
                "For local development, set simple-es.admin.unsecured=true"
        }
        return AdminAccess(properties, secured)
    }

    @Bean
    fun simpleEsAdministration(dataSource: DataSource, schema: PostgresSchema, transactions: PlatformTransactionManager) =
        PostgresAdministration(dataSource, schema, transactions)

    @Bean
    internal fun simpleEsAdminController(
        administration: PostgresAdministration,
        eventStore: EventStore,
        projections: ProjectionStore,
        eventTypes: ObjectProvider<EventTypes>,
        repositories: ObjectProvider<AggregateRepository<*, *, *>>,
        migrations: ObjectProvider<StoreMigration>,
        eraser: ObjectProvider<PersonalDataEraser>,
        access: AdminAccess,
    ) = AdminController(
        administration, eventStore, projections,
        eventTypes.orderedStream().toList().reduce(EventTypes::plus),
        repositories.toList(), migrations.toList(), eraser.ifAvailable, access,
    )

    @Bean
    internal fun simpleEsAdminWebConfigurer(properties: SimpleEsAdminProperties, access: AdminAccess) =
        object : WebMvcConfigurer {
            override fun addInterceptors(registry: InterceptorRegistry) {
                registry.addInterceptor(access).addPathPatterns(properties.path, "${properties.path}/**")
            }

            override fun addViewControllers(registry: ViewControllerRegistry) {
                registry.addRedirectViewController(properties.path, "${properties.path}/")
                registry.addViewController("${properties.path}/").setViewName("forward:${properties.path}/index.html")
            }

            override fun addResourceHandlers(registry: ResourceHandlerRegistry) {
                registry.addResourceHandler("${properties.path}/_app/immutable/**")
                    .addResourceLocations("classpath:/io/simplees/admin/ui/_app/immutable/")
                    .setCacheControl(CacheControl.maxAge(Duration.ofDays(365)).cachePrivate())
                registry.addResourceHandler("${properties.path}/**")
                    .addResourceLocations("classpath:/io/simplees/admin/ui/")
                    .setCacheControl(CacheControl.noCache())
            }
        }
}
