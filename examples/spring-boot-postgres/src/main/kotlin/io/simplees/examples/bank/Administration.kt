package io.simplees.examples.bank

import io.simplees.core.PersonalDataEraser
import io.simplees.core.store.EventStore
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.security.config.Customizer
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.core.userdetails.User
import org.springframework.security.provisioning.InMemoryUserDetailsManager
import org.springframework.security.web.SecurityFilterChain

/** Who may use the administration interface under /simple-es. */
@Configuration
class Administration {
    /** For trying it out. A real application has its own users and gives them these roles. */
    @Bean
    fun users() = InMemoryUserDetailsManager(
        User.withUsername("viewer").password("{noop}viewer").roles("SIMPLE_ES_VIEWER").build(),
        User.withUsername("admin").password("{noop}admin").roles("SIMPLE_ES_ADMIN").build(),
    )

    @Bean
    fun security(http: HttpSecurity): SecurityFilterChain = http
        .authorizeHttpRequests {
            it.requestMatchers("/simple-es/**").authenticated() // The interface checks the roles itself.
            it.anyRequest().permitAll() // The bank trusts everybody, unlike a real one.
        }
        .csrf { it.ignoringRequestMatchers("/accounts/**", "/transfers/**", "/actuator/**") }
        .formLogin(Customizer.withDefaults())
        .build()

    /** What to do when a customer asks to be forgotten. */
    @Bean
    fun eraser(store: EventStore) = PersonalDataEraser(store) { event ->
        if (event is AccountOpened) event.copy(owner = "erased") else event
    }
}
