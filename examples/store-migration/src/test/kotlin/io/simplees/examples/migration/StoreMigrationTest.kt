package io.simplees.examples.migration

import io.simplees.examples.support.withPostgres
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.jdbc.core.JdbcTemplate

class StoreMigrationTest {
    @Test
    fun `the application moves to the new store without losing a scan`(): Unit = withPostgres { dataSource ->
        val scenario = MigrationScenario(dataSource)
        scenario.createHistory()
        scenario.run(log = {})

        assertThat(scenario.lostScans()).isZero()
        assertThat(scenario.count("es2_event")).isEqualTo(50 + scenario.totalScans())
        val pings = JdbcTemplate(dataSource)
            .queryForObject("SELECT count(*) FROM es2_event WHERE event_type = 'location-pinged'", Int::class.java)
        assertThat(pings).isZero()
    }
}
