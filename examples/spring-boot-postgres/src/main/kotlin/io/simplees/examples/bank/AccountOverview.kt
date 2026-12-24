package io.simplees.examples.bank

import io.simplees.core.RecordedEvent
import io.simplees.core.projection.AggregateProjection
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Component
import java.util.UUID

data class AccountRow(val id: UUID, val owner: String, val balance: Long)

/** Read model: all accounts with their balance, in an ordinary table. */
@Component
class AccountOverview(private val jdbc: JdbcTemplate) :
    AggregateProjection<AccountEvent>(Account, "account-overview", version = 1) {

    // Runs in the transaction that records progress, so adding to the balance is safe: no event counts twice.
    override fun project(id: UUID, events: List<RecordedEvent<AccountEvent>>) = events.forEach {
        when (val event = it.event) {
            is AccountOpened -> jdbc.update("INSERT INTO account_overview_v1 VALUES (?, ?, 0)", id, event.owner)
            is MoneyDeposited -> add(id, event.cents)
            is MoneyWithdrawn -> add(id, -event.cents)
        }
    }

    private fun add(id: UUID, cents: Long) =
        jdbc.update("UPDATE account_overview_v1 SET balance = balance + ? WHERE id = ?", cents, id)

    override fun reset(id: UUID) {
        jdbc.update("DELETE FROM account_overview_v1 WHERE id = ?", id)
    }

    fun all(): List<AccountRow> = jdbc.query("SELECT id, owner, balance FROM account_overview_v1 ORDER BY owner") { rs, _ ->
        AccountRow(rs.getObject("id", UUID::class.java), rs.getString("owner"), rs.getLong("balance"))
    }
}
