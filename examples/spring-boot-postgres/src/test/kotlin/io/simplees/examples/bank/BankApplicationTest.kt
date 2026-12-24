package io.simplees.examples.bank

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.boot.testcontainers.service.connection.ServiceConnection
import org.springframework.context.annotation.Bean
import org.springframework.http.HttpStatus
import org.springframework.web.client.RestClient
import org.springframework.web.client.body
import org.springframework.web.client.toEntity
import org.testcontainers.postgresql.PostgreSQLContainer
import java.util.UUID

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class BankApplicationTest(@param:Autowired private val accounts: Accounts) {
    @TestConfiguration
    class Database {
        @Bean
        @ServiceConnection
        fun postgres() = PostgreSQLContainer("postgres:15-alpine")
    }

    @LocalServerPort
    private var port = 0

    private val http by lazy {
        RestClient.builder().baseUrl("http://localhost:$port").defaultStatusHandler({ true }, { _, _ -> }).build()
    }

    private inline fun <reified T : Any> get(path: String): T = http.get().uri(path).retrieve().body<T>()!!

    private inline fun <reified T : Any> post(path: String, body: Any) =
        http.post().uri(path).body(body).retrieve().toEntity<T>()

    private fun open(owner: String, cents: Long = 0): UUID {
        val id = post<AccountView>("/accounts", OpenAccountRequest(owner)).body!!.id
        if (cents > 0) post<AccountView>("/accounts/$id/deposits", AmountRequest(cents))
        return id
    }

    private fun await(what: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + 10_000_000_000
        while (!condition()) {
            check(System.nanoTime() < deadline) { "Timed out waiting until $what" }
            Thread.sleep(20)
        }
    }

    private fun transfer(from: UUID, to: UUID, cents: Long): TransferView {
        val accepted = post<TransferView>("/transfers", TransferRequest(from, to, cents))
        assertThat(accepted.statusCode).isEqualTo(HttpStatus.ACCEPTED)
        val path = "/transfers/${accepted.body!!.id}"
        await("the transfer is finished") { get<TransferView>(path).status != TransferStatus.REQUESTED }
        return get(path)
    }

    @Test
    fun `the administration interface asks for a login`() {
        val answer = http.get().uri("/simple-es/").retrieve().toEntity<String>()

        assertThat(answer.statusCode).isEqualTo(HttpStatus.FOUND)
        assertThat(answer.headers.location).hasPath("/login")
    }

    @Test
    fun `transfers money and updates the overview`() {
        val ada = open("Ada", cents = 100_00)
        val grace = open("Grace")

        assertThat(transfer(ada, grace, 30_00).status).isEqualTo(TransferStatus.COMPLETED)

        assertThat(get<AccountView>("/accounts/$ada").balance).isEqualTo(70_00)
        assertThat(get<AccountView>("/accounts/$ada?version=2").balance).isEqualTo(100_00)
        await("the overview is up to date") {
            val balances = get<List<AccountRow>>("/accounts").associate { it.id to it.balance }
            balances[ada] == 70_00L && balances[grace] == 30_00L
        }
        assertThat(get<List<Map<String, Any>>>("/accounts/$ada/history").map { it["type"] })
            .containsExactly("AccountOpened", "MoneyDeposited", "MoneyWithdrawn")
    }

    @Test
    fun `gives the money back when the recipient does not exist`() {
        val ada = open("Ada", cents = 50_00)

        val result = transfer(ada, UUID.randomUUID(), 20_00)

        assertThat(result.status).isEqualTo(TransferStatus.FAILED)
        assertThat(result.reason).isEqualTo("Account does not exist")
        assertThat(accounts.load(ada).state.balance).isEqualTo(50_00)
    }

    @Test
    fun `projections can be watched and replayed over HTTP`() {
        open("Ada", cents = 5)
        val overview = get<List<Map<String, Any?>>>("/actuator/simplees").map { it["id"] as String }
            .single { "process" !in it }

        val replay = post<Void>("/actuator/simplees/$overview", mapOf("action" to "replay"))

        assertThat(replay.statusCode.is2xxSuccessful).isTrue()
        await("everything is handled again") {
            get<List<Map<String, Any?>>>("/actuator/simplees").all { it["pendingTasks"] == 0 && it["backfilled"] == true }
        }
        assertThat(get<List<Any>>("/actuator/simplees/$overview")).describedAs("failures").isEmpty()
        assertThat(get<Map<String, Any>>("/actuator/health").toString()).contains("simpleEs")
        assertThat(get<Map<String, Any>>("/actuator/metrics/simple.es.events.appended")).containsKey("measurements")
    }

    @Test
    fun `answers with a problem when a rule is broken`() {
        val ada = open("Ada")

        val response = post<Map<String, Any>>("/accounts/$ada/withdrawals", AmountRequest(1))

        assertThat(response.statusCode).isEqualTo(HttpStatus.UNPROCESSABLE_CONTENT)
        assertThat(response.body).containsEntry("detail", "Insufficient funds")
        assertThat(http.get().uri("/accounts/${UUID.randomUUID()}").retrieve().toBodilessEntity().statusCode)
            .isEqualTo(HttpStatus.NOT_FOUND)
    }
}
