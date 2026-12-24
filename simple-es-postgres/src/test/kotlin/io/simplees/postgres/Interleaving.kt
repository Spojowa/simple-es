package io.simplees.postgres

import io.simplees.testing.TestDatabase
import io.simplees.testing.TestStore
import io.simplees.testing.await
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.datasource.DelegatingDataSource
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.Statement
import java.util.concurrent.ExecutionException
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit
import javax.sql.DataSource
import kotlin.concurrent.thread

/** Calls [beforeStep] ahead of every statement, commit and rollback, on the thread that executes it. */
internal class SteppingDataSource(target: DataSource, private val beforeStep: (String) -> Unit) :
    DelegatingDataSource(target) {

    override fun getConnection(): Connection {
        val connection = super.getConnection()
        return intercept(connection) { method, args, proceed ->
            if (method == "commit" || method == "rollback") beforeStep(method)
            when (val result = proceed()) {
                is PreparedStatement -> steppingStatement<PreparedStatement>(result, args[0] as String)
                is Statement -> steppingStatement<Statement>(result, null)
                else -> result
            }
        }
    }

    private inline fun <reified T : Statement> steppingStatement(statement: T, prepared: String?): T =
        intercept(statement) { method, args, proceed ->
            if (method.startsWith("execute")) beforeStep(prepared ?: args.firstOrNull().toString())
            proceed()
        }

    private inline fun <reified T : Any> intercept(
        target: T,
        crossinline around: (method: String, args: Array<out Any?>, proceed: () -> Any?) -> Any?,
    ): T = Proxy.newProxyInstance(javaClass.classLoader, arrayOf(T::class.java)) { _, method, args ->
        val arguments = args ?: emptyArray<Any?>()
        around(method.name, arguments) {
            try {
                method.invoke(target, *arguments)
            } catch (e: InvocationTargetException) {
                throw e.targetException
            }
        }
    } as T
}

/** Starts [block] on another thread and returns once it has finished or waits for a lock in the database. */
internal fun <T> startUntilBlocked(block: () -> T): FutureTask<T> {
    val task = FutureTask(block)
    thread(isDaemon = true) { task.run() }
    await("the other thread has finished or is blocked") { task.isDone || lockWaiters() > 0 }
    return task
}

private fun lockWaiters(): Int = JdbcTemplate(TestDatabase.dataSource).queryForObject(
    "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' AND cardinality(pg_blocking_pids(pid)) > 0",
    Int::class.java,
)!!

internal fun <T> FutureTask<T>.outcome(): Result<T> = try {
    Result.success(get(10, TimeUnit.SECONDS))
} catch (e: ExecutionException) {
    Result.failure(e.cause!!)
}

/** How a race ended. [stoppedBefore] is the statement at which one side stood still while the other one ran. */
internal class Race<T, A, B>(val subject: T, val a: Result<A>, val b: Result<B>, val stoppedBefore: String)

/**
 * Tries every point at which [a] and [b] can overtake each other, instead of hoping that threads happen to hit it.
 *
 * One side is stopped before its first statement, then the other one runs until it is done or waits for a lock, then
 * the first side continues. This is repeated for the second statement, and so on up to the commit, and then for both
 * sides the other way round. The two sides use separate stores, like two application instances. [prepare] supplies a
 * fresh subject every time, and [check] verifies what must hold however the race ends.
 */
internal fun <T, A, B> race(
    schema: PostgresSchema,
    prepare: () -> T,
    a: (TestStore, T) -> A,
    b: (TestStore, T) -> B,
    check: (Race<T, A, B>) -> Unit,
): List<Race<T, A, B>> {
    val verify = { race: Race<T, A, B> ->
        try {
            check(race)
        } catch (e: Throwable) {
            throw AssertionError("Stopped before: ${race.stoppedBefore}\na: ${race.a}\nb: ${race.b}\n${e.message}", e)
        }
    }
    val stoppingA = stopEverywhere(schema, prepare, a, b) { s, x, y, sql -> Race(s, x, y, "a: $sql").also(verify) }
    val stoppingB = stopEverywhere(schema, prepare, b, a) { s, x, y, sql -> Race(s, y, x, "b: $sql").also(verify) }
    return stoppingA + stoppingB
}

private const val MAX_STEPS = 200

private fun <T, X, Y, R> stopEverywhere(
    schema: PostgresSchema,
    prepare: () -> T,
    stopped: (TestStore, T) -> X,
    rival: (TestStore, T) -> Y,
    finish: (T, Result<X>, Result<Y>, String) -> R,
): List<R> = generateSequence(1) { it + 1 }.map { stopAt ->
    check(stopAt <= MAX_STEPS) { "Still not done after $MAX_STEPS steps; does every repetition add work to the next one?" }
    val subject = prepare()
    var step = 0
    var stoppedBefore = ""
    var running: FutureTask<Y>? = null
    val dataSource = SteppingDataSource(TestDatabase.dataSource) { sql ->
        if (++step == stopAt) {
            stoppedBefore = "step $step, ${sql.trimIndent().trim()}"
            running = startUntilBlocked { rival(postgresStore(schema), subject) }
        }
    }
    val result = runCatching { stopped(postgresStore(schema, dataSource), subject) }
    // Without a rival, the side to be stopped had fewer steps than this, so every one of them has been tried.
    running?.let { finish(subject, result, it.outcome(), stoppedBefore) }
}.takeWhile { it != null }.map { it!! }.toList()
