package io.simplees.admin

import io.simplees.core.AggregateRepository
import io.simplees.core.EventTypeException
import io.simplees.core.EventTypes
import io.simplees.core.PersonalDataEraser
import io.simplees.core.SerializedEvent
import io.simplees.core.StreamId
import io.simplees.core.defaultJsonMapper
import io.simplees.core.migration.StoreMigration
import io.simplees.core.projection.ProjectionFailure
import io.simplees.core.projection.ProjectionId
import io.simplees.core.projection.ProjectionStatus
import io.simplees.core.projection.ProjectionStore
import io.simplees.core.store.EventStore
import io.simplees.core.store.StoreState
import io.simplees.postgres.EventFilter
import io.simplees.postgres.PostgresAdministration
import io.simplees.postgres.StoredEvent
import io.simplees.postgres.StreamFilter
import io.simplees.postgres.StreamInfo
import io.simplees.spring.ProjectionAction
import jakarta.servlet.http.HttpServletRequest
import org.springframework.dao.QueryTimeoutException
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.ProblemDetail
import org.springframework.http.ResponseEntity
import org.springframework.security.web.csrf.CsrfToken
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException
import org.springframework.web.server.ResponseStatusException
import tools.jackson.core.JacksonException
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.JsonNode
import tools.jackson.databind.cfg.JsonNodeFeature
import java.time.Instant
import java.util.UUID

/** What the interface reads and does. Not a public API: it changes together with the interface. */
@RestController
@RequestMapping("\${simple-es.admin.path:/simple-es}/api")
internal class AdminController(
    private val administration: PostgresAdministration,
    private val eventStore: EventStore,
    private val projections: ProjectionStore,
    private val eventTypes: EventTypes,
    repositories: List<AggregateRepository<*, *, *>>,
    migrations: List<StoreMigration>,
    private val eraser: PersonalDataEraser?,
    private val access: AdminAccess,
) {
    private val repositories = repositories.associateBy { it.aggregate.name }
    private val migrations = migrations.associateBy { it.name }

    /** Keeps numbers exactly as they are stored. */
    private val mapper = defaultJsonMapper().rebuild()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .disable(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
        .build()

    /** Independent of how the application has configured its own mapper. */
    private fun json(value: Any?): ResponseEntity<ByteArray> =
        ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(mapper.writeValueAsBytes(value))

    private inline fun <reified T : Any> read(body: ByteArray): T = try {
        mapper.readValue(body, T::class.java)
    } catch (e: JacksonException) {
        throw ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid request", e)
    }

    class Info(
        val username: String?,
        val canAct: Boolean,
        val canErase: Boolean,
        val csrf: Csrf?,
        val aggregateTypes: List<String>,
        val eventTypes: List<String>,
        val hasMigrations: Boolean,
    )

    class Csrf(val header: String, val token: String)

    @GetMapping("/info")
    fun info(request: HttpServletRequest) = json(Info(
        request.userPrincipal?.name, access.canAct(request), eraser != null, csrf(request),
        administration.aggregateTypes(), eventStore.storedEventTypes().map { it.name }.distinct(), migrations.isNotEmpty(),
    ))

    /** The token of Spring Security, if the application uses that protection. */
    private fun csrf(request: HttpServletRequest): Csrf? = if (access.secured) SecurityCsrf.token(request) else null

    /** A class of its own, because it can only be loaded together with Spring Security. */
    private object SecurityCsrf {
        fun token(request: HttpServletRequest): Csrf? =
            (request.getAttribute("_csrf") as? CsrfToken)?.let { Csrf(it.headerName, it.token) }
    }

    class StreamView(info: StreamInfo) {
        val type = info.stream.aggregateType
        val id = info.stream.id
        val version = info.version
        val generation = info.generation
        val createdAt = info.createdAt
    }

    /**
     * JSON is sent as text, because browsers would round large numbers.
     *
     * @property current [payload] as the application sees it, if that is different
     */
    class EventView(event: StoredEvent, val metadata: String, val payload: String, val current: String?, val problem: String?) {
        val id = event.id
        val aggregateType = event.stream.aggregateType
        val aggregateId = event.stream.id
        val version = event.version
        val position = event.position
        val type = event.type.name
        val schemaVersion = event.type.schemaVersion
        val recordedAt = event.recordedAt
    }

    private fun view(event: StoredEvent): EventView {
        val payload = mapper.readTree(event.payload)
        var problem: String? = null
        val current = try {
            val stored = SerializedEvent(event.type.name, event.type.schemaVersion, event.payload)
            val known = eventTypes.deserialize(stored)
            if (known == null) problem = "Retired: the application ignores this event"
            known?.let { mapper.readTree(eventTypes.serialize(it).payload) }
        } catch (e: RuntimeException) {
            problem = if (e is EventTypeException) e.message else "Cannot be read: ${e.message}"
            null
        }
        return EventView(
            event, mapper.readTree(event.metadata).toPrettyString(), payload.toPrettyString(),
            current?.takeIf { it != payload }?.toPrettyString(), problem,
        )
    }

    @GetMapping("/aggregates")
    fun aggregates(
        @RequestParam type: String?,
        @RequestParam id: UUID?,
        @RequestParam from: Instant?,
        @RequestParam to: Instant?,
        @RequestParam beforeTime: Instant?,
        @RequestParam beforeId: UUID?,
    ): ResponseEntity<ByteArray> {
        val before = if (beforeTime == null || beforeId == null) null else StreamInfo(StreamId("", beforeId), 0, 0, beforeTime)
        return json(administration.streams(StreamFilter(type, id, from, to), before).map(::StreamView))
    }

    class AggregateView(val stream: StreamView, val hasState: Boolean)

    @GetMapping("/aggregate")
    fun aggregate(@RequestParam id: UUID): ResponseEntity<ByteArray> {
        val stream = administration.streams(StreamFilter(id = id)).singleOrNull()
            ?: throw ResponseStatusException(HttpStatus.NOT_FOUND)
        return json(AggregateView(StreamView(stream), stream.stream.aggregateType in repositories))
    }

    class StateView(val version: Long, val state: String)

    @GetMapping("/state")
    fun state(@RequestParam type: String, @RequestParam id: UUID, @RequestParam version: Long): ResponseEntity<ByteArray> {
        val repository = repositories[type] ?: throw ResponseStatusException(HttpStatus.NOT_FOUND)
        val loaded = repository.loadAt(id, version)
        return json(StateView(loaded.version, mapper.valueToTree<JsonNode>(loaded.state).toPrettyString()))
    }

    @GetMapping("/events")
    fun events(
        @RequestParam type: String?,
        @RequestParam id: UUID?,
        @RequestParam aggregateType: String?,
        @RequestParam aggregateId: UUID?,
        @RequestParam version: Long?,
        @RequestParam correlationId: String?,
        @RequestParam from: Instant?,
        @RequestParam to: Instant?,
        @RequestParam before: Long?,
    ) = json(
        administration.events(EventFilter(type, id, aggregateType, aggregateId, version, correlationId, from, to), before)
            .map(::view),
    )

    class ProjectionView(status: ProjectionStatus) {
        val id = status.id.toString()
        val name = status.id.name
        val rollout = status.rollout
        val state = status.state
        val paused = status.paused
        val backfilled = status.backfilled
        val pendingTasks = status.pendingTasks
        val failedStreams = status.failedStreams
        val oldestPendingAt = status.oldestPendingAt
    }

    @GetMapping("/projections")
    fun projections() = json(projections.statuses().map(::ProjectionView))

    class FailureView(failure: ProjectionFailure) {
        val aggregateType = failure.stream.aggregateType
        val aggregateId = failure.stream.id
        val handledVersion = failure.handledVersion
        val failures = failure.failures
        val failedAt = failure.failedAt
        val error = failure.error
        val parked = failure.parked
    }

    @GetMapping("/failures")
    fun failures(@RequestParam projection: String, @RequestParam after: UUID?) =
        json(projections.failures(ProjectionId.parse(projection), after, limit = 50).map(::FailureView))

    class MigrationView(val name: String, val storeState: StoreState, val replication: ProjectionView?)

    @GetMapping("/migrations")
    fun migrations() = json(migrations.values.map { migration ->
        val (state, replication) = migration.status()
        MigrationView(migration.name, state, replication?.let(::ProjectionView))
    })

    @GetMapping("/log")
    fun log(@RequestParam before: Long?) = json(administration.log(before))

    class ProjectionCommand(val projection: String, val action: ProjectionAction, val stream: String?, val toVersion: Long?)

    @PostMapping("/projections")
    fun act(@RequestBody body: ByteArray, request: HttpServletRequest) {
        val command = read<ProjectionCommand>(body)
        val details = listOfNotNull(command.projection, command.stream, command.toVersion?.let { "to version $it" })
        logged(request, command.action.name, details.joinToString(" ")) {
            val stream = command.stream?.let(StreamId::parse)
            command.action.execute(projections, ProjectionId.parse(command.projection), stream, command.toVersion)
        }
    }

    class EraseCommand(val stream: String)

    @PostMapping("/erase")
    fun erase(@RequestBody body: ByteArray, request: HttpServletRequest) {
        val stream = read<EraseCommand>(body).stream
        logged(request, "ERASE", stream) {
            checkNotNull(eraser) { "The application has no PersonalDataEraser" }.erase(StreamId.parse(stream))
        }
    }

    class CutOverCommand(val migration: String)

    @PostMapping("/cut-over")
    fun cutOver(@RequestBody body: ByteArray, request: HttpServletRequest) {
        val name = read<CutOverCommand>(body).migration
        logged(request, "CUT_OVER", name) {
            requireNotNull(migrations[name]) { "Unknown migration '$name'" }.cutOver()
        }
    }

    private fun logged(request: HttpServletRequest, action: String, target: String, block: () -> Unit) {
        val username = request.userPrincipal.name
        try {
            block()
        } catch (e: Exception) {
            administration.log(username, action, target, e.message ?: e.toString())
            throw e
        }
        administration.log(username, action, target)
    }

    @ExceptionHandler(IllegalArgumentException::class, IllegalStateException::class)
    fun refused(e: RuntimeException): ProblemDetail =
        ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_CONTENT, e.message ?: "Not possible")

    @ExceptionHandler
    fun unreadable(e: MethodArgumentTypeMismatchException): ProblemDetail =
        ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "'${e.value}' is not a valid ${e.name}")

    @ExceptionHandler
    fun tooSlow(e: QueryTimeoutException): ProblemDetail = ProblemDetail.forStatusAndDetail(
        HttpStatus.GATEWAY_TIMEOUT, "The search took longer than ${PostgresAdministration.TIMEOUT_SECONDS} seconds. Narrow it down.",
    )
}
