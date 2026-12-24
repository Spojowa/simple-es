package io.simplees.admin

import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.http.HttpMethod
import org.springframework.web.servlet.HandlerInterceptor
import java.net.InetAddress

/**
 * Decides who may use the interface, whatever the rules of the application say about its path.
 *
 * Roles are asked for through the servlet API, which Spring Security implements.
 */
internal class AdminAccess(private val properties: SimpleEsAdminProperties, val secured: Boolean) : HandlerInterceptor {
    override fun preHandle(request: HttpServletRequest, response: HttpServletResponse, handler: Any): Boolean {
        response.setHeader("X-Frame-Options", "DENY")
        response.setHeader("X-Content-Type-Options", "nosniff")
        response.setHeader("Referrer-Policy", "no-referrer")
        val api = request.requestURI.startsWith("${request.contextPath}${properties.path}/api/")
        if (api) response.setHeader("Cache-Control", "no-store")

        val reading = request.method == HttpMethod.GET.name() || request.method == HttpMethod.HEAD.name()
        when {
            reading && canView(request) -> return true
            // Browsers do not let other sites send this header, so they cannot act in the name of an administrator.
            !reading && canAct(request) && request.getHeader(REQUEST_HEADER) != null -> return true
            request.userPrincipal != null || !secured -> response.sendError(HttpServletResponse.SC_FORBIDDEN)
            api -> response.sendError(HttpServletResponse.SC_UNAUTHORIZED)
            // Sends the browser to the login of the application.
            else -> request.authenticate(response)
        }
        return false
    }

    fun canAct(request: HttpServletRequest) = secured && request.isUserInRole(properties.adminRole)

    private fun canView(request: HttpServletRequest) =
        if (secured) request.isUserInRole(properties.viewerRole) || canAct(request) else isLocal(request)

    /** A proxy on this machine also connects from here, but it adds headers or asks for another host. */
    private fun isLocal(request: HttpServletRequest) =
        InetAddress.getByName(request.remoteAddr).isLoopbackAddress &&
            request.serverName in LOCAL_NAMES &&
            FORWARDING_HEADERS.none { request.getHeader(it) != null }

    companion object {
        const val REQUEST_HEADER = "X-Simple-ES"
        private val LOCAL_NAMES = setOf("localhost", "127.0.0.1", "[::1]", "::1")
        private val FORWARDING_HEADERS = listOf("Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Real-IP", "Via")
    }
}
