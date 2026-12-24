package io.simplees.examples.versioning

import io.simplees.core.eventTypes

/** The events as the first release of the application wrote them. */
object Before {
    data class CustomerCreated(val name: String, val address: String)
    data class ProfileUpdated(val name: String? = null, val address: String? = null)

    val events = eventTypes {
        event<CustomerCreated>("customer-created")
        event<ProfileUpdated>("profile-updated")
    }
}
