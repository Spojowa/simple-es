package io.simplees.examples.migration

import io.simplees.core.Aggregate
import io.simplees.core.NewEvent
import io.simplees.core.RecordedEvent
import io.simplees.core.eventTypes
import io.simplees.core.requireRule

sealed interface ParcelCommand
data class SendParcel(val recipient: String) : ParcelCommand
data class ScanParcel(val depot: String) : ParcelCommand

sealed interface ParcelEvent
data class ParcelSent(val recipient: String) : ParcelEvent
data class ParcelScanned(val depot: String) : ParcelEvent

/** Written every few minutes by an earlier release. Nothing has ever used it, and it fills most of the store. */
data class LocationPinged(val latitude: Double, val longitude: Double) : ParcelEvent

data class ParcelState(val recipient: String? = null, val scans: List<String> = emptyList())

object Parcel : Aggregate<ParcelCommand, ParcelState, ParcelEvent> {
    override val name = "parcel"
    override val initialState = ParcelState()

    override fun decide(command: ParcelCommand, state: ParcelState): List<ParcelEvent> {
        requireRule((state.recipient == null) == (command is SendParcel)) { "A parcel is sent once, then scanned" }
        return when (command) {
            is SendParcel -> listOf(ParcelSent(command.recipient))
            is ScanParcel -> listOf(ParcelScanned(command.depot))
        }
    }

    override fun evolve(state: ParcelState, event: ParcelEvent) = when (event) {
        is ParcelSent -> state.copy(recipient = event.recipient)
        is ParcelScanned -> state.copy(scans = state.scans + event.depot)
        is LocationPinged -> state
    }
}

val parcelEvents = eventTypes {
    event<ParcelSent>("parcel-sent")
    event<ParcelScanned>("parcel-scanned")
    event<LocationPinged>("location-pinged")
}

/** What the new store receives for each event of the old one. */
fun withoutPings(original: RecordedEvent<Any>): List<NewEvent<Any>> =
    if (original.event is LocationPinged) emptyList() else listOf(original.toNewEvent())
