<script lang="ts">
	import type { StoredEvent } from './api';
	import { correlationId } from './format';
	import { writeQuery } from './query';

	let { event }: { event: StoredEvent } = $props();
	// The first event of a chain has none; the others refer to it by its id.
	const correlation = $derived(correlationId(event.metadata) ?? event.id);
</script>

{#if event.problem}<p class="error">{event.problem}</p>{/if}
<div class="columns">
	<section>
		<h4>{event.current ? `Stored, schema version ${event.schemaVersion}` : 'Content'}</h4>
		<pre>{event.payload}</pre>
	</section>
	{#if event.current}
		<section>
			<h4>As the application sees it</h4>
			<pre>{event.current}</pre>
		</section>
	{/if}
	<section>
		<h4>Metadata</h4>
		<pre>{event.metadata}</pre>
	</section>
</div>
<p class="quiet">
	Event <code>{event.id}</code> · position {event.position} · schema version {event.schemaVersion}
	· <a href="#/events{writeQuery({ correlationId: correlation })}">Related events</a>
</p>
