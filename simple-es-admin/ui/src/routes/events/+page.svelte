<script lang="ts">
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { get, type StoredEvent } from '#lib/api.ts';
	import EventDetails from '#lib/EventDetails.svelte';
	import { time } from '#lib/format.ts';
	import Pages from '#lib/Pages.svelte';
	import { readQuery, toInstant, writeQuery } from '#lib/query.ts';

	let { data } = $props();
	const filter = $derived(readQuery(page.url.hash));
	let open = $state<string>();

	function search(event: SubmitEvent & { currentTarget: HTMLFormElement }) {
		event.preventDefault();
		goto('#/events' + writeQuery(Object.fromEntries(new FormData(event.currentTarget)) as Record<string, string>));
	}

	const load = (last?: StoredEvent) =>
		get<StoredEvent[]>('events', { ...filter, from: toInstant(filter.from), to: toInstant(filter.to), before: last?.position });
</script>

<h1>Events</h1>
{#key page.url.hash}
	<form class="filter" onsubmit={search}>
		<label>Type
			<select name="type" value={filter.type ?? ''}>
				<option value="">All</option>
				{#each data.info.eventTypes as type (type)}<option>{type}</option>{/each}
			</select>
		</label>
		<label>Aggregate type
			<select name="aggregateType" value={filter.aggregateType ?? ''}>
				<option value="">All</option>
				{#each data.info.aggregateTypes as type (type)}<option>{type}</option>{/each}
			</select>
		</label>
		<label>Aggregate id<input name="aggregateId" class="mono" value={filter.aggregateId ?? ''} /></label>
		<label>Version<input name="version" type="number" min="1" value={filter.version ?? ''} /></label>
		<label>Event id<input name="id" class="mono" value={filter.id ?? ''} /></label>
		<label>Correlation id<input name="correlationId" class="mono" value={filter.correlationId ?? ''} /></label>
		<label>Recorded from<input name="from" type="datetime-local" value={filter.from ?? ''} /></label>
		<label>Recorded before<input name="to" type="datetime-local" value={filter.to ?? ''} /></label>
		<div class="buttons"><button class="primary">Search</button><a href="#/events">Clear</a></div>
	</form>
{/key}

<Pages key={page.url.hash} {load}>
	{#snippet list(events: StoredEvent[])}
		<div class="scroll">
			<table>
				<thead><tr><th>Type</th><th>Aggregate</th><th class="number">Version</th><th>Recorded</th></tr></thead>
				<tbody>
					{#each events as event (event.id)}
						<tr>
							<td>
								<button class="link" aria-expanded={open === event.id} onclick={() => (open = open === event.id ? undefined : event.id)}>{event.type}</button>
								{#if event.problem}<span class="tag bad">problem</span>{/if}
							</td>
							<td>{event.aggregateType} <a class="mono" href="#/aggregates/{event.aggregateId}">{event.aggregateId}</a></td>
							<td class="number">{event.version}</td>
							<td>{time(event.recordedAt)}</td>
						</tr>
						{#if open === event.id}<tr><td class="details" colspan="4"><EventDetails {event} /></td></tr>{/if}
					{/each}
				</tbody>
			</table>
		</div>
	{/snippet}
</Pages>
