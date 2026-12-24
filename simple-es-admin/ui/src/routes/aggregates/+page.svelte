<script lang="ts">
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { get, type Stream } from '#lib/api.ts';
	import { time } from '#lib/format.ts';
	import Pages from '#lib/Pages.svelte';
	import { readQuery, toInstant, writeQuery } from '#lib/query.ts';

	let { data } = $props();
	const filter = $derived(readQuery(page.url.hash));

	function search(event: SubmitEvent & { currentTarget: HTMLFormElement }) {
		event.preventDefault();
		goto('#/aggregates' + writeQuery(Object.fromEntries(new FormData(event.currentTarget)) as Record<string, string>));
	}

	const load = (last?: Stream) =>
		get<Stream[]>('aggregates', {
			...filter,
			from: toInstant(filter.from),
			to: toInstant(filter.to),
			beforeTime: last?.createdAt,
			beforeId: last?.id
		});
</script>

<h1>Aggregates</h1>
{#key page.url.hash}
	<form class="filter" onsubmit={search}>
		<label>Type
			<select name="type" value={filter.type ?? ''}>
				<option value="">All</option>
				{#each data.info.aggregateTypes as type (type)}<option>{type}</option>{/each}
			</select>
		</label>
		<label>Id<input name="id" class="mono" value={filter.id ?? ''} /></label>
		<label>Created from<input name="from" type="datetime-local" value={filter.from ?? ''} /></label>
		<label>Created before<input name="to" type="datetime-local" value={filter.to ?? ''} /></label>
		<div class="buttons"><button class="primary">Search</button><a href="#/aggregates">Clear</a></div>
	</form>
{/key}

<Pages key={page.url.hash} {load}>
	{#snippet list(streams: Stream[])}
		<div class="scroll">
			<table>
				<thead><tr><th>Type</th><th>Id</th><th class="number">Version</th><th>Created</th></tr></thead>
				<tbody>
					{#each streams as stream (stream.id)}
						<tr>
							<td>{stream.type}</td>
							<td class="mono"><a href="#/aggregates/{stream.id}">{stream.id}</a></td>
							<td class="number">{stream.version}</td>
							<td>{time(stream.createdAt)}</td>
						</tr>
					{/each}
				</tbody>
			</table>
		</div>
	{/snippet}
</Pages>
