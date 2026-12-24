<script lang="ts">
	import { get, type LogEntry } from '#lib/api.ts';
	import { time } from '#lib/format.ts';
	import Pages from '#lib/Pages.svelte';
</script>

<h1>Log</h1>
<p class="quiet">What administrators have done in this interface.</p>
<Pages key="" load={(last?: LogEntry) => get<LogEntry[]>('log', { before: last?.id })}>
	{#snippet list(entries: LogEntry[])}
		<div class="scroll">
			<table>
				<thead><tr><th>Time</th><th>User</th><th>Action</th><th>Target</th><th>Result</th></tr></thead>
				<tbody>
					{#each entries as entry (entry.id)}
						<tr>
							<td>{time(entry.occurredAt)}</td>
							<td>{entry.username}</td>
							<td>{entry.action.toLowerCase().replace('_', ' ')}</td>
							<td class="mono">{entry.target}</td>
							<td>{#if entry.error}<span class="tag bad">refused</span> {entry.error}{:else}<span class="tag good">done</span>{/if}</td>
						</tr>
					{/each}
				</tbody>
			</table>
		</div>
	{/snippet}
</Pages>
