<script lang="ts">
	import { refreshAll } from '$app/navigation';
	import { get, post, type StoredEvent } from '#lib/api.ts';
	import Confirm from '#lib/Confirm.svelte';
	import { diffLines } from '#lib/diff.ts';
	import EventDetails from '#lib/EventDetails.svelte';
	import { time } from '#lib/format.ts';
	import Pages from '#lib/Pages.svelte';

	let { data } = $props();
	const stream = $derived(data.stream);

	// The state after `to`, compared with the one after `from`. Version 0 is the state before the first event.
	let to = $derived(stream.version);
	let from = $derived(Math.max(0, stream.version - 1));
	let compare = $state(false);
	let confirm: Confirm;

	const loadState = (version: number) =>
		get<{ state: string }>('state', { type: stream.type, id: stream.id, version }).then((it) => it.state);

	const states = $derived(data.hasState ? Promise.all([loadState(from), loadState(to)]) : undefined);

	function erase() {
		confirm.ask({
			title: 'Erase personal data',
			text: 'Rewrites the events of this aggregate as the application has defined. The original content is lost for good.',
			button: 'Erase',
			danger: true,
			phrase: stream.id,
			run: () => post('erase', { stream: `${stream.type}/${stream.id}` })
		});
	}
</script>

<h1>{stream.type} <code>{stream.id}</code></h1>
<p>
	Version {stream.version} · created {time(stream.createdAt)}
	{#if stream.generation > 0}· <span class="tag">history rewritten {stream.generation}×</span>{/if}
</p>
{#if data.info.canAct && data.info.canErase}
	<button onclick={erase}>Erase personal data…</button>
{/if}

<h2>State</h2>
{#if states}
	<div class="buttons choice">
		<label>After version<input type="number" min="0" max={stream.version} bind:value={() => to, (v) => (to = v ?? stream.version)} /></label>
		<label class="check"><input type="checkbox" bind:checked={compare} /> Compare with version</label>
		<label><span class="hidden">Compare with version</span><input type="number" min="0" max={stream.version} disabled={!compare} bind:value={() => from, (v) => (from = v ?? 0)} /></label>
	</div>
	{#await states}
		<p class="quiet">Loading…</p>
	{:then [before, after]}
		{#if compare}
			<pre class="diff">{#each diffLines(before, after) as line, i (i)}<span class={line.kind}>{{ same: '  ', added: '+ ', removed: '- ' }[line.kind]}{line.text}
</span>{/each}</pre>
			{#if before === after}<p class="quiet">Both states are the same.</p>{/if}
		{:else}
			<pre>{after}</pre>
		{/if}
	{:catch error}
		<p class="error" role="alert">{error.message}</p>
	{/await}
{:else}
	<p class="quiet">The application has no AggregateRepository for this type, so only the events can be shown.</p>
{/if}

<h2>Versions</h2>
<Pages key="{stream.id}/{stream.generation}/{stream.version}" load={(last?: StoredEvent) => get<StoredEvent[]>('events', { aggregateId: stream.id, before: last?.position })}>
	{#snippet list(events: StoredEvent[])}
		{#each events as event (event.id)}
			<article class={{ between: compare && event.version > Math.min(from, to) && event.version <= Math.max(from, to) }}>
				<header>
					<strong>{event.version}</strong>
					<span>{event.type}</span>
					<span class="quiet">{time(event.recordedAt)}</span>
					{#if data.hasState}
						<button class="link" onclick={() => { to = event.version; from = event.version - 1; compare = true; }}>What it changed</button>
					{/if}
				</header>
				<EventDetails {event} />
			</article>
		{/each}
	{/snippet}
</Pages>

<Confirm bind:this={confirm} ondone={refreshAll} />

<style>
	h1 code { font-size: 0.8em; overflow-wrap: anywhere; }
	.choice { align-items: end; margin-bottom: 0.6rem; }
	.choice input[type='number'] { width: 7rem; }
	.check { display: flex; gap: 0.4rem; align-items: center; padding: 0.4rem 0; color: var(--text); }
	.check input { width: auto; height: auto; margin: 0; }
	.hidden { position: absolute; clip-path: inset(50%); width: 1px; height: 1px; overflow: hidden; }
	article { background: var(--panel); border: 1px solid var(--line); border-left-width: 4px; border-radius: 8px; padding: 0.75rem; margin-bottom: 0.6rem; }
	article.between { border-left-color: var(--accent); }
	article header { display: flex; flex-wrap: wrap; gap: 0.25rem 0.9rem; margin-bottom: 0.5rem; }
	.diff span { display: block; white-space: pre; }
	.diff .added { color: var(--good); background: var(--good-back); }
	.diff .removed { color: var(--bad); background: var(--bad-back); }
</style>
