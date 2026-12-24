<script lang="ts">
	import { get, post, type Migration } from '#lib/api.ts';
	import Confirm from '#lib/Confirm.svelte';
	import { age } from '#lib/format.ts';
	import ProjectionState from '#lib/ProjectionState.svelte';

	let { data } = $props();
	let migrations = $state.raw<Migration[]>();
	let error = $state('');
	let confirm: Confirm;

	async function refresh() {
		try {
			migrations = await get<Migration[]>('migrations');
			error = '';
		} catch (e) {
			error = (e as Error).message;
		}
	}

	$effect(() => {
		refresh();
		const timer = setInterval(() => document.hidden || refresh(), 5000);
		return () => clearInterval(timer);
	});

	const cutOver = (migration: Migration) =>
		confirm.ask({
			title: `Switch to the new store: ${migration.name}`,
			text: 'Writes are refused for a moment while the last events are copied. Then the application uses the new store. There is no way back without a backup, because new events exist only there.',
			button: 'Switch',
			danger: true,
			phrase: migration.name,
			run: () => post('cut-over', { migration: migration.name })
		});
</script>

<h1>Migrations</h1>
{#if error}<p class="error" role="alert">{error}</p>{/if}
{#each migrations ?? [] as migration (migration.name)}
	{const replication = $derived(migration.replication)}
	<h2>{migration.name}</h2>
	<p>Old store: <span class="tag">{migration.storeState.toLowerCase()}</span></p>
	{#if replication}
		<p>
			Copying: <ProjectionState projection={replication} />
			{replication.pendingTasks} waiting{replication.oldestPendingAt ? `, the oldest for ${age(replication.oldestPendingAt)}` : ''},
			{replication.failedStreams} failed. <a href="#/projections">Start, pause or retry</a>
		</p>
	{:else}
		<p class="quiet">Not started: no instance has registered the replication.</p>
	{/if}
	{#if data.info.canAct && migration.storeState !== 'MIGRATED'}
		<button disabled={!replication?.backfilled} onclick={() => cutOver(migration)}>Switch to the new store…</button>
	{/if}
{/each}

<Confirm bind:this={confirm} ondone={refresh} />
