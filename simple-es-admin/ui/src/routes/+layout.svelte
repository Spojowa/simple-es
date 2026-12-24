<script lang="ts">
	import '../app.css';
	import { page } from '$app/state';

	let { data, children } = $props();

	const links = $derived([
		['aggregates', 'Aggregates'],
		['events', 'Events'],
		['projections', 'Projections'],
		...(data.info.hasMigrations ? [['migrations', 'Migrations']] : []),
		['log', 'Log']
	]);
	const current = $derived(page.route.id?.split('/')[1]);
</script>

<header>
	<strong>simple-es</strong>
	<nav>
		{#each links as [path, name] (path)}
			<a href="#/{path}" aria-current={current === path ? 'page' : undefined}>{name}</a>
		{/each}
	</nav>
	<span class="quiet">{data.info.username ?? 'local'}{data.info.canAct ? '' : ' · read-only'}</span>
</header>
<main>{@render children()}</main>

<style>
	header { display: flex; flex-wrap: wrap; gap: 0.5rem 1.5rem; align-items: center; padding: 0.6rem 1.25rem; border-bottom: 1px solid var(--line); background: var(--panel); }
	nav { display: flex; flex-wrap: wrap; gap: 0.25rem; flex: 1; }
	nav a { padding: 0.25rem 0.7rem; border-radius: 6px; text-decoration: none; color: var(--text); }
	nav a[aria-current] { background: var(--back); box-shadow: 0 0 0 1px var(--line); font-weight: 600; }
	main { padding: 1.25rem; max-width: 90rem; margin: auto; }
</style>
