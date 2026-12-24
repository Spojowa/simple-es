<!-- Loads pages of a list, starting again whenever `key` changes. -->
<script lang="ts" generics="T">
	import type { Snippet } from 'svelte';
	import { PAGE_SIZE } from './api';

	let { key, load, list }: { key: string; load: (last?: T) => Promise<T[]>; list: Snippet<[T[]]> } = $props();

	let items = $state.raw<T[]>([]);
	let more = $state(false);
	let loading = $state(true);
	let error = $state('');
	let request = 0;

	async function next(last?: T) {
		const mine = ++request;
		loading = true;
		error = '';
		try {
			const page = await load(last);
			if (mine !== request) return; // The filter has changed meanwhile.
			items = last === undefined ? page : [...items, ...page];
			more = page.length === PAGE_SIZE;
		} catch (e) {
			if (mine === request) error = (e as Error).message;
		} finally {
			if (mine === request) loading = false;
		}
	}

	$effect(() => {
		void key;
		items = [];
		more = false;
		next();
	});
</script>

{#if items.length}{@render list(items)}{/if}
{#if error}
	<p class="error" role="alert">{error}</p>
{:else if loading}
	<p class="quiet">Loading…</p>
{:else if !items.length}
	<p class="quiet">Nothing found.</p>
{/if}
{#if more && !loading}
	<button onclick={() => next(items.at(-1))}>Load more</button>
{/if}
