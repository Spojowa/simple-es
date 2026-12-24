<script lang="ts">
	import type { Projection } from './api';

	let { projection }: { projection: Projection } = $props();
</script>

<span class={['tag', projection.state === 'LIVE' && 'good']}>{projection.state.toLowerCase()}</span>
{#if projection.paused}<span class="tag warn">paused</span>{/if}
{#if !projection.backfilled && projection.state !== 'RETIRED'}<span class="tag">reading history</span>{/if}
