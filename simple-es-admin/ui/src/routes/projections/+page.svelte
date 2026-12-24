<script lang="ts">
	import { get, post, type Failure, type Projection } from '#lib/api.ts';
	import Confirm from '#lib/Confirm.svelte';
	import { age, time } from '#lib/format.ts';
	import Pages from '#lib/Pages.svelte';
	import ProjectionState from '#lib/ProjectionState.svelte';

	let { data } = $props();
	let projections = $state.raw<Projection[]>();
	let error = $state('');
	let open = $state<string>();
	let changes = $state(0);
	let confirm: Confirm;

	async function refresh() {
		try {
			projections = await get<Projection[]>('projections');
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

	type Name = 'PAUSE' | 'RESUME' | 'PROMOTE' | 'HANDOVER' | 'RETIRE' | 'RETRY' | 'REPLAY';
	const actions: Record<Name, { label: string; text: string; danger?: boolean; possible: (it: Projection) => boolean }> = {
		RESUME: { label: 'Start', text: 'Processes waiting events from now on.', possible: (it) => it.paused },
		PAUSE: { label: 'Pause', text: 'Events wait until the projection is started again.', possible: (it) => !it.paused },
		RETRY: { label: 'Retry failed', text: 'Tries all failed aggregates again right away.', possible: (it) => it.failedStreams > 0 },
		REPLAY: {
			label: 'Replay',
			text: 'Resets every aggregate and handles all its events again, in place. Until that is done, readers see old and new results side by side. To avoid this, deploy a new version of the projection.',
			danger: true,
			possible: (it) => it.rollout === 'REBUILD'
		},
		PROMOTE: {
			label: 'Make live',
			text: 'Readers use this version from now on. The other version is kept up to date, so you can go back.',
			possible: (it) => it.rollout === 'REBUILD' && it.state !== 'LIVE'
		},
		HANDOVER: {
			label: 'Take over',
			text: 'This version handles all events from now on, and the current one finishes earlier events. This cannot be undone.',
			danger: true,
			possible: (it) => it.state === 'STANDBY'
		},
		RETIRE: {
			label: 'Retire',
			text: 'Stops this version for good and forgets its progress. Its tables stay, and you can delete them afterwards.',
			danger: true,
			possible: (it) => it.state !== 'LIVE'
		}
	};

	function ask(projection: Projection, name: Name) {
		const { label, text, danger } = actions[name];
		confirm.ask({
			title: `${label}: ${projection.id}`,
			text,
			danger,
			button: label,
			phrase: danger ? projection.id : undefined,
			run: () => post('projections', { projection: projection.id, action: name })
		});
	}

	function askOne(projection: Projection, failure: Failure, action: 'RETRY' | 'REPLAY' | 'SKIP') {
		const stream = `${failure.aggregateType}/${failure.aggregateId}`;
		const skip = action === 'SKIP';
		confirm.ask({
			title: `${{ RETRY: 'Retry', REPLAY: 'Replay', SKIP: 'Skip events' }[action]}: ${stream}`,
			text: {
				RETRY: 'Tries again right away, from the event that failed.',
				REPLAY: 'Resets this aggregate and handles all its events again.',
				SKIP: 'The projection never sees the skipped events, so its result can be wrong for this aggregate.'
			}[action],
			danger: skip,
			button: skip ? 'Skip' : 'Continue',
			number: skip ? { label: 'Skip up to and including version', value: failure.handledVersion + 1 } : undefined,
			run: (toVersion) => post('projections', { projection: projection.id, action, stream, toVersion })
		});
	}

	function done() {
		changes++;
		refresh();
	}
</script>

<h1>Projections</h1>
{#if error}<p class="error" role="alert">{error}</p>{/if}
{#if projections}
	<div class="scroll">
		<table>
			<thead>
				<tr><th>Projection</th><th>State</th><th class="number">Waiting</th><th class="number">Oldest</th><th class="number">Failed</th><th></th></tr>
			</thead>
			<tbody>
				{#each projections as projection (projection.id)}
					<tr>
						<td><strong>{projection.id}</strong><br /><span class="quiet">{projection.rollout === 'REBUILD' ? 'read model' : 'side effects'}</span></td>
						<td><ProjectionState {projection} /></td>
						<td class="number">{projection.pendingTasks}</td>
						<td class="number">{age(projection.oldestPendingAt)}</td>
						<td class="number">
							{#if projection.failedStreams > 0}
								<button class="link" aria-expanded={open === projection.id} onclick={() => (open = open === projection.id ? undefined : projection.id)}>
									{projection.failedStreams}
								</button>
							{:else}0{/if}
						</td>
						<td>
							{#if data.info.canAct && projection.state !== 'RETIRED'}
								<div class="buttons">
									{#each Object.entries(actions) as [name, action] (name)}
										{#if action.possible(projection)}<button onclick={() => ask(projection, name as Name)}>{action.label}</button>{/if}
									{/each}
								</div>
							{/if}
						</td>
					</tr>
					{#if open === projection.id}
						<tr>
							<td class="details" colspan="6">
								<Pages key="{projection.id}/{projection.failedStreams}/{changes}" load={(last?: Failure) => get<Failure[]>('failures', { projection: projection.id, after: last?.aggregateId })}>
									{#snippet list(failures: Failure[])}
										{#each failures as failure (failure.aggregateId)}
											<section>
												<p>
													{failure.aggregateType} <a class="mono" href="#/aggregates/{failure.aggregateId}">{failure.aggregateId}</a>
													after version {failure.handledVersion} · {failure.failures} attempts{failure.failedAt ? `, last ${time(failure.failedAt)}` : ''}
													<span class="tag {failure.parked ? 'bad' : 'warn'}">{failure.parked ? 'given up' : 'will be retried'}</span>
												</p>
												{#if failure.error}<pre>{failure.error}</pre>{/if}
												{#if data.info.canAct}
													<div class="buttons">
														<button onclick={() => askOne(projection, failure, 'RETRY')}>Retry</button>
														{#if projection.rollout === 'REBUILD'}<button onclick={() => askOne(projection, failure, 'REPLAY')}>Replay</button>{/if}
														<button onclick={() => askOne(projection, failure, 'SKIP')}>Skip events…</button>
													</div>
												{/if}
											</section>
										{/each}
									{/snippet}
								</Pages>
							</td>
						</tr>
					{/if}
				{:else}
					<tr><td colspan="6" class="quiet">The application has no projections.</td></tr>
				{/each}
			</tbody>
		</table>
	</div>
{:else if !error}
	<p class="quiet">Loading…</p>
{/if}

<Confirm bind:this={confirm} ondone={done} />

<style>
	section { margin-bottom: 1rem; }
	section pre { max-height: 14rem; margin-bottom: 0.5rem; }
	section p { margin: 0 0 0.4rem; }
</style>
