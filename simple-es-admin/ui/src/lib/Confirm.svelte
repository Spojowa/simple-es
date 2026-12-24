<!-- Asks before an action, runs it, and shows why it was refused. -->
<script lang="ts" module>
	export type Action = {
		title: string;
		text: string;
		button: string;
		danger?: boolean;
		/** Has to be typed in before the action is possible. */
		phrase?: string;
		/** Shown as a field; its value is passed to `run`. */
		number?: { label: string; value: number };
		run: (number?: number) => Promise<void>;
	};
</script>

<script lang="ts">
	let { ondone }: { ondone?: () => void } = $props();

	let dialog: HTMLDialogElement;
	let action = $state.raw<Action>();
	let typed = $state('');
	let number = $state(0);
	let error = $state('');
	let running = $state(false);

	export function ask(next: Action) {
		action = next;
		typed = '';
		number = next.number?.value ?? 0;
		error = '';
		dialog.showModal();
	}

	async function submit(event: SubmitEvent) {
		event.preventDefault();
		if (!action || running) return;
		running = true;
		error = '';
		try {
			await action.run(action.number && number);
			dialog.close();
		} catch (e) {
			error = (e as Error).message;
		} finally {
			running = false;
			ondone?.();
		}
	}
</script>

<dialog bind:this={dialog} oncancel={(e) => running && e.preventDefault()} aria-labelledby="confirm-title">
	{#if action}
		<form onsubmit={submit}>
			<h2 id="confirm-title">{action.title}</h2>
			<p>{action.text}</p>
			{#if action.number}
				<label>{action.number.label}<input type="number" min={action.number.value} required bind:value={number} /></label>
			{/if}
			{#if action.phrase}
				<label>Type <code>{action.phrase}</code> to confirm<input autocomplete="off" bind:value={typed} /></label>
			{/if}
			{#if error}<p class="error" role="alert">{error}</p>{/if}
			<div class="buttons">
				<button type="button" disabled={running} onclick={() => dialog.close()}>Cancel</button>
				<button class={action.danger ? 'danger' : 'primary'} disabled={running || (action.phrase ? typed.trim() !== action.phrase : false)}>
					{running ? 'Working…' : action.button}
				</button>
			</div>
		</form>
	{/if}
</dialog>
