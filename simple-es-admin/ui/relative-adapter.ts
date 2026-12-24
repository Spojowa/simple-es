import adapterStatic from '@sveltejs/adapter-static';
import type { Adapter } from '@sveltejs/kit';
import { createHash } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';

/**
 * Makes the page find its files under any path. SvelteKit writes absolute addresses into it, even though everything it
 * loads later is relative. The hash that allows the inline script to run has to follow.
 */
export default function relativeAdapter(): Adapter {
	const adapter = adapterStatic();
	return {
		...adapter,
		async adapt(builder) {
			await adapter.adapt(builder);
			const page = readFileSync('build/index.html', 'utf8').replaceAll('"/_app/', '"./_app/');
			const script = /<script>([\s\S]*?)<\/script>/.exec(page)?.[1];
			if (!script) throw new Error('The page has no inline script; is this adapter still needed?');
			const hash = createHash('sha256').update(script).digest('base64');
			writeFileSync('build/index.html', page.replace(/'sha256-[^']+'/, `'sha256-${hash}'`));
		}
	};
}
