import adapter from './relative-adapter.ts';
import { sveltekit } from '@sveltejs/kit/vite';
import { defineConfig } from 'vitest/config';

// Hash routes and relative assets let the application serve the interface under any path.
export default defineConfig({
	// The page contains code of others, whose licences ask to be passed on.
	build: { license: { fileName: 'third-party-licenses.md' } },
	plugins: [
		sveltekit({
			adapter: adapter(),
			router: { type: 'hash' },
			paths: { relative: true },
			csp: {
				mode: 'hash',
				directives: {
					'default-src': ['self'],
					'style-src': ['self', 'unsafe-inline'],
					'img-src': ['self', 'data:'],
					'object-src': ['none'],
					'base-uri': ['self']
				}
			}
		})
	],
	server: { proxy: { '/api': 'http://localhost:8080/simple-es' } },
	test: { include: ['src/**/*.test.ts'] }
});
