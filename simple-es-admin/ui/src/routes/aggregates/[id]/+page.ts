import { get, type Stream } from '#lib/api.ts';
import { error } from '@sveltejs/kit';
import type { PageLoad } from './$types';

export const load: PageLoad = async ({ params }) => {
	try {
		return await get<{ stream: Stream; hasState: boolean }>('aggregate', { id: params.id });
	} catch (e) {
		error(404, (e as Error).message);
	}
};
