import { get, type Info } from '#lib/api.ts';

export const load = async () => ({ info: await get<Info>('info') });
