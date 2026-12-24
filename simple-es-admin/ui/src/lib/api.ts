import { writeQuery } from './query';

export type Info = {
	username: string | null;
	canAct: boolean;
	canErase: boolean;
	csrf: { header: string; token: string } | null;
	aggregateTypes: string[];
	eventTypes: string[];
	hasMigrations: boolean;
};
export type Stream = { type: string; id: string; version: number; generation: number; createdAt: string };
export type StoredEvent = {
	id: string;
	aggregateType: string;
	aggregateId: string;
	version: number;
	position: number;
	type: string;
	schemaVersion: number;
	recordedAt: string;
	metadata: string;
	payload: string;
	current: string | null;
	problem: string | null;
};
export type Projection = {
	id: string;
	name: string;
	rollout: 'REBUILD' | 'HANDOVER';
	state: 'BUILDING' | 'STANDBY' | 'LIVE' | 'SUPERSEDED' | 'RETIRED';
	paused: boolean;
	backfilled: boolean;
	pendingTasks: number;
	failedStreams: number;
	oldestPendingAt: string | null;
};
export type Failure = {
	aggregateType: string;
	aggregateId: string;
	handledVersion: number;
	failures: number;
	failedAt: string | null;
	error: string | null;
	parked: boolean;
};
export type Migration = { name: string; storeState: string; replication: Projection | null };
export type LogEntry = { id: number; occurredAt: string; username: string; action: string; target: string; error: string | null };

export const PAGE_SIZE = 50;

// Relative to the page, so it does not matter under which path the application serves it.
export async function get<T>(path: string, query: Record<string, string | number | null | undefined> = {}): Promise<T> {
	const response = await fetch(`api/${path}${writeQuery(query)}`);
	await check(response);
	return response.json();
}

export async function post(path: string, body: unknown): Promise<void> {
	// Asked for every time, because the token changes when the session does.
	const { csrf } = await get<Info>('info');
	const headers: Record<string, string> = { 'Content-Type': 'application/json', 'X-Simple-ES': '1' };
	if (csrf) headers[csrf.header] = csrf.token;
	await check(await fetch(`api/${path}`, { method: 'POST', headers, body: JSON.stringify(body) }));
}

async function check(response: Response) {
	if (response.ok && !response.redirected) return;
	if (response.status === 401 || response.redirected) throw new Error('You are no longer signed in. Reload the page.');
	if (response.status === 403) throw new Error('You are not allowed to do this.');
	const problem = await response.json().catch(() => null);
	throw new Error(problem?.detail ?? `The server answered with status ${response.status}.`);
}
