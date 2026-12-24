/** Filters live in the address, behind the route: `#/events?type=x`. That way they can be bookmarked and shared. */
export function readQuery(hash: string): Record<string, string> {
	const start = hash.indexOf('?');
	return start < 0 ? {} : Object.fromEntries(new URLSearchParams(hash.slice(start + 1)));
}

export function writeQuery(values: Record<string, string | number | null | undefined>): string {
	const query = new URLSearchParams();
	for (const [name, value] of Object.entries(values)) {
		const text = String(value ?? '').trim();
		if (text) query.set(name, text);
	}
	return query.size ? `?${query}` : '';
}

/** What a date field contains is local time; the server expects UTC. */
export const toInstant = (local: string | undefined) => (local ? new Date(local).toISOString() : undefined);
