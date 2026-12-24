const full = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium' });

export const time = (instant: string | null) => (instant ? full.format(new Date(instant)) : '');

export function age(instant: string | null, now = Date.now()): string {
	if (!instant) return '';
	const seconds = Math.max(0, Math.round((now - Date.parse(instant)) / 1000));
	if (seconds < 120) return `${seconds} s`;
	if (seconds < 7200) return `${Math.round(seconds / 60)} min`;
	if (seconds < 172_800) return `${Math.round(seconds / 3600)} h`;
	return `${Math.round(seconds / 86_400)} days`;
}

export function correlationId(metadata: string): string | undefined {
	return JSON.parse(metadata)['correlation-id'];
}
