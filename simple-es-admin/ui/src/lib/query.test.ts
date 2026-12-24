import { expect, test } from 'vitest';
import { readQuery, writeQuery } from './query';

test('filters survive a round trip through the address', () => {
	const filter = { type: 'money deposited', correlationId: 'a&b=c?#d', from: '2026-01-02T03:04' };
	expect(readQuery('#/events' + writeQuery(filter))).toEqual(filter);
});

test('empty filters are left out', () => {
	expect(writeQuery({ type: ' ', id: undefined, version: null })).toBe('');
	expect(readQuery('#/events')).toEqual({});
});
