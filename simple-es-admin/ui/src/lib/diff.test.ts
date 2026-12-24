import { expect, test } from 'vitest';
import { diffLines } from './diff';

const show = (before: string[], after: string[]) =>
	diffLines(before.join('\n'), after.join('\n')).map(({ kind, text }) => ({ same: ' ', added: '+', removed: '-' })[kind] + text);

test('shows changed, added and removed lines', () => {
	expect(show(['a', 'b', 'c'], ['a', 'x', 'c'])).toEqual([' a', '-b', '+x', ' c']);
	expect(show(['a', 'c'], ['a', 'b', 'c', 'd'])).toEqual([' a', '+b', ' c', '+d']);
	expect(show(['a', 'b', 'c', 'd', 'e'], ['b', 'd', 'f'])).toEqual(['-a', ' b', '-c', ' d', '-e', '+f']);
	expect(show(['a', 'a'], ['a'])).toEqual([' a', '-a']);
	expect(show(['a'], ['a'])).toEqual([' a']);
});

test('copes with documents that share nothing', () => {
	const lines = (prefix: string) => Array.from({ length: 5000 }, (_, i) => prefix + i);
	expect(show(lines('a'), lines('b'))).toHaveLength(10_000);
});
