export type Line = { kind: 'same' | 'added' | 'removed'; text: string };

const MAX_CELLS = 4_000_000;

/** Line by line, based on the longest common subsequence. */
export function diffLines(before: string, after: string): Line[] {
	const a = before.split('\n');
	const b = after.split('\n');
	let start = 0;
	while (start < a.length && start < b.length && a[start] === b[start]) start++;
	let end = 0;
	while (end < a.length - start && end < b.length - start && a[a.length - 1 - end] === b[b.length - 1 - end]) end++;

	const line = (kind: Line['kind']) => (text: string): Line => ({ kind, text });
	const middle = diffMiddle(a.slice(start, a.length - end), b.slice(start, b.length - end));
	return [...a.slice(0, start).map(line('same')), ...middle, ...a.slice(a.length - end).map(line('same'))];
}

function diffMiddle(a: string[], b: string[]): Line[] {
	const removed = a.map((text): Line => ({ kind: 'removed', text }));
	const added = b.map((text): Line => ({ kind: 'added', text }));
	if (a.length * b.length > MAX_CELLS) return [...removed, ...added];

	const width = b.length + 1;
	const common = new Uint32Array((a.length + 1) * width);
	const at = (i: number, j: number) => common[i * width + j] ?? 0;
	for (let i = a.length - 1; i >= 0; i--) {
		for (let j = b.length - 1; j >= 0; j--) {
			common[i * width + j] = a[i] === b[j] ? at(i + 1, j + 1) + 1 : Math.max(at(i + 1, j), at(i, j + 1));
		}
	}
	const lines: Line[] = [];
	let i = 0;
	let j = 0;
	while (i < a.length && j < b.length) {
		if (a[i] === b[j]) {
			lines.push({ kind: 'same', text: a[i]! });
			i++;
			j++;
		} else if (at(i + 1, j) >= at(i, j + 1)) lines.push(removed[i++]!);
		else lines.push(added[j++]!);
	}
	return [...lines, ...removed.slice(i), ...added.slice(j)];
}
