/**
 * The firing rule of the net player: untimed and priority-blind, as the proofs are (libpetri's
 * verification expands every enabled transition whatever its priority).
 *
 * - **Enabled** (libpetri CORE-022, IO-001..004): every input place holds the arc's required
 *   count (one 1, exactly n, all 1, atLeast n), no inhibitor place holds a token, every read
 *   place does.
 * - **Firing** consumes the inputs (exactly n, or every token for all and atLeast) and clears the
 *   reset places. A split transition then holds one token on `inflight:<name>` until its
 *   `complete:<name>` step deposits the outputs; any other deposits them at once.
 * - **Outcomes**: an output tree has one outcome per way through its xor branches, numbered in
 *   tree order, one token per place. A timeout branch is one of them, as the action may write its
 *   places. On a timeout the timeout child deposits its places, and a forward one token per token
 *   the firing took from its input (IO-014); libpetri adds that outcome last when it differs from
 *   every branch, and so does the player.
 *
 * Pure: `fire.test.ts` replays every libpetri counterexample through it.
 */
import type { Claim, InputArc, Marking, NetJson, OutputSpec, TransitionJson } from './model.js';

export const COMPLETE = 'complete:';
export const INFLIGHT = 'inflight:';

export const count = (m: Marking, place: string): number => m[place] ?? 0;

const required = (a: InputArc): number => (a.kind === 'exactly' || a.kind === 'atLeast' ? a.n : 1);

/** The first condition that holds `t` off in `m`, or null when it is enabled. */
function blocker(t: TransitionJson, m: Marking): string | null {
  const short = t.inputs.find((a) => count(m, a.place) < required(a));
  if (short !== undefined) {
    const n = count(m, short.place);
    return n === 0
      ? `its input place \`${short.place}\` is empty`
      : `its input place \`${short.place}\` holds ${n} token${n === 1 ? '' : 's'}, and it needs ${required(short)}`;
  }
  const inhibitor = t.inhibitors.find((p) => count(m, p) > 0);
  if (inhibitor !== undefined) return `its inhibitor place \`${inhibitor}\` holds a token`;
  const read = t.reads.find((p) => count(m, p) === 0);
  return read === undefined ? null : `its read place \`${read}\` is empty`;
}

export function isEnabled(t: TransitionJson, m: Marking): boolean {
  return blocker(t, m) === null;
}

/** Transitions that may start (or fire) now, in net order. */
export function fireable(net: NetJson, m: Marking): TransitionJson[] {
  return net.transitions.filter((t) => isEnabled(t, m));
}

/** Split transitions with an action in flight, which `complete` may finish. */
export function inFlight(net: NetJson, m: Marking): TransitionJson[] {
  return net.transitions.filter((t) => count(m, INFLIGHT + t.name) > 0);
}

/** The tokens a firing of `t` takes from each input place of `m` (IO-007). */
function taken(t: TransitionJson, m: Marking): Record<string, number> {
  return Object.fromEntries(
    t.inputs.map((a) => [a.place, a.kind === 'all' || a.kind === 'atLeast' ? count(m, a.place) : required(a)]),
  );
}

function branches(o: OutputSpec): string[][] {
  switch (o.type) {
    case 'place':
      return [[o.place]];
    case 'forward':
      return [[o.to]];
    case 'timeout':
      return branches(o.child);
    case 'xor':
      return o.children.flatMap(branches);
    case 'and':
      return o.children.reduce<string[][]>(
        (acc, c) => acc.flatMap((left) => branches(c).map((right) => [...left, ...right])),
        [[]],
      );
  }
}

function timeoutChild(o: OutputSpec): OutputSpec | null {
  if (o.type === 'timeout') return o.child;
  if (o.type === 'place' || o.type === 'forward') return null;
  for (const c of o.children) {
    const found = timeoutChild(c);
    if (found !== null) return found;
  }
  return null;
}

/** What a timeout child deposits: one token per place, a forward one per token taken. */
function onTimeout(o: OutputSpec, took: Readonly<Record<string, number>>): string[] {
  switch (o.type) {
    case 'place':
      return [o.place];
    case 'forward':
      return Array<string>(took[o.from] ?? 0).fill(o.to);
    case 'timeout':
      return onTimeout(o.child, took);
    default:
      return o.children.flatMap((c) => onTimeout(c, took));
  }
}

const bag = (places: readonly string[]): string => JSON.stringify([...places].sort());

/**
 * Each outcome of an output tree: the places it deposits into, one token per entry. Given
 * `took`, the tokens the firing took from each input place, the timeout outcome follows the
 * branches when it differs from all of them (see the module notes).
 */
export function outcomes(o: OutputSpec | null, took?: Readonly<Record<string, number>>): string[][] {
  if (o === null) return [[]];
  const all = branches(o);
  const child = timeoutChild(o);
  if (took === undefined || child === null) return all;
  const late = onTimeout(child, took);
  return all.some((x) => bag(x) === bag(late)) ? all : [...all, late];
}

/**
 * The outcomes of `t` firing in `m`, or, `completing`, of its action in flight completing. `start`
 * lets a split transition forward only `one` inputs, so a completion took one token from each.
 */
export function outcomesOf(t: TransitionJson, m: Marking, completing = false): string[][] {
  return outcomes(t.output, completing ? Object.fromEntries(t.inputs.map((a) => [a.place, 1])) : taken(t, m));
}

function forwards(o: OutputSpec | null): { from: string; to: string }[] {
  if (o === null || o.type === 'place') return [];
  if (o.type === 'forward') return [o];
  if (o.type === 'timeout') return forwards(o.child);
  return o.children.flatMap(forwards);
}

function add(m: Record<string, number>, place: string, n: number): void {
  const next = count(m, place) + n;
  if (next === 0) delete m[place];
  else m[place] = next;
}

function deposit(m: Record<string, number>, t: TransitionJson, branch: number, all: string[][]): void {
  const chosen = all[branch];
  if (chosen === undefined) throw new Error(`${t.name} has no outcome ${branch} (it has ${all.length})`);
  for (const p of chosen) add(m, p, 1);
}

/** Fires `t` (its start, when split) on a copy of `m`. */
export function start(t: TransitionJson, m: Marking, branch = 0): Marking {
  const next: Record<string, number> = { ...m };
  for (const [p, n] of Object.entries(taken(t, m))) add(next, p, -n);
  for (const p of t.resets) delete next[p];
  if (t.split) {
    // The verifier refuses to split a forward of anything but a `one` input (VER-004).
    const bad = forwards(t.output).find((f) => t.inputs.find((a) => a.place === f.from)?.kind !== 'one');
    if (bad !== undefined) throw new Error(`${t.name} forwards ${bad.from}, not a one input, from an action in flight`);
    add(next, INFLIGHT + t.name, 1);
  } else {
    deposit(next, t, branch, outcomesOf(t, m));
  }
  return next;
}

/** Completes one in-flight firing of the split transition `t` on a copy of `m`. */
export function complete(t: TransitionJson, m: Marking, branch = 0): Marking {
  if (count(m, INFLIGHT + t.name) === 0) throw new Error(`${t.name} has nothing in flight`);
  const next: Record<string, number> = { ...m };
  add(next, INFLIGHT + t.name, -1);
  deposit(next, t, branch, outcomesOf(t, m, true));
  return next;
}

/** Why `fire` (a transition or `complete:<name>`) cannot happen in `m`, or null when it can. */
export function refusal(net: NetJson, m: Marking, fire: string): string | null {
  const name = fire.startsWith(COMPLETE) ? fire.slice(COMPLETE.length) : fire;
  const t = net.transitions.find((x) => x.name === name);
  if (t === undefined) return `no transition ${name}`;
  if (fire.startsWith(COMPLETE)) return count(m, INFLIGHT + name) > 0 ? null : `${name} has nothing in flight`;
  return blocker(t, m);
}

/** Applies one step; throws with the refusal when it cannot happen. */
export function step(net: NetJson, m: Marking, fire: string, branch = 0): Marking {
  const why = refusal(net, m, fire);
  if (why !== null) throw new Error(why);
  const name = fire.startsWith(COMPLETE) ? fire.slice(COMPLETE.length) : fire;
  const t = net.transitions.find((x) => x.name === name) as TransitionJson;
  return fire.startsWith(COMPLETE) ? complete(t, m, branch) : start(t, m, branch);
}

/**
 * The places of `m` that hold a token where `claim`, a deadlock_free one, lets none rest
 * (VER-002, VER-014): not a sink, not a marked marker, not a place a marked marker excuses.
 */
export function stranded(net: NetJson, claim: Claim, m: Marking): string[] {
  const excused = new Set(claim.sinks);
  for (const [marker, places] of Object.entries(claim.sinksWhen)) {
    if (count(m, marker) === 0) continue;
    excused.add(marker);
    for (const p of places) excused.add(p);
  }
  return net.places.map((p) => p.name).filter((p) => count(m, p) > 0 && !excused.has(p));
}

export function sameMarking(a: Marking, b: Marking): boolean {
  const keys = new Set([...Object.keys(a), ...Object.keys(b)]);
  return [...keys].every((k) => count(a, k) === count(b, k));
}

/** The outcome of `fire` that turns `before` into `after`, or null when none does. */
export function branchTo(net: NetJson, before: Marking, fire: string, after: Marking): number | null {
  const name = fire.startsWith(COMPLETE) ? fire.slice(COMPLETE.length) : fire;
  const t = net.transitions.find((x) => x.name === name);
  if (t === undefined) return null;
  const n = t.split && !fire.startsWith(COMPLETE) ? 1 : outcomesOf(t, before, fire.startsWith(COMPLETE)).length;
  for (let b = 0; b < n; b += 1) {
    if (sameMarking(step(net, before, fire, b), after)) return b;
  }
  return null;
}
