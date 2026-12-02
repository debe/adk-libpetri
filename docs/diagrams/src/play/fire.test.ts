/**
 * The player's firing rule against libpetri: every counterexample in `docs/play/nets` (markings
 * from libpetri's verifier, an independent oracle) replays step by step to libpetri's own markings, and every
 * story step can fire. Both ways round, in every marking a showcase can reach (and in a net with
 * every kind of arc), the player can take exactly the steps libpetri's untimed state-class graph
 * takes, to the same markings. Run: `npm run play:test`.
 */
import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  all, and, atLeast, exactly, forwardInput, type In, one, type Out, outPlace, PetriNet, type Place, place, timeout,
  Transition, transform, xor,
} from 'libpetri';
import { MarkingState, splitInFlight, StateClassGraph } from 'libpetri/verification';

import { branchTo, COMPLETE, fireable, inFlight, outcomes, outcomesOf, refusal, sameMarking, start, step, stranded } from './fire.js';
import type { Claim, InputArc, Marking, NetJson, OutputSpec, Showcase, TransitionJson } from './model.js';

const NETS = fileURLToPath(new URL('../../../play/nets/', import.meta.url));
const showcases: Showcase[] = readdirSync(NETS)
  .filter((f) => f.endsWith('.json'))
  .map((f) => JSON.parse(readFileSync(join(NETS, f), 'utf8')) as Showcase);

test('there are showcases to check', () => {
  assert.ok(showcases.length > 0);
});

for (const s of showcases) {
  for (const track of s.tracks) {
    if (track.id === 'counterexample') {
      test(`${s.slug}: the counterexample to "${track.claim}" replays to libpetri's markings`, () => {
        assert.ok(sameMarking(track.markings[0] ?? {}, s.initial), 'starts from the initial marking');
        track.fires.forEach((fire, i) => {
          const before = track.markings[i] ?? {};
          const after = track.markings[i + 1] ?? {};
          assert.equal(refusal(s.net, before, fire), null, `step ${i + 1} ${fire}`);
          assert.notEqual(branchTo(s.net, before, fire, after), null, `step ${i + 1} ${fire} reaches libpetri's marking`);
        });
      });
    } else {
      test(`${s.slug}: every story step fires`, () => {
        let m = s.initial;
        for (const [i, x] of track.steps.entries()) {
          assert.equal(refusal(s.net, m, x.fire), null, `step ${i + 1} ${x.fire}`);
          m = step(s.net, m, x.fire, x.branch);
        }
      });
    }
  }
}

// -- libpetri's state-class graph as the oracle --------------------------------------------------

/** `net` as a libpetri net, arc for arc. */
function libpetriNet(net: NetJson): PetriNet {
  const places = new Map<string, Place<unknown>>();
  const at = (name: string): Place<unknown> => {
    const p = places.get(name) ?? place<unknown>(name);
    places.set(name, p);
    return p;
  };
  const input = (a: InputArc): In =>
    a.kind === 'one' ? one(at(a.place)) : a.kind === 'all' ? all(at(a.place))
      : a.kind === 'exactly' ? exactly(a.n, at(a.place)) : atLeast(a.n, at(a.place));
  const output = (o: OutputSpec): Out => {
    switch (o.type) {
      case 'place': return outPlace(at(o.place));
      case 'and': return and(...o.children.map(output));
      case 'xor': return xor(...o.children.map(output));
      case 'timeout': return timeout(o.afterMs, output(o.child));
      case 'forward': return forwardInput(at(o.from), at(o.to));
    }
  };
  const b = PetriNet.builder('player');
  for (const p of net.places) b.place(at(p.name));
  for (const t of net.transitions) {
    // The graph never runs an action; libpetri only checks that one could produce the outputs.
    const tb = Transition.builder(t.name).priority(t.priority).inputs(...t.inputs.map(input)).action(transform(() => null));
    for (const p of t.reads) tb.read(at(p));
    for (const p of t.inhibitors) tb.inhibitor(at(p));
    for (const p of t.resets) tb.reset(at(p));
    if (t.output !== null) tb.outputs(output(t.output));
    b.transition(tb.build());
  }
  return b.build();
}

const markingOf = (m: MarkingState): Marking =>
  Object.fromEntries(m.placesWithTokens().map((p) => [p.name, m.tokens(p)]));

/**
 * Every class of libpetri's untimed state-class graph from `initial`, on the net split as libpetri
 * splits it: the player can take exactly the steps libpetri can (`complete:<t>` for a completion),
 * and each step's outcomes are libpetri's successor markings. Returns the number of classes.
 */
function agreesWithLibpetri(net: NetJson, initial: Marking): number {
  const atomic = libpetriNet(net);
  const split = splitInFlight(atomic);
  assert.notEqual(split.type, 'refused');
  const lpNet = split.type === 'split' ? split.net : atomic;
  const splitNames = split.type === 'split' ? [...split.split].sort() : [];
  assert.deepEqual(splitNames, net.transitions.filter((t) => t.split).map((t) => t.name).sort(), 'split set');
  const placeOf = new Map([...lpNet.places].map((p) => [p.name, p]));
  const m0 = MarkingState.builder();
  for (const [name, n] of Object.entries(initial)) m0.tokens(placeOf.get(name) as Place<unknown>, n);
  const graph = StateClassGraph.build(lpNet, m0.build(), 200_000, undefined, undefined, { untimed: true });
  assert.ok(graph.isComplete(), 'the graph is finite');
  const key = (m: Marking): string => JSON.stringify(Object.entries(m).filter(([, n]) => n > 0).sort());
  for (const sc of graph.stateClasses()) {
    const m = markingOf(sc.marking);
    const theirs = [...graph.enabledTransitions(sc)].map((t) => t.name).sort();
    const ours = [...fireable(net, m).map((t) => t.name), ...inFlight(net, m).map((t) => COMPLETE + t.name)].sort();
    assert.deepEqual(ours, theirs, `steps enabled in ${key(m)}`);
    for (const [t, edges] of graph.outgoingBranchEdges(sc)) {
      const completing = t.name.startsWith(COMPLETE);
      const tj = net.transitions.find((x) => x.name === t.name.replace(COMPLETE, '')) as TransitionJson;
      const routes = tj.split && !completing ? 1 : outcomesOf(tj, m, completing).length;
      const after = new Set(Array.from({ length: routes }, (_, b) => key(step(net, m, t.name, b))));
      assert.deepEqual(after, new Set(edges.map((e) => key(markingOf(e.target.marking)))), `${t.name} from ${key(m)}`);
    }
  }
  return graph.size();
}

for (const s of showcases) {
  test(`${s.slug}: the player steps as libpetri does in every marking it can reach`, () => {
    assert.ok(agreesWithLibpetri(s.net, s.initial) > 1);
    // Play mode can inject: also start with one more token on each environment place.
    const more = { ...s.initial };
    for (const p of s.net.places) if (p.env) more[p.name] = (more[p.name] ?? 0) + 1;
    agreesWithLibpetri(s.net, more);
  });
}

const arc = (place: string, kind: InputArc['kind'] = 'one', n = 1): InputArc => ({ place, kind, n });
const bare = { reads: [], inhibitors: [], resets: [], priority: 0, timing: null, split: false, action: 'move' } as const;

/**
 * One transition per kind of arc: read, all, exactly with a forwarding timeout, atLeast, and an
 * inhibitor with a reset, whose tests of `d` and `s` make `drain` and `most` split.
 */
const arcs: NetJson = {
  places: ['a', 'g', 'b', 'q', 'd', 'done', 'retry', 'r', 's', 'out'].map((name) => ({ name, id: `p_${name}`, env: false })),
  transitions: [
    { ...bare, name: 'gate', id: 't_gate', inputs: [arc('a')], reads: ['g'], output: { type: 'place', place: 'b' } },
    { ...bare, name: 'drain', id: 't_drain', inputs: [arc('q', 'all')], output: { type: 'place', place: 'd' }, split: true },
    {
      ...bare, name: 'batch', id: 't_batch', inputs: [arc('q', 'exactly', 2)],
      output: { type: 'xor', children: [{ type: 'place', place: 'done' }, { type: 'timeout', afterMs: 5000, child: { type: 'forward', from: 'q', to: 'retry' } }] },
    },
    { ...bare, name: 'most', id: 't_most', inputs: [arc('r', 'atLeast', 2)], output: { type: 'place', place: 's' }, split: true },
    { ...bare, name: 'quiet', id: 't_quiet', inputs: [arc('b')], inhibitors: ['d'], resets: ['s'], output: { type: 'place', place: 'out' } },
  ],
};

test('a read arc holds a transition off until its place holds a token, and keeps the token', () => {
  assert.equal(refusal(arcs, { a: 1 }, 'gate'), 'its read place `g` is empty');
  assert.deepEqual(step(arcs, { a: 1, g: 1 }, 'gate'), { g: 1, b: 1 });
});

test('all drains every token, exactly(n) needs n and takes n', () => {
  assert.deepEqual(step(arcs, step(arcs, { q: 3 }, 'drain'), 'complete:drain'), { d: 1 });
  assert.equal(refusal(arcs, { q: 1 }, 'batch'), 'its input place `q` holds 1 token, and it needs 2');
  assert.equal(refusal(arcs, {}, 'batch'), 'its input place `q` is empty');
  assert.deepEqual(step(arcs, { q: 3 }, 'batch'), { q: 1, done: 1 });
});

test('a forward deposits one token per token the firing took (IO-014)', () => {
  const batch = arcs.transitions[2]!;
  assert.deepEqual(outcomesOf(batch, { q: 3 }), [['done'], ['retry'], ['retry', 'retry']]);
  assert.deepEqual(step(arcs, { q: 3 }, 'batch', 2), { q: 1, retry: 2 });
  assert.deepEqual(outcomes(batch.output), [['done'], ['retry']]);
});

test('a split transition may not forward an input other than one, as libpetri refuses to split it', () => {
  const t = { ...arcs.transitions[2]!, split: true };
  assert.throws(() => start(t, { q: 2 }), /forwards q/);
  assert.deepEqual(start({ ...t, inputs: [arc('q')] }, { q: 1 }), { 'inflight:batch': 1 });
});

test('every kind of arc steps as libpetri does', () => {
  const starts: Marking[] = [{ a: 1, q: 3, r: 3 }, { a: 1, g: 1, q: 2, r: 1 }, { a: 1, g: 1, b: 1, q: 5, r: 2 }];
  for (const m of starts) agreesWithLibpetri(arcs, m);
});

const net: NetJson = {
  places: [],
  transitions: [
    {
      name: 'hi', id: 't_hi', inputs: [{ place: 'a', kind: 'one', n: 1 }], reads: [], inhibitors: [], resets: [],
      output: { type: 'place', place: 'x' }, priority: 10, timing: null, split: false, action: 'move',
    },
    {
      name: 'lo', id: 't_lo', inputs: [{ place: 'a', kind: 'atLeast', n: 2 }], reads: [], inhibitors: ['x'], resets: ['r'],
      output: { type: 'xor', children: [{ type: 'place', place: 'y' }, { type: 'and', children: [{ type: 'place', place: 'y' }, { type: 'place', place: 'z' }] }] },
      priority: 0, timing: null, split: true, action: 'move',
    },
  ],
};

test('priority pre-empts nothing, as in the proofs', () => {
  assert.deepEqual(fireable(net, { a: 2 }).map((t) => t.name), ['hi', 'lo']);
  assert.equal(refusal(net, { a: 2 }, 'lo'), null);
});

test('atLeast drains every token, a reset clears, and a split start holds the firing in flight', () => {
  const lo = net.transitions[1]!;
  assert.deepEqual(start(lo, { a: 3, r: 4 }), { 'inflight:lo': 1 });
  assert.deepEqual(step(net, { 'inflight:lo': 1 }, 'complete:lo', 1), { y: 1, z: 1 });
  assert.match(refusal(net, {}, 'complete:lo') ?? '', /nothing in flight/);
});

test('an inhibitor holds a transition off', () => {
  assert.equal(refusal(net, { a: 2, x: 1 }, 'lo'), 'its inhibitor place `x` holds a token');
});

test('outcomes number the xor branches in tree order', () => {
  assert.deepEqual(outcomes(net.transitions[1]!.output), [['y'], ['y', 'z']]);
  assert.deepEqual(outcomes(null), [[]]);
});

test('a resting token is stranded unless a sink, a marked marker or that marker\'s places hold it (VER-014)', () => {
  const rest: Claim = { label: 'deadlock_free', kind: 'deadlock_free', verdict: 'proven', scope: '', places: [], bound: 0, sinks: ['b'], sinksWhen: { g: ['a'], d: [] } };
  assert.deepEqual(stranded(arcs, rest, { a: 1, b: 1, g: 1, d: 1 }), []);
  assert.deepEqual(stranded(arcs, rest, { a: 1, b: 1, q: 2 }), ['a', 'q']);
});
