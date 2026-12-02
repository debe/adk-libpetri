/**
 * The JSON `python/tests/play` writes for each showcase net (`docs/play/nets/<slug>.json`).
 * The net follows libpetri's situation nets (`spec/situations/README.md` in libpetri).
 */

export type Marking = Readonly<Record<string, number>>;

export interface InputArc {
  readonly place: string;
  readonly kind: 'one' | 'exactly' | 'all' | 'atLeast';
  readonly n: number;
}

export type OutputSpec =
  | { readonly type: 'place'; readonly place: string }
  | { readonly type: 'and'; readonly children: readonly OutputSpec[] }
  | { readonly type: 'xor'; readonly children: readonly OutputSpec[] }
  | { readonly type: 'timeout'; readonly afterMs: number; readonly child: OutputSpec }
  | { readonly type: 'forward'; readonly from: string; readonly to: string };

export interface Timing {
  readonly kind: 'immediate' | 'deadline' | 'delayed' | 'window' | 'exact';
  readonly earliestMs: number;
  readonly latestMs: number | null;
}

export interface TransitionJson {
  readonly name: string;
  /** The DOT node id (`t_<name>`, sanitised), the `<title>` of its Graphviz SVG group. */
  readonly id: string;
  readonly inputs: readonly InputArc[];
  readonly reads: readonly string[];
  readonly inhibitors: readonly string[];
  readonly resets: readonly string[];
  readonly output: OutputSpec | null;
  readonly priority: number;
  readonly timing: Timing | null;
  /** Fired in two steps, start and complete, as libpetri's in-flight split verifies it. */
  readonly split: boolean;
  /** `move`, `emit` or `node:<name>`. */
  readonly action: string;
}

export interface PlaceJson {
  readonly name: string;
  readonly id: string;
  /** An environment place: the outside world injects into it. */
  readonly env: boolean;
}

export interface NetJson {
  readonly places: readonly PlaceJson[];
  readonly transitions: readonly TransitionJson[];
}

export interface Claim {
  readonly label: string;
  readonly kind: string;
  readonly verdict: 'proven' | 'violated' | 'unknown';
  readonly scope: string;
  /** The places the claim names (none for deadlock_free). */
  readonly places: readonly string[];
  /** A place_bound claim's bound, else 0. */
  readonly bound: number;
  /** Where deadlock freedom lets tokens rest (VER-002), as libpetri gets them; else none. */
  readonly sinks: readonly string[];
  /** Places a token may also rest on while the marker place keys it holds a token (VER-014). */
  readonly sinksWhen: Readonly<Record<string, readonly string[]>>;
}

export interface StoryStep {
  /** A transition, or `complete:<name>` for the second step of a split one. */
  readonly fire: string;
  readonly branch: number;
  readonly text: string;
}

export type Track =
  | { readonly id: 'story'; readonly title: string; readonly steps: readonly StoryStep[] }
  | {
      readonly id: 'counterexample';
      readonly title: string;
      readonly claim: string;
      /** libpetri's `NOTE (...)` lines on the counterexample, such as CONC-002's. */
      readonly notes: readonly string[];
      readonly fires: readonly string[];
      /** libpetri's markings: the initial one, then one after each firing. */
      readonly markings: readonly Marking[];
    };

export interface Showcase {
  readonly format: 1;
  readonly slug: string;
  readonly title: string;
  readonly blurb: string;
  readonly svg: string;
  readonly source: string;
  readonly net: NetJson;
  readonly initial: Marking;
  readonly claims: readonly Claim[];
  readonly tracks: readonly Track[];
}
