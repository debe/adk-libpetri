/**
 * The diagram of a net with its marking drawn on it, adapted from libpetri's net player
 * (`spec-site/src/app/player.ts`, the libpetri spec site at libpetri.org/spec): the same token
 * layout, halos and firing animation, on the README's own figures. In-flight firings of a split
 * transition are drawn as tokens inside its box under an amber glow.
 *
 * The figure is never re-laid out or recoloured: the canvas adds a layer behind the nodes and
 * one on top, inside Graphviz's root group, and reads geometry from the exported shapes.
 */
import { count, INFLIGHT } from '../fire.js';
import type { Marking, NetJson, TransitionJson } from '../model.js';
import { s } from './dom.js';

export const COLOURS = {
  token: '#1a73e8',
  enabled: '#1e8e3e',
  inFlight: '#f9ab00',
  flash: '#d93025',
  changed: '#4338ca',
  ink: '#1f2328',
} as const;

const DOT_R = 3;
const FLASH_END = 160;
const CONSUME = [80, 380] as const;
const PRODUCE = [300, 600] as const;
const ANIMATION_MS = 600;

interface Circle { readonly cx: number; readonly cy: number; readonly rx: number }
interface Box { readonly x: number; readonly y: number; readonly w: number; readonly h: number }

export interface Canvas {
  readonly svg: SVGSVGElement;
  readonly under: SVGGElement;
  readonly top: SVGGElement;
  readonly places: ReadonlyMap<string, Circle>;
  readonly boxes: ReadonlyMap<string, Box>;
}

export interface View {
  readonly marking: Marking;
  /** Transitions that may fire now (green halo). */
  readonly enabled: ReadonlySet<string>;
  /** The transition the last step fired, outlined. */
  readonly fired: string | null;
  /** Places whose count the last step changed (ringed). */
  readonly changed: ReadonlySet<string>;
}

const num = (el: Element, a: string): number => Number.parseFloat(el.getAttribute(a) ?? '');

function pointsBox(points: string): Box | null {
  const n = points.trim().split(/[\s,]+/).map(Number);
  const xs = n.filter((_, i) => i % 2 === 0);
  const ys = n.filter((_, i) => i % 2 === 1);
  if (xs.length === 0 || [...xs, ...ys].some((v) => !Number.isFinite(v))) return null;
  const x = Math.min(...xs);
  const y = Math.min(...ys);
  return { x, y, w: Math.max(...xs) - x, h: Math.max(...ys) - y };
}

export function mountCanvas(svgText: string, label: string): Canvas {
  const holder = document.createElement('div');
  holder.innerHTML = svgText; // build-time SVG of our own README figure, never user data
  const svg = holder.querySelector('svg');
  const root = svg?.querySelector('g.graph');
  if (!(svg instanceof SVGSVGElement) || !(root instanceof SVGGElement)) throw new Error('not a Graphviz SVG');
  svg.classList.add('canvas__svg');
  svg.setAttribute('role', 'img');
  svg.setAttribute('aria-label', label);
  const width = Number.parseFloat(svg.getAttribute('width') ?? '');
  if (Number.isFinite(width)) svg.style.setProperty('--natural', `${Math.round(width * (4 / 3))}px`);
  const under = s('g', { class: 'canvas__under', 'aria-hidden': 'true' });
  root.insertBefore(under, Array.from(root.children).find((c) => c instanceof SVGGElement) ?? null);
  const top = s('g', { class: 'canvas__top', 'aria-hidden': 'true' });
  root.append(top);
  const places = new Map<string, Circle>();
  const boxes = new Map<string, Box>();
  for (const g of Array.from(svg.querySelectorAll('g[data-name]'))) {
    const name = g.getAttribute('data-name') ?? '';
    const ellipses = Array.from(g.querySelectorAll('ellipse'));
    const first = ellipses[0];
    if (g.getAttribute('data-kind') === 'place' && first !== undefined) {
      const rx = Math.max(...ellipses.map((e) => num(e, 'rx')));
      places.set(name, { cx: num(first, 'cx'), cy: num(first, 'cy'), rx });
      continue;
    }
    const poly = g.querySelector('polygon');
    const box = poly === null ? null : pointsBox(poly.getAttribute('points') ?? '');
    if (box !== null) boxes.set(name, box);
  }
  return { svg, under, top, places, boxes };
}

function halo(b: Box, colour: string, pad: number, width: number, cls: string, opacity = 1): SVGRectElement {
  return s('rect', {
    class: cls, x: b.x - pad, y: b.y - pad, width: b.w + 2 * pad, height: b.h + 2 * pad, rx: 2,
    fill: 'none', stroke: colour, 'stroke-width': width, 'stroke-opacity': opacity,
  });
}

/** libpetri's layout: 1 centre, 2 side by side, 3 triangle, 4 square, 5+ one dot and the count. */
function tokenLayout(n: number): { dots: { dx: number; dy: number }[]; label: string | null } {
  const d = 4.5;
  if (n <= 0) return { dots: [], label: null };
  if (n === 1) return { dots: [{ dx: 0, dy: 0 }], label: null };
  if (n === 2) return { dots: [{ dx: -d, dy: 0 }, { dx: d, dy: 0 }], label: null };
  if (n === 3) return { dots: [{ dx: 0, dy: -d }, { dx: -d, dy: 3.2 }, { dx: d, dy: 3.2 }], label: null };
  if (n === 4) return { dots: [{ dx: -4, dy: -4 }, { dx: 4, dy: -4 }, { dx: -4, dy: 4 }, { dx: 4, dy: 4 }], label: null };
  return { dots: [{ dx: -5, dy: 0 }], label: String(n) };
}

function drawTokens(parent: SVGGElement, cx: number, cy: number, n: number, fill: string): void {
  const layout = tokenLayout(n);
  const g = s('g', { class: 'canvas__dots' });
  for (const dot of layout.dots) {
    g.append(s('circle', { cx: cx + dot.dx, cy: cy + dot.dy, r: DOT_R, fill, stroke: '#ffffff', 'stroke-width': 0.75 }));
  }
  if (layout.label !== null) {
    g.append(s('text', { x: cx + 3.5, y: cy + 3.5, 'font-family': 'Helvetica,Arial,sans-serif', 'font-size': 10, 'font-weight': 700, fill: COLOURS.ink }, layout.label));
  }
  parent.append(g);
}

/** Where a place's tokens sit: just right of the ellipse, clear of its name. */
const tokenSpot = (c: Circle): { x: number; y: number } => ({ x: c.cx + c.rx + 10, y: c.cy });

export function paint(c: Canvas, net: NetJson, v: View, counts: Marking = v.marking, flash = false): void {
  c.under.replaceChildren();
  c.top.replaceChildren();
  for (const name of v.enabled) {
    const b = c.boxes.get(name);
    if (b !== undefined) c.under.append(halo(b, COLOURS.enabled, 2.5, 3, 'canvas__enabled', 0.6));
  }
  for (const t of net.transitions) {
    const n = count(counts, INFLIGHT + t.name);
    const b = c.boxes.get(t.name);
    if (n === 0 || b === undefined) continue;
    c.under.append(halo(b, COLOURS.inFlight, 3.5, 4, 'canvas__inflight'));
    drawTokens(c.top, b.x + b.w - 8, b.y - 9, n, COLOURS.inFlight);
  }
  const fired = v.fired === null ? undefined : c.boxes.get(v.fired);
  if (fired !== undefined) c.under.append(halo(fired, flash ? COLOURS.flash : COLOURS.ink, 1, 2, 'canvas__fired'));
  for (const name of v.changed) {
    const p = c.places.get(name);
    if (p === undefined) continue;
    const at = tokenSpot(p);
    c.top.append(s('circle', { class: 'canvas__changed', cx: at.x, cy: at.y, r: 9, fill: 'none', stroke: COLOURS.changed, 'stroke-width': 1.5 }));
  }
  for (const [name, p] of c.places) {
    const at = tokenSpot(p);
    drawTokens(c.top, at.x, at.y, count(counts, name), COLOURS.token);
  }
}

// -- Animation (libpetri's design 4.3: flash, consume, produce; 600 ms) ----------------------

interface Track { readonly paths: SVGPathElement[]; readonly lengths: number[]; readonly total: number; readonly window: readonly [number, number] }

function track(paths: SVGPathElement[], window: readonly [number, number]): Track | null {
  if (paths.length === 0) return null;
  try {
    const lengths = paths.map((p) => p.getTotalLength());
    const total = lengths.reduce((a, b) => a + b, 0);
    return total > 0 ? { paths, lengths, total, window } : null;
  } catch {
    return null;
  }
}

function pointOn(t: Track, u: number): DOMPoint | null {
  let left = u * t.total;
  for (let i = 0; i < t.paths.length; i += 1) {
    const len = t.lengths[i] ?? 0;
    if (left <= len || i === t.paths.length - 1) return t.paths[i]?.getPointAtLength(Math.min(left, len)) ?? null;
    left -= len;
  }
  return null;
}

function edgePath(c: Canvas, from: string, to: string, arc: string): SVGPathElement | null {
  const el = c.svg.querySelector(`g[data-edge="${CSS.escape(`${from}->${to}`)}"][data-arc="${arc}"] path`);
  return el instanceof SVGPathElement ? el : null;
}

/** Output edges from the transition, through its junctions, to the place. */
function outputRoute(c: Canvas, tid: string, pid: string): SVGPathElement[] {
  const edges = Array.from(c.svg.querySelectorAll('g[data-arc="output"], g[data-arc="reset-output"]'));
  const walk = (from: string, seen: Set<string>): SVGPathElement[] | null => {
    for (const g of edges) {
      const [tail, head] = (g.getAttribute('data-edge') ?? '').split('->');
      const path = g.querySelector('path');
      if (tail !== from || head === undefined || seen.has(head) || !(path instanceof SVGPathElement)) continue;
      if (head === pid) return [path];
      if (head.startsWith('j_')) {
        const rest = walk(head, new Set([...seen, head]));
        if (rest !== null) return [path, ...rest];
      }
    }
    return null;
  };
  return walk(tid, new Set([tid])) ?? [];
}

const ease = (t: number): number => 1 - (1 - Math.max(0, Math.min(1, t))) ** 3;

/** Animates `t` moving from `before` to the view's marking; returns a cancel that jumps to the end. */
export function animate(c: Canvas, net: NetJson, t: TransitionJson, before: Marking, v: View, done: () => void): () => void {
  const finish = (): void => paint(c, net, v);
  if (typeof requestAnimationFrame !== 'function') {
    finish();
    done();
    return () => {};
  }
  const tracks: Track[] = [];
  const counts: Record<string, number> = { ...v.marking };
  for (const p of net.places) {
    const was = count(before, p.name);
    const now = count(v.marking, p.name);
    if (now < was && t.inputs.some((a) => a.place === p.name)) {
      const path = edgePath(c, p.id, t.id, 'input');
      const tr = path === null ? null : track([path], CONSUME);
      if (tr !== null) tracks.push(tr);
    }
    if (now > was) {
      const tr = track(outputRoute(c, t.id, p.id), PRODUCE);
      if (tr !== null) tracks.push(tr);
      counts[p.name] = was;
    }
  }
  paint(c, net, v, counts, true);
  const dots = tracks.map(() => s('circle', { r: DOT_R, fill: COLOURS.token, stroke: '#ffffff', 'stroke-width': 0.75, opacity: 0 }));
  c.top.append(s('g', { class: 'canvas__travel' }, dots));
  let raf = 0;
  let begin = -1;
  const frame = (now: number): void => {
    if (begin < 0) begin = now;
    const ms = now - begin;
    if (ms >= FLASH_END) c.under.querySelector('.canvas__fired')?.setAttribute('stroke', COLOURS.ink);
    tracks.forEach((tr, i) => {
      const dot = dots[i];
      const visible = ms >= tr.window[0] && ms < tr.window[1];
      dot?.setAttribute('opacity', visible ? '1' : '0');
      const at = visible ? pointOn(tr, ease((ms - tr.window[0]) / (tr.window[1] - tr.window[0]))) : null;
      if (dot !== undefined && at !== null) {
        dot.setAttribute('cx', String(at.x));
        dot.setAttribute('cy', String(at.y));
      }
    });
    if (ms >= ANIMATION_MS) {
      raf = 0;
      finish();
      done();
      return;
    }
    raf = requestAnimationFrame(frame);
  };
  raf = requestAnimationFrame(frame);
  return () => {
    if (raf === 0) return;
    cancelAnimationFrame(raf);
    raf = 0;
    finish();
    done();
  };
}
