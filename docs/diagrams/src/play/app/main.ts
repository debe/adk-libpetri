/**
 * adk.libpetri.org: the README's nets, ready to run. Each showcase replays a story or the
 * counterexample libpetri's verifier found, step by step (controls after libpetri's net player),
 * and can be played by hand: click (or Tab to and press Enter on) a green transition to fire it,
 * an amber one to complete its action, a pink environment place to inject.
 *
 * Routes: `#<slug>`, `#<slug>/<track>` and `#<slug>/<track>/<step>`, where a track is a replay
 * (`counterexample`, `story`) or `play`.
 */
import { COMPLETE, count, fireable, INFLIGHT, outcomesOf, refusal, step, stranded } from '../fire.js';
import type { Claim, Marking, NetJson, Showcase, Track } from '../model.js';
import { animate, type Canvas, mountCanvas, paint, type View } from './canvas.js';
import { type Child, h, inline, prefersReducedMotion } from './dom.js';

interface SiteData {
  readonly showcases: readonly Showcase[];
  readonly svgs: Readonly<Record<string, string>>;
  readonly repo: string;
}

const data = JSON.parse(document.getElementById('site-data')?.textContent ?? '{}') as SiteData;

interface Frame {
  readonly marking: Marking;
  readonly fire: string | null;
  /** The environment place a `fire: null` step injected into. */
  readonly inject?: string;
  /** A split transition started and completed in one click. */
  readonly whole?: boolean;
  readonly text: string;
}

const MINUS = '−';
const AUTOPLAY_MS = 1100;

// -- Captions -----------------------------------------------------------------------------------

function changedPlaces(net: NetJson, a: Marking, b: Marking): string[] {
  return net.places.map((p) => p.name).filter((p) => count(a, p) !== count(b, p));
}

function delta(net: NetJson, a: Marking, b: Marking): string {
  return changedPlaces(net, a, b)
    .map((p) => {
      const d = count(b, p) - count(a, p);
      return `\`${p}\` ${d < 0 ? `${MINUS}${-d}` : `+${d}`}`;
    })
    .join(', ');
}

/** The caption of one step; `play` adds what to click next. */
function describe(net: NetJson, fire: string, a: Marking, b: Marking, play = false): string {
  const moved = delta(net, a, b);
  if (fire.startsWith(COMPLETE)) {
    const name = fire.slice(COMPLETE.length);
    return `\`${name}\`'s action completes and its outputs land: ${moved}.`;
  }
  const t = net.transitions.find((x) => x.name === fire);
  if (t?.split) {
    const again = count(a, INFLIGHT + fire) > 0
      ? ' An earlier firing is still in flight: the verifier allows a second start here, and not every executor takes one (CONC-002).'
      : '';
    const next = play ? ' Click the amber transition to complete it.' : '';
    return `\`${fire}\` starts: ${moved || 'it takes nothing'}. Its action is in flight, so its outputs have not landed yet.${again}${next}`;
  }
  return `\`${fire}\` fires: ${moved || 'no token moves'}.`;
}

/**
 * The place_bound claims the marking breaks, as sentences. Past the claims' scope (a run that
 * injected a token the proof does not seed), a bound broken there breaks no proof.
 */
function broken(claims: readonly Claim[], m: Marking, inScope = true): string[] {
  return claims
    .filter((c) => c.kind === 'place_bound')
    .flatMap((c) => c.places.filter((p) => count(m, p) > c.bound).map((p) => inScope
      ? `\`${p}\` holds ${count(m, p)}, over the bound ${c.bound}: “${c.label}” is violated.`
      : `\`${p}\` holds ${count(m, p)}, over the bound ${c.bound}. Your run injected a token, past the scope of “${c.label}” (${c.scope}), so no proof is broken.`));
}

const names = (places: readonly string[]): string => places.map((p) => `\`${p}\``).join(', ');

/** Where a deadlock_free claim lets tokens rest, as the chip and the at-rest note say it. */
function restsOn(c: Claim): string {
  const when = Object.entries(c.sinksWhen).map(([m, ps]) => (ps.length ? `on ${names(ps)} once \`${m}\` is marked` : `on \`${m}\` once marked`));
  return [...(c.sinks.length ? [`on ${names(c.sinks)}`] : []), ...when].join('; ');
}

/**
 * What a marking nothing can fire in means for each deadlock_free claim: a rest the claim accepts,
 * or a deadlock that strands tokens (past the claims' scope, one that breaks no proof).
 */
function atRest(net: NetJson, claims: readonly Claim[], m: Marking, inScope: boolean): { text: string; bad: boolean }[] {
  const again = ' Inject a token, undo or start over.';
  const rest = claims.filter((c) => c.kind === 'deadlock_free');
  if (rest.length === 0) return [{ text: `Nothing can fire: the net is at rest.${again}`, bad: false }];
  return rest.map((c) => {
    const left = stranded(net, c, m);
    if (left.length === 0) {
      const rests = restsOn(c);
      return { text: `Nothing can fire: the net is at rest, with tokens only where “${c.label}” lets them rest${rests ? ` (${rests})` : ''}.${again}`, bad: false };
    }
    const held = `${names(left)} ${left.length === 1 ? 'holds a token' : 'hold tokens'} where “${c.label}” lets none rest`;
    return inScope
      ? { text: `Nothing can fire, and ${held}: a deadlock, so “${c.label}” is violated.`, bad: true }
      : { text: `Nothing can fire, and ${held}: a deadlock. Your run injected a token, past the scope of “${c.label}” (${c.scope}), so no proof is broken.${again}`, bad: false };
  });
}

function framesOf(s: Showcase, track: Track): Frame[] {
  const frames: Frame[] = [{ marking: s.initial, fire: null, text: 'The initial marking.' }];
  if (track.id === 'counterexample') {
    track.fires.forEach((fire, i) => {
      const a = track.markings[i] ?? {};
      const b = track.markings[i + 1] ?? {};
      frames.push({ marking: b, fire, text: describe(s.net, fire, a, b) });
    });
  } else {
    let m = s.initial;
    for (const x of track.steps) {
      m = step(s.net, m, x.fire, x.branch);
      frames.push({ marking: m, fire: x.fire, text: x.text });
    }
  }
  return frames;
}

// -- Shared pieces ------------------------------------------------------------------------------

function claimChip(c: Claim): HTMLElement {
  const word = c.verdict === 'proven' ? 'Proven' : c.verdict === 'violated' ? 'Violated' : 'Unknown';
  const rests = c.kind === 'deadlock_free' ? restsOn(c) : '';
  return h('span', { class: `chip chip--${c.verdict}`, title: c.scope }, h('b', null, word), ' ', c.label, rests ? [' (may rest ', inline(rests), ')'] : null);
}

function markingTable(net: NetJson, m: Marking, changed: ReadonlySet<string>): HTMLElement {
  const rows: Child[] = net.places.map((p) =>
    h('tr', { class: changed.has(p.name) ? 'changed' : null }, h('td', null, h('code', null, p.name), p.env ? h('span', { class: 'tag' }, 'env') : null), h('td', null, count(m, p.name))),
  );
  for (const t of net.transitions) {
    const n = count(m, INFLIGHT + t.name);
    if (n > 0) rows.push(h('tr', { class: 'inflight' }, h('td', null, h('code', null, t.name), h('span', { class: 'tag tag--inflight' }, 'in flight')), h('td', null, n)));
  }
  return h('table', { class: 'marking' }, h('thead', null, h('tr', null, h('th', null, 'Place'), h('th', null, 'Tokens'))), h('tbody', null, rows));
}

function viewOf(net: NetJson, m: Marking, fire: string | null, before: Marking | null, enabled: boolean): View {
  const name = fire?.startsWith(COMPLETE) ? fire.slice(COMPLETE.length) : fire;
  return {
    marking: m,
    fired: name,
    enabled: new Set(enabled ? fireable(net, m).map((t) => t.name) : []),
    changed: new Set(before === null ? [] : changedPlaces(net, before, m)),
  };
}

function transitionOf(net: NetJson, fire: string) {
  const name = fire.startsWith(COMPLETE) ? fire.slice(COMPLETE.length) : fire;
  return net.transitions.find((t) => t.name === name);
}

/** A step as the step list names it: `start X` and `complete X` for a split transition, `X` for a plain fire. */
function stepLabel(net: NetJson, f: Frame): string {
  if (f.fire === null) return f.inject === undefined ? '' : `inject ${f.inject}`;
  if (f.fire.startsWith(COMPLETE)) return `complete ${f.fire.slice(COMPLETE.length)}`;
  return transitionOf(net, f.fire)?.split && f.whole !== true ? `start ${f.fire}` : f.fire;
}

// -- Replay -------------------------------------------------------------------------------------

function replay(s: Showcase, track: Track, canvas: Canvas, side: HTMLElement, caption: HTMLElement, controls: HTMLElement, at: number): () => void {
  const frames = framesOf(s, track);
  const last = frames.length - 1;
  let k = Math.max(0, Math.min(at, last));
  let timer = 0;
  let cancel: () => void = () => {};
  const steps = h('ol', { class: 'steps' });
  const table = h('div');
  const counter = h('span', { class: 'counter' });
  const scrub = h('input', { type: 'range', min: 0, max: last, value: k, 'aria-label': 'Step' });
  const play = h('button', { class: 'icon', type: 'button', 'aria-label': 'Play' }, '▶');

  const show = (next: number, animated: boolean): void => {
    cancel();
    const from = k;
    k = Math.max(0, Math.min(next, last));
    const f = frames[k] as Frame;
    const before = k > 0 ? (frames[k - 1] as Frame).marking : null;
    const view = viewOf(s.net, f.marking, f.fire, before, true);
    const t = f.fire === null ? undefined : transitionOf(s.net, f.fire);
    if (animated && k === from + 1 && t !== undefined && before !== null && !prefersReducedMotion()) {
      cancel = animate(canvas, s.net, t, before, view, () => { cancel = () => {}; });
    } else {
      paint(canvas, s.net, view);
    }
    const end = k === last && track.id === 'counterexample' ? broken(s.claims, f.marking) : [];
    caption.replaceChildren(
      h('span', { class: 'caption__step' }, k === 0 ? 'Start' : `Step ${k}`),
      h('p', null, inline(f.text)),
      ...end.map((x) => h('p', { class: 'caption__bad' }, inline(x))),
    );
    table.replaceChildren(markingTable(s.net, f.marking, view.changed));
    counter.textContent = `${k} / ${last}`;
    scrub.value = String(k);
    Array.from(steps.children).forEach((li, i) => li.classList.toggle('current', i + 1 === k));
    history.replaceState(null, '', `#${s.slug}/${track.id}/${k}`);
  };

  const stop = (): void => {
    if (timer !== 0) clearInterval(timer);
    timer = 0;
    play.textContent = '▶';
    play.setAttribute('aria-label', 'Play');
  };
  const toggle = (): void => {
    if (timer !== 0) return stop();
    if (k === last) show(0, false);
    play.textContent = '❚❚';
    play.setAttribute('aria-label', 'Pause');
    timer = window.setInterval(() => (k >= last ? stop() : show(k + 1, true)), AUTOPLAY_MS);
  };
  const button = (glyph: string, label: string, go: () => void): HTMLButtonElement =>
    h('button', { class: 'icon', type: 'button', 'aria-label': label, title: label }, glyph);
  const first = button('|‹', 'First', () => {});
  const back = button('‹', 'Back', () => {});
  const next = button('›', 'Next', () => {});
  const end = button('›|', 'Last', () => {});
  first.onclick = () => { stop(); show(0, false); };
  back.onclick = () => { stop(); show(k - 1, false); };
  next.onclick = () => { stop(); show(k + 1, true); };
  end.onclick = () => { stop(); show(last, false); };
  play.onclick = toggle;
  scrub.oninput = () => { stop(); show(Number(scrub.value), false); };
  controls.replaceChildren(first, back, play, next, end, scrub, counter);

  frames.slice(1).forEach((f, i) => {
    const li = h('li', null, h('button', { type: 'button' }, h('code', null, stepLabel(s.net, f))));
    li.querySelector('button')?.addEventListener('click', () => { stop(); show(i + 1, false); });
    steps.append(li);
  });
  const notes = track.id === 'counterexample' ? track.notes.map((n) => h('p', { class: 'note' }, n)) : [];
  side.replaceChildren(h('h3', null, track.title), ...notes, steps, h('h3', null, 'Marking'), table);

  const keys = (e: KeyboardEvent): void => {
    // A focused slider moves itself on the arrow keys, and its oninput shows the step.
    if (e.target instanceof HTMLInputElement && (e.target.type !== 'range' || e.key.startsWith('Arrow'))) return;
    // Alt or Cmd with an arrow is the browser's Back or Forward, and Shift+Space pages up.
    if (e.altKey || e.ctrlKey || e.metaKey || e.shiftKey) return;
    if (e.key === 'ArrowRight') { stop(); show(k + 1, true); }
    else if (e.key === 'ArrowLeft') { stop(); show(k - 1, false); }
    else if (e.key === ' ' && !(e.target instanceof HTMLButtonElement)) { e.preventDefault(); toggle(); }
  };
  document.addEventListener('keydown', keys);
  show(k, false);
  return () => { stop(); cancel(); document.removeEventListener('keydown', keys); };
}

// -- Play it yourself ---------------------------------------------------------------------------

function playByHand(s: Showcase, canvas: Canvas, stage: HTMLElement, side: HTMLElement, caption: HTMLElement, controls: HTMLElement): () => void {
  const past: Frame[] = [{ marking: s.initial, fire: null, text: 'Click a transition with a green halo to fire it, an amber one to complete its action, or a pink environment place to inject a token. Tab to one and press Enter to do the same.' }];
  let cancel: () => void = () => {};
  const log = h('ol', { class: 'steps' });
  const table = h('div');
  const menu = h('div', { class: 'menu', hidden: true, role: 'menu', 'aria-label': 'Choose a step' });
  stage.append(menu);
  let opener: SVGGElement | null = null;
  /** Each transition node, with the label `render` adds its state to. */
  const transitions: { g: Element; name: string; label: string }[] = [];

  for (const g of Array.from(canvas.svg.querySelectorAll('g[data-name]'))) {
    const name = g.getAttribute('data-name') ?? '';
    const t = s.net.transitions.find((x) => x.name === name);
    const env = s.net.places.some((p) => p.name === name && p.env);
    const label = g.getAttribute('data-kind') === 'transition' && t !== undefined
      ? `${t.split ? 'Start or complete' : 'Fire'} ${name}`
      : g.getAttribute('data-kind') === 'place' && env ? `Inject a token into ${name}` : null;
    if (label === null) continue;
    g.setAttribute('tabindex', '0');
    g.setAttribute('role', 'button');
    g.setAttribute('aria-label', label);
    if (t !== undefined) transitions.push({ g, name, label });
  }

  const closeMenu = (refocus: boolean): void => {
    if (menu.hidden) return;
    menu.hidden = true;
    if (refocus) opener?.focus();
  };

  const render = (animated: boolean): void => {
    cancel();
    menu.hidden = true;
    const f = past[past.length - 1] as Frame;
    const before = past.length > 1 ? (past[past.length - 2] as Frame).marking : null;
    const view = viewOf(s.net, f.marking, f.fire, before, true);
    const t = f.fire === null ? undefined : transitionOf(s.net, f.fire);
    if (animated && t !== undefined && before !== null && !prefersReducedMotion()) {
      cancel = animate(canvas, s.net, t, before, view, () => { cancel = () => {}; });
    } else {
      paint(canvas, s.net, view);
    }
    for (const x of transitions) {
      const flying = count(f.marking, INFLIGHT + x.name);
      const state = [view.enabled.has(x.name) ? 'enabled' : 'not enabled', ...(flying > 0 ? [`${flying} in flight`] : [])];
      x.g.setAttribute('aria-label', `${x.label} (${state.join(', ')})`);
    }
    const resting = view.enabled.size === 0 && !s.net.transitions.some((x) => count(f.marking, INFLIGHT + x.name) > 0);
    const inScope = !past.slice(1).some((x) => x.fire === null);
    caption.replaceChildren(
      h('span', { class: 'caption__step' }, past.length === 1 ? 'Your turn' : `Step ${past.length - 1}`),
      h('p', null, inline(f.text)),
      ...(resting ? atRest(s.net, s.claims, f.marking, inScope).map((x) => h('p', { class: x.bad ? 'caption__bad' : 'caption__note' }, inline(x.text))) : []),
      ...broken(s.claims, f.marking, inScope).map((x) => h('p', { class: inScope ? 'caption__bad' : 'caption__note' }, inline(x))),
    );
    table.replaceChildren(markingTable(s.net, f.marking, view.changed));
    log.replaceChildren(...past.slice(1).map((x) => h('li', null, h('code', null, stepLabel(s.net, x)))));
  };

  const push = (frame: Frame, animated: boolean): void => {
    past.push(frame);
    render(animated);
  };

  const doStep = (fire: string, branch: number): void => {
    const m = (past[past.length - 1] as Frame).marking;
    const next = step(s.net, m, fire, branch);
    push({ marking: next, fire, text: describe(s.net, fire, m, next, true) }, true);
  };

  // A split firing in one click: its start and its completion as one step, for nets whose story
  // is not the in-flight window (the ones with no replay).
  const atOnce = h('input', { type: 'checkbox', id: 'at-once' });
  atOnce.checked = s.tracks.length === 0;
  const fireAtOnce = (name: string, branch: number): void => {
    const m = (past[past.length - 1] as Frame).marking;
    const next = step(s.net, step(s.net, m, name, 0), COMPLETE + name, branch);
    push({ marking: next, fire: name, whole: true, text: `\`${name}\` starts and completes: ${delta(s.net, m, next) || 'no token moves'}.` }, true);
  };

  /** Runs the only option, or opens the menu at (x, y), kept inside the stage. */
  const choose = (x: number, y: number, options: { label: string; run: () => void }[]): void => {
    if (options.length === 1) return options[0]?.run();
    // One Tab stop, as the menu pattern has it: the arrow keys move between the items.
    menu.replaceChildren(...options.map((o) => h('button', { type: 'button', role: 'menuitem', tabindex: -1 }, o.label)));
    Array.from(menu.children).forEach((b, i) => b.addEventListener('click', () => { options[i]?.run(); opener?.focus(); }));
    menu.hidden = false;
    const box = stage.getBoundingClientRect();
    menu.style.left = `${Math.max(0, Math.min(x - box.left + 8, stage.clientWidth - menu.offsetWidth))}px`;
    menu.style.top = `${Math.max(0, Math.min(y - box.top + 8, stage.clientHeight - menu.offsetHeight))}px`;
    (menu.firstElementChild as HTMLElement | null)?.focus();
  };

  const activate = (g: Element, x: number, y: number): void => {
    opener = g instanceof SVGGElement ? g : null;
    const name = g.getAttribute('data-name') ?? '';
    const m = (past[past.length - 1] as Frame).marking;
    if (g.getAttribute('data-kind') === 'place') {
      const p = s.net.places.find((x) => x.name === name);
      if (p?.env) push({ marking: { ...m, [name]: count(m, name) + 1 }, fire: null, inject: name, text: `A token arrives on the environment place \`${name}\`, as \`inject\` puts one there.` }, false);
      return;
    }
    const t = s.net.transitions.find((x) => x.name === name);
    if (t === undefined) return;
    const options: { label: string; run: () => void }[] = [];
    const label = (route: readonly string[]): string => (route.length ? `→ ${route.join(', ')}` : '→ nothing');
    if (refusal(s.net, m, name) === null) {
      if (t.split && atOnce.checked) {
        const routes = outcomesOf(t, step(s.net, m, name, 0), true);
        routes.forEach((r, i) => options.push({ label: `Fire ${routes.length > 1 ? label(r) : name}`, run: () => fireAtOnce(name, i) }));
      } else if (t.split) options.push({ label: `Start ${name}`, run: () => doStep(name, 0) });
      else outcomesOf(t, m).forEach((r, i) => options.push({ label: `Fire ${label(r)}`, run: () => doStep(name, i) }));
    }
    if (count(m, INFLIGHT + name) > 0) {
      const routes = outcomesOf(t, m, true);
      routes.forEach((r, i) => options.push({ label: `Complete ${routes.length > 1 ? label(r) : name}`, run: () => doStep(COMPLETE + name, i) }));
    }
    if (options.length === 0) {
      caption.replaceChildren(h('span', { class: 'caption__step' }, 'Not now'), h('p', null, inline(`\`${name}\` cannot fire: ${refusal(s.net, m, name) ?? 'nothing to do'}.`)));
      return;
    }
    choose(x, y, options);
  };

  const onClick = (event: MouseEvent): void => {
    const g = (event.target as Element).closest('g[tabindex]');
    if (g === null) closeMenu(false);
    else activate(g, event.clientX, event.clientY);
  };
  const onNodeKey = (event: KeyboardEvent): void => {
    const g = (event.target as Element).closest('g[tabindex]');
    if (g === null || (event.key !== 'Enter' && event.key !== ' ')) return;
    event.preventDefault();
    const r = g.getBoundingClientRect();
    activate(g, r.left + r.width / 2, r.bottom);
  };
  const onKey = (event: KeyboardEvent): void => {
    if (menu.hidden) return;
    if (event.key === 'Escape') {
      event.preventDefault();
      closeMenu(true);
    } else if (event.key === 'Tab' && menu.contains(document.activeElement)) {
      // Tab leaves the menu, as it does in the menu pattern, and focus goes back to its node.
      event.preventDefault();
      closeMenu(true);
    } else if ((event.key === 'ArrowDown' || event.key === 'ArrowUp') && menu.contains(document.activeElement)) {
      event.preventDefault();
      const items = Array.from(menu.querySelectorAll('button'));
      const i = items.indexOf(document.activeElement as HTMLButtonElement) + (event.key === 'ArrowDown' ? 1 : -1);
      items[(i + items.length) % items.length]?.focus();
    }
  };
  const onPointer = (event: PointerEvent): void => {
    if (!menu.contains(event.target as Node)) closeMenu(false);
  };
  // Focus moving out of the menu closes it. A null target is left alone: Safari blurs a button on
  // pointerdown, before its click lands, and a pointer outside the menu closes it in onPointer.
  const onFocusOut = (event: FocusEvent): void => {
    if (event.relatedTarget instanceof Node && !menu.contains(event.relatedTarget)) closeMenu(false);
  };
  canvas.svg.addEventListener('click', onClick);
  canvas.svg.addEventListener('keydown', onNodeKey);
  document.addEventListener('keydown', onKey);
  document.addEventListener('pointerdown', onPointer);
  menu.addEventListener('focusout', onFocusOut);
  canvas.svg.classList.add('canvas__svg--play');
  canvas.svg.setAttribute('role', 'group');

  const undo = h('button', { class: 'text', type: 'button' }, 'Undo');
  const reset = h('button', { class: 'text', type: 'button' }, 'Start over');
  undo.onclick = () => { if (past.length > 1) { past.pop(); render(false); } };
  reset.onclick = () => { past.splice(1); render(false); };
  const once = h('label', { class: 'once', for: 'at-once' }, atOnce, ' Start and complete in one click');
  controls.replaceChildren(undo, reset, once, h('span', { class: 'hint' }, 'Untimed and priority-blind, as the proofs are.'));
  side.replaceChildren(h('h3', null, 'Your run'), log, h('h3', null, 'Marking'), table);
  history.replaceState(null, '', `#${s.slug}/play`);
  render(false);
  return () => {
    cancel();
    menu.remove();
    canvas.svg.removeEventListener('click', onClick);
    canvas.svg.removeEventListener('keydown', onNodeKey);
    document.removeEventListener('keydown', onKey);
    document.removeEventListener('pointerdown', onPointer);
  };
}

// -- Page ---------------------------------------------------------------------------------------

let dispose: () => void = () => {};

function route(): { slug: string; mode: string | null; at: number } {
  let hash = location.hash.slice(1);
  try {
    hash = decodeURIComponent(hash);
  } catch {
    // A stray `%`: keep the raw hash, and an unknown slug falls back to the first net.
  }
  const [slug = '', mode = null, at = '0'] = hash.split('/');
  return { slug, mode, at: Number.parseInt(at, 10) || 0 };
}

function render(): void {
  // Rebuilding the mode links drops the focus of the one just followed; give it to the new current one.
  const tabFocused = document.activeElement?.closest('.tabs') != null;
  dispose();
  const r = route();
  const s = data.showcases.find((x) => x.slug === r.slug);
  if (s === undefined) {
    home();
    return;
  }
  const modes = [...s.tracks.map((t) => ({ id: t.id as string, title: t.id === 'counterexample' ? 'Replay the counterexample' : 'Replay a turn' })), { id: 'play', title: 'Play it yourself' }];
  const mode = modes.find((m) => m.id === r.mode)?.id ?? modes[0]?.id ?? 'play';

  markCurrent(s.slug);
  const canvasBox = h('div', { class: 'canvas' });
  const canvas = mountCanvas(data.svgs[s.svg] ?? '', s.title);
  canvasBox.append(canvas.svg);
  const stage = h('div', { class: 'stage' }, canvasBox);
  const controls = h('div', { class: 'controls' });
  const caption = h('div', { class: 'caption', 'aria-live': 'polite' });
  const side = h('aside', { class: 'side' });
  const tabs = h('nav', { class: 'tabs', 'aria-label': 'Mode' }, modes.map((m) =>
    h('a', { href: `#${s.slug}/${m.id}`, 'aria-current': m.id === mode ? 'page' : null, class: m.id === mode ? 'tab current' : 'tab' }, m.title)));

  const main = document.getElementById('main') as HTMLElement;
  main.replaceChildren(
    h('h1', null, s.title),
    h('p', { class: 'blurb' }, inline(s.blurb)),
    h('div', { class: 'claims' }, s.claims.map(claimChip)),
    tabs,
    h('div', { class: 'player' }, h('div', { class: 'player__main' }, stage, controls, caption), side),
    h('p', { class: 'source' }, 'From ', h('a', { href: `${data.repo}/blob/main/${s.source}` }, h('code', null, s.source)), ', the file the README figure and the verdicts come from.'),
  );
  if (tabFocused) tabs.querySelector<HTMLElement>('.current')?.focus();
  const track = s.tracks.find((t) => t.id === mode);
  dispose = track === undefined
    ? playByHand(s, canvas, stage, side, caption, controls)
    : replay(s, track, canvas, side, caption, controls, r.at);
}

function markCurrent(slug: string): void {
  document.querySelectorAll('.nets a').forEach((a) => {
    const on = a.getAttribute('data-slug') === slug;
    a.classList.toggle('current', on);
    if (on) a.setAttribute('aria-current', 'page');
    else a.removeAttribute('aria-current');
  });
}

/** The first sentence of a blurb, for a card. */
function lead(text: string): string {
  const end = text.search(/\.\s/);
  return end < 0 ? text : text.slice(0, end + 1);
}

/** The landing view: what adk-libpetri is, what the page does, how to read a net. */
function home(): void {
  markCurrent('');
  dispose = () => {};
  const cards = data.showcases.map((s) =>
    h('a', { class: 'card', href: `#${s.slug}` },
      h('span', { class: 'card__title' }, s.title, h('span', { class: 'dots' }, s.claims.map((c) => h('i', { class: `dot dot--${c.verdict}`, title: `${c.label}: ${c.verdict}` })))),
      h('span', { class: 'card__text' }, inline(lead(s.blurb)))));
  const legend: [string, string][] = [
    ['Ellipses are places, boxes are transitions.', 'A transition fires when its input places hold tokens; it takes them and puts tokens on its outputs.'],
    ['Blue dots are tokens.', 'The marking, where every token sits, is the whole state of the agent.'],
    ['A green halo marks a transition that can fire now.', 'An amber one has an action in flight: it has taken its inputs and not yet put its outputs down.'],
    ['Pink dashed places take input from outside.', '`userIn` is the user\'s message, put there as ADK\'s Runner hands it over.'],
  ];
  const main = document.getElementById('main') as HTMLElement;
  main.replaceChildren(
    h('h1', null, 'Prove how your ADK agent is orchestrated, before it runs'),
    h('p', { class: 'lede' }, inline('You build the agent with Google ADK. adk-libpetri turns its control flow, the races, joins, retries, cancellations and loop bounds, into a Coloured Time Petri net. Z3 checks claims about that net before anything runs, and the net runs on libpetri under ADK\'s own `Runner`, `adk run` and `adk web`. Nothing in ADK is forked or patched.')),
    h('p', { class: 'blurb' },
      'Every net on this page is a figure from the README, exported from a net the tests run. Pick one to replay what the verifier found, step by step, or open ',
      h('em', null, 'Play it yourself'),
      ' and fire it by hand. Start with the first: the obvious way to let only the first answer leave, and the run the verifier finds where two leave anyway.'),
    h('div', { class: 'cards' }, cards),
    h('h2', null, 'Reading a net'),
    h('ul', { class: 'legend' }, legend.map(([a, b]) => h('li', null, h('b', null, a), ' ', inline(b)))),
    h('h2', null, 'Get started'),
    h('pre', { class: 'cmd' }, h('code', null, 'pip install adk-libpetri')),
    h('p', { class: 'blurb' }, 'Compile an ADK 2 ',
      h('code', null, 'Workflow'), ', write the net in ADK\'s agent-config YAML, or compose stock subnets in code: the ',
      h('a', { href: `${data.repo}#readme` }, 'README'), ' walks through all three, and ',
      h('a', { href: `${data.repo}/blob/main/docs/guarantees.md` }, 'the guarantees'), ' list what is proved and how far each proof reaches. Python 1.0, Apache 2.0.'),
  );
  document.title = 'adk-libpetri nets';
}

function shell(): void {
  const intro = h('a', { href: '#', 'data-slug': '' }, h('span', null, 'Introduction'));
  const nets = h('nav', { class: 'nets', 'aria-label': 'Nets' }, intro, data.showcases.map((s) =>
    h('a', { href: `#${s.slug}`, 'data-slug': s.slug }, h('span', null, s.title), h('span', { class: 'dots' }, s.claims.map((c) => h('i', { class: `dot dot--${c.verdict}`, title: `${c.label}: ${c.verdict}` }))))));
  document.getElementById('nets')?.replaceChildren(nets);
}

shell();
render();
window.addEventListener('hashchange', render);
