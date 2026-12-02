/**
 * Tags a README figure (Graphviz SVG of a `dot/*.dot` file) so the player can find its parts,
 * as libpetri's spec site does (`spec-site/src/gen/diagrams.ts`):
 * - every node group gets `data-node="<dot id>"`, `data-kind="place|transition|junction|note"`
 *   and, for a place or a transition, `data-name="<net name>"` (from the ids in the net JSON);
 * - every edge group gets `data-edge="<tail>-><head>"` and `data-arc`: `inhibitor`, `read` and
 *   `reset-output` by the stroke the README conventions give them, else `input` (from a place)
 *   or `output`;
 * - the XML prolog, DOCTYPE, comments and every `id` attribute go, so the string starts with
 *   `<svg` and one page can hold every figure, and so does every `<title>`, which browsers would
 *   show as a tooltip of DOT ids.
 *
 * Pure. Throws when a node of the net is missing from the figure, so a renamed place fails the
 * build instead of drawing no tokens.
 */
import type { NetJson } from './model.js';

const ENTITIES: Readonly<Record<string, string>> = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'" };

export function decodeEntities(text: string): string {
  return text.replace(/&(#x[0-9a-fA-F]+|#\d+|[a-zA-Z]+);/g, (whole, ref: string) => {
    if (ref.startsWith('#x')) return String.fromCodePoint(Number.parseInt(ref.slice(2), 16));
    if (ref.startsWith('#')) return String.fromCodePoint(Number.parseInt(ref.slice(1), 10));
    return ENTITIES[ref] ?? whole;
  });
}

const attr = (v: string): string => v.replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;');

const KINDS: Readonly<Record<string, string>> = { p: 'place', t: 'transition', j: 'junction', n: 'note' };

function arcOf(tail: string, body: string): string {
  const stroke = /<path[^>]*stroke="([^"]+)"/.exec(body)?.[1]?.toLowerCase();
  if (stroke === '#dc3545') return 'inhibitor';
  if (stroke === '#6c757d') return 'read';
  if (stroke === '#fd7e14') return 'reset-output';
  return tail.startsWith('p_') ? 'input' : 'output';
}

const GROUP = /<g id="(?:node|edge)\d+" class="(node|edge)">\s*<title>([^<]*)<\/title>([\s\S]*?)<\/g>/g;

export function annotateSvg(svg: string, net: NetJson): string {
  const names = new Map<string, string>();
  for (const p of net.places) names.set(p.id, p.name);
  for (const t of net.transitions) names.set(t.id, t.name);
  const seen = new Set<string>();
  let out = svg
    .replace(/<\?xml[\s\S]*?\?>/g, '')
    .replace(/<!DOCTYPE[^>]*>/gi, '')
    .replace(/<!--[\s\S]*?-->/g, '');
  out = out.replace(GROUP, (_whole, cls: string, rawTitle: string, body: string) => {
    const title = decodeEntities(rawTitle);
    if (cls === 'edge') {
      const [tail = '', head = ''] = title.split('->');
      return `<g class="edge" data-edge="${attr(`${tail}->${head}`)}" data-arc="${arcOf(tail, body)}">${body}</g>`;
    }
    const kind = KINDS[title.slice(0, 1)] ?? 'note';
    const name = names.get(title);
    if (name !== undefined) seen.add(title);
    const named = name === undefined ? '' : ` data-name="${attr(name)}"`;
    return `<g class="node" data-node="${attr(title)}" data-kind="${kind}"${named}>${body}</g>`;
  });
  out = out.replace(/\s*<title>[^<]*<\/title>/g, '').replace(/\sid="[^"]*"/g, '').trim();
  const missing = [...names.keys()].filter((id) => !seen.has(id));
  if (missing.length > 0) throw new Error(`figure lacks ${missing.join(', ')}`);
  return out.replace(/^<svg /, '<svg preserveAspectRatio="xMidYMid meet" ');
}
