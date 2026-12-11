/*
 * The order-events demo, animated: the storefront publishes OrderPlaced and OrderCancelled for three
 * orders to one topic, every message is copied to two subscriptions, the fulfillment service reacts
 * to the OrderPlaced ones and publishes OrderPaid and OrderShipped back, and the tracker applies
 * everything in order per order_id. The loop plays `just storefront --orders 3 --duplicates 1`,
 * `just inject poison` and `just inject unknown`, and ends on the counts they produce.
 *
 * Beat: many order events go into one topic, every event is copied to two subscriptions, one
 * consumer reacts to a filtered subset and publishes back, the other applies everything in
 * per-order order.
 *
 * Storyboard (seconds; e is a message's emit time, p the time it reaches the topic, n the time its
 * tracker copy reaches the tracker; positions are canvas px):
 *
 *   phase               interval                position                                          easing
 *   pub                 e .. e+0.5              bezier (116,ys) (150,ys) (170,197) (204,197);      quad
 *                                               ys 158 storefront, 248 inject
 *   rail                1.2                     polyline (525,104) (525,52) (204,52) (204,197)     linear
 *   fan, fulfillment    0.35                    bezier (204,197) (204,126) (228,126) (262,126)     quad
 *   fan, tracker        0.35                    bezier (204,197) (204,laneY) (228,laneY) (262,laneY) quad
 *   drop                0.3                     at (262,126), hollow, alpha 1 -> 0                 linear
 *   pipe                0.8                     x 262 -> 470 at 126 or laneY                       linear
 *   enter               0.2                     (470,126) -> (525,126)                             quad
 *   react               0.3                     rests at (525,126); box outlined in the type color none
 *   bounce              0.5 per attempt         x 470 -> 428 -> 470 on its lane; box outlined      quad each way
 *                                               2 px in fail for the first 0.2 s of every attempt
 *   dlq                 0.5                     bezier (470,y) (470,cy) (440,cy) to the dead letter  quad
 *   land                0.25                    bezier (470,laneY) (490,laneY) (500,ty) (tx,ty)    quad
 *   ring                0.25                    rests at the inspect point inside a 12 px ring     none
 *   park                0.5                     bezier from the inspect point via (px,350) to the  quad
 *                                               tile slot (px,420)
 *   cell / parked / dead  until 11.4            resting, no halo, no ghosts                        none
 *   clear               11.4 .. 11.9            every resting sprite and row status, alpha 1 -> 0  linear
 *
 * Speeds and spacing are animation values: the picture shows the order of things, not how long they
 * take (on a local emulator the five delivery attempts take milliseconds).
 *
 * The schedule is the MESSAGES table. Everything else is derived: where a copy goes, whether the
 * filter drops it, what the tracker does with it (a port of decide in ts/src/tracker-state.ts and
 * the event-id dedupe in ts/src/tracker-store.ts), which counter it feeds. Every event time is a multiple of 0.05 s, the
 * frame time, and no sprite lives outside [0.2, 11.9], so nothing crosses the wrap of the loop.
 * problems() fails the render when a computed total, an overlap or a lifetime is off.
 *
 *     node <skill-dir>/scripts/render_gif.mjs docs/flow/order-events-flow-dark.html docs/flow/order-events-flow-dark.gif --max-bytes 2000000
 *     node <skill-dir>/scripts/render_gif.mjs docs/flow/order-events-flow-light.html docs/flow/order-events-flow-light.gif --max-bytes 2000000
 *
 * The wrappers set window.FLOW_THEME to 'dark' or 'light' before loading this file; open either
 * one in a browser to watch the loop live.
 */
(() => {
  // ---------- THEME: the only place colors and fonts are chosen ----------
  // Everything else (tints, rules, meta.keyColors, meta.fonts) is derived from this block.
  // Use lowercase #rrggbb. Both themes match GitHub's default README surface.
  const THEMES = {
    dark: {   // GitHub dark: README surface #0d1117
      paper: '#0d1117', panel: '#161b22', ink: '#f0f6fc', text: '#c9d1d9', muted: '#8b949e',
      accent: '#58a6ff', batch: '#f778ba', out: '#39c5cf', fail: '#f85149',
      sources: ['#58a6ff', '#e3b341', '#3fb950', '#bc8cff'],
      mono: '"JetBrains Mono"', caps: '"Share Tech Mono"',
    },
    light: {  // GitHub light: README surface #ffffff
      paper: '#ffffff', panel: '#f6f8fa', ink: '#1f2328', text: '#424a53', muted: '#59636e',
      accent: '#0969da', batch: '#bf3989', out: '#1b7c83', fail: '#cf222e',
      sources: ['#0969da', '#9a6700', '#1a7f37', '#8250df'],
      mono: '"JetBrains Mono"', caps: '"Share Tech Mono"',
    },
  };
  const THEME = THEMES[window.FLOW_THEME];
  if (!THEME) throw new Error(`FLOW_THEME must be dark or light, got ${window.FLOW_THEME}`);

  const W = 800, H = 450, FPS = 20, T = 12, FRAMES = T * FPS;

  // timing (seconds)
  const PUB = 0.5, FAN = 0.35, PIPE = 0.8, ENTER = 0.2, REACT = 0.3, OUT_GAP = 0.25, RAIL = 1.2;
  const LAND = 0.25, RING = 0.25, PARK = 0.5, DROP = 0.3, ATTEMPT = 0.5, NACK_FLASH = 0.2, DLQ_FLY = 0.5;
  const BANNER = 1.2, CLEAR_AT = 11.4, CLEAR = 0.5;
  const MAX_ATTEMPTS = 5;                                     // max_delivery_attempts in infra/terraform/main.tf
  const EPS = 1e-6;
  // Event times are multiples of the frame time, so a frame lands exactly on an event. The frame
  // time is nudged forward by NUDGE: "at or after" then holds on that frame however the floats rounded.
  const NUDGE = 1e-7;

  // Event types in the order of THEME.sources, with the attribute value each one carries.
  const KINDS = ['placed', 'paid', 'shipped', 'cancelled'];
  const NAMES = { placed: 'OrderPlaced', paid: 'OrderPaid', shipped: 'OrderShipped', cancelled: 'OrderCancelled' };

  // The schedule: what is published and when (e, seconds). order indexes ORDERS; eid is the event id.
  // m5 repeats m1's event id, which is what `--duplicates 1` does. m6 is `inject poison` (bytes that
  // are not an OrderEvent, with the OrderPlaced attribute), m7 `inject unknown` (an event type the
  // tracker has no case for).
  const ORDERS = ['ord-0', 'ord-1', 'ord-2', 'ord-future'];
  const MESSAGES = [
    { id: 'm1', e: 0.2, src: 'storefront', kind: 'placed', order: 0, eid: 'p0', attr: 'OrderPlaced' },
    { id: 'm2', e: 1.0, src: 'storefront', kind: 'placed', order: 1, eid: 'p1', attr: 'OrderPlaced' },
    { id: 'm3', e: 1.8, src: 'storefront', kind: 'placed', order: 2, eid: 'p2', attr: 'OrderPlaced' },
    { id: 'm4', e: 2.4, src: 'storefront', kind: 'cancelled', order: 2, eid: 'c2', attr: 'OrderCancelled' },
    { id: 'm5', e: 3.2, src: 'storefront', kind: 'placed', order: 0, eid: 'p0', attr: 'OrderPlaced' },
    { id: 'm6', e: 5.6, src: 'inject', kind: 'poison', order: null, eid: null, attr: 'OrderPlaced' },
    { id: 'm7', e: 7.5, src: 'inject', kind: 'unknown', order: 3, eid: 'u0', attr: 'OrderRefunded' },
  ];
  const EXPECTED = { published: 15, filtered: 10, handled: 4, applied: 8, duplicates: 3, conflicts: 2, unknown: 1, deadLettered: 2 };
  const EXPECTED_ROWS = ['SHIPPED', 'SHIPPED', 'CANCELLED'];

  // decide(): status a transition needs (null: the order is unseen) and the status it sets.
  const TRANSITIONS = {
    placed: { from: [null], to: 'PLACED' },
    paid: { from: ['PLACED'], to: 'PAID' },
    shipped: { from: ['PAID'], to: 'SHIPPED' },
    cancelled: { from: ['PLACED', 'PAID'], to: 'CANCELLED' },
  };

  // ---------- colors and fonts, derived ----------
  const rgb = hex => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16));
  const mix = (a, b, t) => '#' + rgb(a).map((v, i) => Math.round(v + (rgb(b)[i] - v) * t).toString(16).padStart(2, '0')).join('');
  const veil = (hex, alpha) => `rgba(${rgb(hex).join(',')},${alpha})`;

  const { paper: PAPER, panel: PANEL, ink: INK, text: TEXT, muted: MUTED, accent: ACCENT, batch: BATCH, out: OUT, fail: FAIL } = THEME;
  const RULE = veil(ACCENT, 0.18), RULE_SOLID = veil(ACCENT, 0.42);
  const TOPIC_FILL = mix(PAPER, BATCH, 0.07), PIPE_FILL = mix(PAPER, OUT, 0.07), DLQ_FILL = mix(PAPER, FAIL, 0.07);
  const KIND_COLOR = { placed: THEME.sources[0], paid: THEME.sources[1], shipped: THEME.sources[2], cancelled: THEME.sources[3], poison: FAIL, unknown: INK };

  // ---------- geometry ----------
  const HUB = [204, 197];
  const FUL_Y = 126;                                          // fulfillment pipe and its consumer
  const LANE_Y = [242, 250, 258, 266, 274];                   // tracker pipe: ord-0, ord-1, ord-2, ord-future, no key (poison)
  const POISON_LANE = 4;
  const GATE_X = 262, PIPE_X0 = 268, PIPE_X1 = 428, EDGE_X = 470;
  const FUL_BOX = { x: 470, y: 104, w: 110, h: 44 }, TRK_BOX = { x: 470, y: 222, w: 170, h: 76 };
  const BOX_CENTER = [525, FUL_Y];
  const RAIL_PATH = [[525, 104], [525, 52], [204, 52], [204, 197]];
  const ROW_Y = [238, 254, 270];
  const CELL_X = k => 534 + 8 * k;                            // clear of the row labels, which end at x 513
  const INSPECT_X = 521, UNKNOWN_Y = 286;
  const HUD_X = [16, 146, 276, 406, 536, 666];
  const TILE = { duplicate: 2, conflict: 3, unknown: 4 };     // HUD tile a parked sprite goes to
  const DLQ = [{ x: 280, y: 172, w: 140, h: 28, cell: [408, 186], cy: 186 }, { x: 280, y: 308, w: 140, h: 28, cell: [408, 322], cy: 322 }];
  const COUNTER = [[449, 160], [449, 296]];                   // "k/5" under each pipe end

  // every font the canvas draws with; meta.fonts lists them and `ready` loads them
  const FONTS = {
    label: `500 11px ${THEME.mono}`,
    tag: `11px ${THEME.caps}`,
    title: `12px ${THEME.caps}`,
    val: `600 18px ${THEME.mono}`,
    banner: `600 13px ${THEME.mono}`,
  };
  // the characters the scene draws; a font only loads the subsets that cover what it is asked for
  const GLYPHS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 ·:.-_/+,';

  const cv = document.getElementById('stage');
  const ctx = cv.getContext('2d');
  document.documentElement.style.background = PAPER;
  const stats = { published: 0, filtered: 0, handled: 0, applied: 0, duplicates: 0, conflicts: 0, unknown: 0, deadLettered: 0 };
  let sprites = [];            // everything that moves or rests: a message in flight, or one copy of it
  let reacts = [];             // dwell windows in the fulfillment box
  let rings = [];              // outcome rings at the tracker
  let flashes = [[], []];      // delivery attempt times per consumer: fulfillment, tracker
  let counters = [];           // delivery attempt counters under the pipe ends
  let rows = [[], [], []];     // per order: when each applied event lands, with the status it sets
  let finalRows = [];
  let banners = [];            // outcome banner windows
  let rests = [];              // resting positions and when each starts
  let processed = [];          // tracker copies in the order the tracker handles them
  let staticLayer = null;

  // ---------- helpers ----------
  const easeQuad = u => (u < 0.5 ? 2 * u * u : 1 - Math.pow(-2 * u + 2, 2) / 2);
  const linear = u => u;
  const lerp = (a, b, u) => a + (b - a) * u;
  const mod = (a, n) => ((a % n) + n) % n;
  function bez(p0, c1, c2, p3, u) {
    const v = 1 - u, a = v * v * v, b = 3 * v * v * u, c = 3 * v * u * u, d = u * u * u;
    return [a * p0[0] + b * c1[0] + c * c2[0] + d * p3[0], a * p0[1] + b * c1[1] + c * c2[1] + d * p3[1]];
  }
  const curve = (p0, c1, c2, p3) => u => bez(p0, c1, c2, p3, u);
  function polyline(pts) {                                    // a point at fraction u of the path's length
    const lens = [];
    let total = 0;
    for (let i = 0; i + 1 < pts.length; i++) {
      lens.push(Math.hypot(pts[i + 1][0] - pts[i][0], pts[i + 1][1] - pts[i][1]));
      total += lens[i];
    }
    return u => {
      let d = Math.max(0, Math.min(1, u)) * total, i = 0;
      while (i < lens.length - 1 && d > lens[i]) d -= lens[i++];
      const f = lens[i] ? Math.min(1, d / lens[i]) : 0;
      return [lerp(pts[i][0], pts[i + 1][0], f), lerp(pts[i][1], pts[i + 1][1], f)];
    };
  }
  const seg = (ph, t0, t1, at, ease = linear, extra = {}) => ({ ph, t0, t1, at, ease, ...extra });
  const fadeAt = t => (t < CLEAR_AT ? 1 : Math.max(0, 1 - (t - CLEAR_AT) / CLEAR));

  // ---------- schedule ----------
  // The delivery attempts of the poison message at one consumer: it bounces back from the consumer
  // four times and goes to the dead-letter topic on the fifth. Returns the time it comes to rest.
  function poisonLife(segs, n, y, dlq, consumer) {
    const marks = [];
    for (let k = 1; k <= MAX_ATTEMPTS; k++) {
      const a = n + (k - 1) * ATTEMPT;
      marks.push(a);
      if (k < MAX_ATTEMPTS) {
        segs.push(seg('bounce', a, a + ATTEMPT / 2, u => [lerp(EDGE_X, PIPE_X1, u), y], easeQuad));
        segs.push(seg('bounce', a + ATTEMPT / 2, a + ATTEMPT, u => [lerp(PIPE_X1, EDGE_X, u), y], easeQuad));
      } else {
        segs.push(seg('dlq', a, a + DLQ_FLY, curve([EDGE_X, y], [EDGE_X, dlq.cy], [440, dlq.cy], dlq.cell), easeQuad));
      }
    }
    const end = marks[MAX_ATTEMPTS - 1] + DLQ_FLY;
    flashes[consumer].push(...marks);
    counters.push({ pos: COUNTER[consumer], marks, until: end });
    stats.deadLettered++;
    return end;
  }

  function precompute() {
    // every message that reaches the topic: the published ones, plus what fulfillment derives from each OrderPlaced
    const messages = [];
    for (const m of MESSAGES) {
      const p = m.e + PUB, ys = m.src === 'storefront' ? 158 : 248;
      messages.push({ ...m, p, lead: seg('pub', m.e, p, curve([116, ys], [150, ys], [170, 197], HUB), easeQuad) });
      if (m.kind !== 'placed') continue;
      const done = p + FAN + PIPE + ENTER + REACT;            // fulfillment finishes reacting
      [['paid', 0], ['shipped', OUT_GAP]].forEach(([kind, delay]) => {
        const e = done + delay;
        messages.push({
          id: `${m.id}:${kind}`, src: 'fulfillment', kind, order: m.order, eid: `${m.eid}:${NAMES[kind]}`, attr: NAMES[kind],
          e, p: e + RAIL, lead: seg('rail', e, e + RAIL, polyline(RAIL_PATH)),
        });
      });
    }
    stats.published = messages.length;

    const copies = [];                                        // tracker copies
    for (const m of messages) {
      const color = KIND_COLOR[m.kind], hollow = m.kind === 'unknown';
      const make = (segs, rest) => sprites.push({ color, hollow, segs, rest, t0: segs[0].t0 });
      make([m.lead]);

      // the fulfillment subscription: its filter passes attribute event_type = OrderPlaced
      {
        const segs = [seg('fan', m.p, m.p + FAN, curve(HUB, [204, FUL_Y], [228, FUL_Y], [GATE_X, FUL_Y]), easeQuad)];
        let t = m.p + FAN, rest = null;
        if (m.attr !== 'OrderPlaced') {
          segs.push(seg('drop', t, t + DROP, () => [GATE_X, FUL_Y], linear, { hollow: true, fade: true }));
          stats.filtered++;
        } else {
          segs.push(seg('pipe', t, t + PIPE, u => [lerp(GATE_X, EDGE_X, u), FUL_Y]));
          t += PIPE;
          if (m.kind === 'poison') {
            rest = { ph: 'dead', at: poisonLife(segs, t, FUL_Y, DLQ[0], 0), pos: DLQ[0].cell };
          } else {
            segs.push(seg('enter', t, t + ENTER, u => [lerp(EDGE_X, BOX_CENTER[0], u), FUL_Y], easeQuad));
            t += ENTER;
            segs.push(seg('react', t, t + REACT, () => BOX_CENTER));
            reacts.push({ t0: t, t1: t + REACT });
            stats.handled++;
          }
        }
        make(segs, rest);
      }

      // the tracker subscription: ordering on, one lane per ordering key
      {
        const lane = m.kind === 'poison' ? POISON_LANE : m.order, y = LANE_Y[lane];
        const segs = [seg('fan', m.p, m.p + FAN, curve(HUB, [204, y], [228, y], [GATE_X, y]), easeQuad)];
        const n = m.p + FAN + PIPE;
        segs.push(seg('pipe', m.p + FAN, n, u => [lerp(GATE_X, EDGE_X, u), y]));
        const c = { m, n, y, segs, make, color };
        if (m.kind === 'poison') make(segs, { ph: 'dead', at: poisonLife(segs, n, y, DLQ[1], 1), pos: DLQ[1].cell });
        else copies.push(c);
      }
    }

    // the tracker handles its copies in the order they arrive: decide()
    copies.sort((a, b) => a.n - b.n || a.m.p - b.m.p);
    const seen = new Set(), status = {}, applied = {}, parked = { duplicate: 0, conflict: 0, unknown: 0 };
    copies.forEach((c, rank) => {
      const { m } = c;
      c.rank = rank;
      let outcome;
      if (seen.has(m.eid)) outcome = 'duplicate';
      else {
        seen.add(m.eid);
        if (m.kind === 'unknown') outcome = 'unknown';
        else {
          const tr = TRANSITIONS[m.kind];
          outcome = tr.from.includes(status[m.order] ?? null) ? 'applied' : 'conflict';
          if (outcome === 'applied') status[m.order] = tr.to;
        }
      }
      c.outcome = outcome;
      const landed = c.n + LAND;
      if (outcome === 'applied') {
        const k = applied[m.order] = (applied[m.order] ?? -1) + 1;
        const to = [CELL_X(k), ROW_Y[m.order]];
        c.segs.push(seg('land', c.n, landed, curve([EDGE_X, c.y], [490, c.y], [500, to[1]], to), easeQuad));
        c.rest = { ph: 'cell', at: landed, pos: to };
        rows[m.order].push({ at: landed, text: TRANSITIONS[m.kind].to, color: c.color });
        stats.applied++;
      } else {
        const from = outcome === 'unknown' ? [INSPECT_X, UNKNOWN_Y] : [INSPECT_X, ROW_Y[m.order]];
        const ringColor = { duplicate: MUTED, conflict: FAIL, unknown: INK }[outcome];
        const slot = [HUD_X[TILE[outcome]] + 48 + 8 * parked[outcome]++, 420];
        c.segs.push(seg('land', c.n, landed, curve([EDGE_X, c.y], [490, c.y], [500, from[1]], from), easeQuad));
        c.segs.push(seg('ring', landed, landed + RING, () => from, linear, { ring: ringColor }));
        c.segs.push(seg('park', landed + RING, landed + RING + PARK, curve(from, [slot[0], 350], [slot[0], 350], slot), easeQuad));
        c.rest = { ph: 'parked', kind: outcome, at: landed + RING + PARK, pos: slot };
        rings.push({ key: from.join(','), t0: landed, t1: landed + RING, kind: outcome });
        stats[{ duplicate: 'duplicates', conflict: 'conflicts', unknown: 'unknown' }[outcome]]++;
      }
      c.make(c.segs, c.rest);
    });
    processed = copies;
    finalRows = ORDERS.slice(0, 3).map((_, o) => status[o]);

    for (const s of sprites) if (s.rest) rests.push({ ph: s.rest.ph, pos: s.rest.pos, at: s.rest.at });

    // an outcome banner shows from the first of a run of rings of one kind until it expires or another kind takes over
    for (const r of rings.slice().sort((a, b) => a.t0 - b.t0)) {
      const last = banners[banners.length - 1];
      if (last && last.kind === r.kind && r.t0 < last.until - EPS) { last.until = r.t0 + BANNER; last.cut = false; continue; }
      if (last && r.t0 < last.until - EPS) { last.until = r.t0; last.cut = true; }
      banners.push({ kind: r.kind, from: r.t0, until: r.t0 + BANNER, cut: false });
    }
  }

  // ---------- sprite state at time t ----------
  // every phase a sprite can be in: in flight (halo, trail), or at rest
  const FLYING = new Set(['pub', 'rail', 'fan', 'pipe', 'enter', 'bounce', 'dlq', 'land', 'park']);

  function stateAt(s, t) {
    if (t < s.t0) return null;
    for (const g of s.segs) {
      if (t >= g.t1) continue;
      const u = (t - g.t0) / (g.t1 - g.t0), p = g.at(g.ease(u));
      return { ph: g.ph, x: p[0], y: p[1], c: s.color, hollow: s.hollow || Boolean(g.hollow), alpha: g.fade ? 1 - u : 1, ring: g.ring };
    }
    if (!s.rest || t < s.rest.at || t >= CLEAR_AT + CLEAR) return null;
    return { ph: s.rest.ph, kind: s.rest.kind, x: s.rest.pos[0], y: s.rest.pos[1], c: s.color, hollow: s.hollow, alpha: fadeAt(t) };
  }

  // ---------- drawing ----------
  function text(g, s, x, y, font, color, align = 'left', spacing = '0em') {
    g.font = `${font}, monospace`; g.fillStyle = color; g.textAlign = align; g.letterSpacing = spacing; g.fillText(s, x, y);
  }
  function square(x, y, color, alpha, size = 6, g = ctx) {
    g.globalAlpha = alpha; g.fillStyle = color;
    g.fillRect(Math.round(x - size / 2), Math.round(y - size / 2), size, size);
    g.globalAlpha = 1;
  }
  function hollow(x, y, color, alpha, g = ctx) {
    g.globalAlpha = alpha; g.strokeStyle = color; g.lineWidth = 1.5;
    g.strokeRect(Math.round(x - 3) + 0.75, Math.round(y - 3) + 0.75, 4.5, 4.5);
    g.globalAlpha = 1;
  }
  function ring(x, y, color, size = 12) {
    ctx.globalAlpha = 1; ctx.strokeStyle = color; ctx.lineWidth = 1;
    ctx.strokeRect(Math.round(x - size / 2) + 0.5, Math.round(y - size / 2) + 0.5, size - 1, size - 1);
  }
  const mark = (s, alpha, size, g = ctx) => (s.hollow ? hollow(s.x, s.y, s.c, alpha, g) : square(s.x, s.y, s.c, alpha, size, g));
  const GHOSTS = [[0.05, 0.45], [0.10, 0.25], [0.15, 0.12]];

  function outline(box, color) {
    ctx.globalAlpha = 1; ctx.lineWidth = 2; ctx.strokeStyle = color;
    ctx.beginPath(); ctx.roundRect(box.x, box.y, box.w, box.h, 6); ctx.stroke();
  }

  function drawStatic(g) {
    g.fillStyle = PAPER; g.fillRect(0, 0, W, H);
    text(g, 'ORDER EVENTS · ONE TOPIC · TWO SUBSCRIPTIONS', 16, 24, FONTS.title, ACCENT, 'left', '0.17em');

    const box = (x, y, w, h, fill, stroke, alpha = 1) => {
      g.beginPath(); g.roundRect(x + 0.5, y + 0.5, w - 1, h - 1, 6);
      g.fillStyle = fill; g.fill(); g.globalAlpha = alpha; g.strokeStyle = stroke; g.lineWidth = 1; g.stroke(); g.globalAlpha = 1;
    };
    const pipe = (cy, h) => {
      g.fillStyle = PIPE_FILL; g.fillRect(PIPE_X0, cy - h / 2, PIPE_X1 - PIPE_X0, h);
      g.globalAlpha = 0.7; g.strokeStyle = OUT; g.lineWidth = 1; g.beginPath();
      g.moveTo(PIPE_X0, cy - h / 2 + 0.5); g.lineTo(PIPE_X1, cy - h / 2 + 0.5);
      g.moveTo(PIPE_X0, cy + h / 2 - 0.5); g.lineTo(PIPE_X1, cy + h / 2 - 0.5);
      g.stroke(); g.globalAlpha = 1;
    };

    // producers
    box(16, 134, 100, 48, PANEL, RULE_SOLID);
    text(g, 'storefront', 26, 154, FONTS.label, TEXT);
    text(g, 'TYPESCRIPT', 26, 170, FONTS.tag, MUTED, 'left', '0.14em');
    box(16, 226, 100, 44, PANEL, RULE_SOLID);
    text(g, 'inject', 26, 246, FONTS.label, TEXT);
    text(g, 'PYTHON CLI', 26, 262, FONTS.tag, MUTED, 'left', '0.14em');

    // the topic
    box(180, 104, 48, 186, TOPIC_FILL, BATCH, 0.7);
    text(g, 'order-events-v1', 204, 306, FONTS.label, BATCH, 'center');

    // the return rail: what fulfillment publishes goes back to the topic
    g.setLineDash([4, 3]); g.strokeStyle = veil(ACCENT, 0.30); g.lineWidth = 1; g.beginPath();
    g.moveTo(525.5, 104); g.lineTo(525.5, 52.5); g.lineTo(204.5, 52.5); g.lineTo(204.5, 104);
    g.stroke(); g.setLineDash([]);
    text(g, 'ORDERPAID + ORDERSHIPPED · DERIVED IDS', 364, 44, FONTS.tag, ACCENT, 'center', '0.14em');

    // fulfillment subscription, with its filter gate
    pipe(FUL_Y, 28);
    g.fillStyle = OUT; g.fillRect(GATE_X - 1, 110, 2, 32);
    text(g, 'order-events-v1.fulfillment', GATE_X, 104, FONTS.label, TEXT);
    text(g, 'filter: OrderPlaced only', GATE_X, 160, FONTS.label, MUTED);
    box(FUL_BOX.x, FUL_BOX.y, FUL_BOX.w, FUL_BOX.h, PANEL, RULE_SOLID);
    text(g, 'fulfillment · Python', 480, 164, FONTS.label, MUTED);

    // tracker subscription
    pipe(258, 44);
    text(g, 'order-events-v1.tracker', GATE_X, 226, FONTS.label, TEXT);
    text(g, 'ordered by order_id', GATE_X, 296, FONTS.label, MUTED);
    box(TRK_BOX.x, TRK_BOX.y, TRK_BOX.w, TRK_BOX.h, PANEL, RULE_SOLID);
    ORDERS.slice(0, 3).forEach((name, o) => text(g, name, 480, ROW_Y[o] + 4, FONTS.label, MUTED));
    text(g, 'tracker · TypeScript', 480, 314, FONTS.label, MUTED);

    // one dead-letter topic per subscription
    DLQ.forEach(d => {
      box(d.x, d.y, d.w, d.h, DLQ_FILL, veil(FAIL, 0.5));
      text(g, 'dead-letter topic', d.x + 8, d.y + 18, FONTS.label, MUTED);
    });

    // legend
    text(g, 'EVENT TYPE', 664, 100, FONTS.tag, MUTED, 'left', '0.14em');
    const legend = [...KINDS.map(k => [NAMES[k], KIND_COLOR[k], false]), ['poison bytes', FAIL, false], ['unknown type', INK, true]];
    legend.forEach(([name, color, open], i) => {
      const y = 118 + 16 * i;
      if (open) hollow(668, y - 4, color, 1, g); else square(668, y - 4, color, 1, 6, g);
      text(g, name, 680, y, FONTS.label, TEXT);
    });

    ['IN FLIGHT', 'APPLIED', 'DUPLICATES', 'CONFLICTS', 'UNKNOWN', 'DEAD-LETTERED'].forEach((label, i) => {
      g.beginPath(); g.roundRect(HUD_X[i], 390, 122, 44, 4);
      g.fillStyle = PANEL; g.fill(); g.strokeStyle = RULE; g.lineWidth = 1; g.stroke();
      text(g, label, HUD_X[i] + 10, 406, FONTS.tag, MUTED, 'left', '0.14em');
    });
  }

  function render(i) {
    const t = mod(i, FRAMES) / FPS + NUDGE;
    ctx.globalAlpha = 1;
    ctx.drawImage(staticLayer, 0, 0);

    const counts = {};
    const resting = [], moving = [];
    for (const s of sprites) {
      const st = stateAt(s, t);
      if (!st) continue;
      for (const key of [st.ph, st.kind && `${st.ph}:${st.kind}`]) if (key) counts[key] = (counts[key] ?? 0) + 1;
      if (!FLYING.has(st.ph)) { resting.push(st); continue; }
      const ghosts = [];
      for (const [d, a] of GHOSTS) {
        const g = stateAt(s, t - d);
        if (g && g.ph === st.ph) ghosts.push([g, a]);
      }
      moving.push([st, ghosts]);
    }

    // consumer boxes: lit while fulfillment reacts, outlined in red at each delivery attempt
    if (reacts.some(r => t >= r.t0 && t < r.t1)) outline(FUL_BOX, KIND_COLOR.placed);
    [FUL_BOX, TRK_BOX].forEach((box, c) => { if (flashes[c].some(a => t >= a && t < a + NACK_FLASH)) outline(box, FAIL); });

    // live status of each order's row
    ORDERS.slice(0, 3).forEach((_, o) => {
      const last = rows[o].filter(r => t >= r.at).pop();
      if (!last) return;
      ctx.globalAlpha = fadeAt(t);
      text(ctx, last.text, 566, ROW_Y[o] + 4, FONTS.label, last.color);
      ctx.globalAlpha = 1;
    });

    for (const s of resting) {
      mark(s, s.alpha, 6);
      if (s.ring) ring(s.x, s.y, s.ring);
    }
    for (const [s, ghosts] of moving) {
      square(s.x, s.y, s.c, 0.22, 10);                                // halo
      for (const [g, a] of ghosts) mark(g, a, 6);                     // trail
      mark(s, s.alpha, 6);
    }
    ctx.globalAlpha = 1;

    for (const c of counters) {
      if (t < c.marks[0] || t >= c.until) continue;
      text(ctx, `${c.marks.filter(a => t >= a).length}/${MAX_ATTEMPTS}`, c.pos[0], c.pos[1], FONTS.label, FAIL, 'center');
    }

    const banner = banners.find(b => t >= b.from && t < b.until);
    if (banner) {
      ctx.globalAlpha = !banner.cut && t > banner.until - 0.3 ? (banner.until - t) / 0.3 : 1;
      const label = { duplicate: ['DUPLICATE', TEXT], conflict: ['CONFLICT', FAIL], unknown: ['UNKNOWN TYPE', INK] }[banner.kind];
      text(ctx, label[0], 652, 262, FONTS.banner, label[1]);
      ctx.globalAlpha = 1;
    }

    const flight = [...FLYING].reduce((n, ph) => n + (counts[ph] ?? 0), 0);
    [[flight, INK], [counts.cell ?? 0, OUT], [parkedIn(counts, 'duplicate'), TEXT],
      [parkedIn(counts, 'conflict'), FAIL], [parkedIn(counts, 'unknown'), INK], [counts.dead ?? 0, FAIL]]
      .forEach(([v, c], k) => text(ctx, String(v), HUD_X[k] + 10, 426, FONTS.val, c));
  }

  // ---------- public contract (render_gif.mjs reads this) ----------
  const ready = (async () => {
    await Promise.all(Object.values(FONTS).map(font => document.fonts.load(font, GLYPHS)));
    await document.fonts.ready;
    precompute();
    staticLayer = document.createElement('canvas');
    staticLayer.width = W; staticLayer.height = H;
    drawStatic(staticLayer.getContext('2d'));
    if (!navigator.webdriver) {                                       // preview when opened by hand
      const loop = () => { render(Math.floor((performance.now() / 1000) * FPS)); requestAnimationFrame(loop); };
      requestAnimationFrame(loop);
    }
  })();

  window.scene = {
    meta: {
      width: W, height: H, fps: FPS, frames: FRAMES,
      // the renderer refuses to draw if one of these faces did not load, or loaded after `ready`
      fonts: Object.values(FONTS),
      // colors that carry meaning stay exact in the GIF palette: 1 to 32, distinct, lowercase
      keyColors: [...new Set([PAPER, PANEL, INK, TEXT, MUTED, ACCENT, ...THEME.sources, BATCH, OUT, FAIL])],
    },
    ready,
    frame(i) { render(i); return cv.toDataURL('image/png'); },
    stats,
    problems() {                                                      // schedule sanity, fails the render
      const out = [];
      for (const k of Object.keys(EXPECTED)) if (stats[k] !== EXPECTED[k]) out.push(`${k} is ${stats[k]}, the demo gives ${EXPECTED[k]}`);
      if (finalRows.join() !== EXPECTED_ROWS.join()) out.push(`final row statuses are ${finalRows.join()}, the demo gives ${EXPECTED_ROWS.join()}`);

      // the tracker pipe keeps order per order_id
      ORDERS.forEach((name, o) => {
        const mine = processed.filter(c => c.m.order === o).sort((a, b) => a.m.p - b.m.p);
        for (let k = 1; k < mine.length; k++) {
          if (mine[k].rank < mine[k - 1].rank || mine[k].n <= mine[k - 1].n) out.push(`${name}: two events enter the tracker in a different order than they reached the topic`);
        }
      });

      // one reaction at a time in the fulfillment box
      const dwell = reacts.slice().sort((a, b) => a.t0 - b.t0);
      for (let k = 1; k < dwell.length; k++) if (dwell[k].t0 < dwell[k - 1].t1 - EPS) out.push(`two reactions overlap in the fulfillment box at ${dwell[k].t0.toFixed(2)} s`);

      // one ring at a time per inspect point, one sprite per resting position
      const byKey = {};
      for (const r of rings) (byKey[r.key] ??= []).push(r);
      for (const [key, list] of Object.entries(byKey)) {
        list.sort((a, b) => a.t0 - b.t0);
        for (let k = 1; k < list.length; k++) if (list[k].t0 < list[k - 1].t1 - EPS) out.push(`two rings overlap at (${key}) at ${list[k].t0.toFixed(2)} s`);
      }
      const spots = new Set();
      for (const r of rests) {
        const key = r.pos.join(',');
        if (spots.has(key)) out.push(`two resting sprites share position (${key})`);
        spots.add(key);
      }

      // readable pacing
      for (const b of banners) if (b.until - b.from < BANNER - EPS) out.push(`the ${b.kind} banner at ${b.from.toFixed(2)} s holds ${(b.until - b.from).toFixed(2)} s, under ${BANNER} s`);
      if (ATTEMPT < 0.34) out.push(`ATTEMPT ${ATTEMPT} s flashes the consumer more than 3 times a second`);

      // lifetimes stay inside the loop, and the final state holds before it clears
      for (const s of sprites) {
        const end = s.rest ? CLEAR_AT + CLEAR : s.segs[s.segs.length - 1].t1;
        if (s.t0 < 0 || end > CLEAR_AT + CLEAR + EPS) out.push(`a sprite lives from ${s.t0.toFixed(2)} s to ${end.toFixed(2)} s`);
      }
      const settled = Math.max(...rests.map(r => r.at));
      if (CLEAR_AT - settled < 1 - EPS) out.push(`the final state holds ${(CLEAR_AT - settled).toFixed(2)} s before it clears, under 1 s`);
      return out;
    },
  };

  // parked sprites in one tile: they rest in that tile's slots
  function parkedIn(counts, kind) { return counts[`parked:${kind}`] ?? 0; }
})();
