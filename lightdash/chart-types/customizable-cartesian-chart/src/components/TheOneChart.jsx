import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import * as echarts from 'echarts';
import { categoryAxisLayout } from '../lib/categoryAxis';
import * as querySdk from '@lightdash/query-sdk';
import { ActionMenu } from './DataPointActions';
import { deriveValueFormatter } from '../lib/valueFormat';

const { useVizContext, useColorScheme, getFormatted, getRaw, getFieldLabel } = querySdk;

// Lightdash's default org palette ("Masterpiece"), used only when the host
// pushes no colorPalette — the host normally pushes the project's active
// palette, which wins over this.
const FALLBACK_COLORS = ['#8b8cf6', '#ff7a6b', '#ffb898', '#5dd9d2', '#ff7eb9', '#7cde96', '#ffc658', '#a78bfa', '#ff9b9b'];

const METRIC_SLOTS = ['m1', 'm2', 'm3', 'm4'];

// Internal name for the invisible stack-totals series; never a legend entry,
// and the tooltip renders it as a "Total" row.
const STACK_TOTALS_ID = '__stack_totals__';

// Trend companion series share this name prefix; excluded from the legend
// (legend.data lists only real series) and filtered out of the tooltip.
const TREND_ID_PREFIX = '__trend__';
// Break marks on bars cut short by the value axis cap.
const CUT_ID_PREFIX = '__cut__';

// Native legend glyph for line/area-only charts: line segment with a dot.
const LINE_LEGEND_ICON = 'path://M0,5 L5,5 L5,7 L0,7 Z M13,5 L18,5 L18,7 L13,7 Z M9,2 A4,4 0 1,1 9,10 A4,4 0 1,1 9,2 Z';

// Line-family types share the line legend glyph and outside-label color rule.
const isLineFamily = (t) => t === 'line' || t === 'area' || t === 'step';

// Reference line from a formula over the whole plotted population (#5035).
// A tiny recursive-descent parser — the sandbox CSP forbids eval/new Function.
// Grammar: expr = term (± term)*; term = factor (*|/ factor)*;
// factor = number | aggregate | '(' expr ')' | '-' factor.
// Aggregates: avg/mean, median, min, max, sum, count, std/stddev, pNN.
function evaluateAggregateFormula(formula, values) {
    if (!formula.trim() || values.length === 0) return null;
    const sorted = [...values].sort((a, b) => a - b);
    const sum = values.reduce((a, b) => a + b, 0);
    const avg = sum / values.length;
    const percentile = (p) => {
        const t = (Math.min(Math.max(p, 0), 100) / 100) * (sorted.length - 1);
        const lo = Math.floor(t);
        return sorted[lo] + (sorted[Math.ceil(t)] - sorted[lo]) * (t - lo);
    };
    const aggregates = {
        avg,
        mean: avg,
        median: percentile(50),
        min: sorted[0],
        max: sorted[sorted.length - 1],
        sum,
        count: values.length,
        stddev: Math.sqrt(values.reduce((a, v) => a + (v - avg) ** 2, 0) / values.length),
    };
    aggregates.std = aggregates.stddev;
    const tokens = formula.match(/\d*\.?\d+|[a-zA-Z]+\d*|[()+\-*/]/g) ?? [];
    // Reject any character the tokenizer skipped (e.g. ';', '%').
    if (tokens.join('') !== formula.replace(/\s+/g, '')) return null;
    let pos = 0;
    function parseFactor() {
        const t = tokens[pos];
        pos += 1;
        if (t === undefined) throw new Error('unexpected end');
        if (t === '(') {
            const v = parseExpr();
            if (tokens[pos] !== ')') throw new Error('missing )');
            pos += 1;
            return v;
        }
        if (t === '-') return -parseFactor();
        if (/^\d*\.?\d+$/.test(t)) return Number(t);
        const name = t.toLowerCase();
        const pMatch = name.match(/^p(\d{1,3})$/);
        if (pMatch) return percentile(Number(pMatch[1]));
        if (name in aggregates) return aggregates[name];
        throw new Error(`unknown token ${t}`);
    }
    function parseTerm() {
        let v = parseFactor();
        while (tokens[pos] === '*' || tokens[pos] === '/') {
            pos += 1;
            v = tokens[pos - 1] === '*' ? v * parseFactor() : v / parseFactor();
        }
        return v;
    }
    function parseExpr() {
        let v = parseTerm();
        while (tokens[pos] === '+' || tokens[pos] === '-') {
            pos += 1;
            v = tokens[pos - 1] === '+' ? v + parseTerm() : v - parseTerm();
        }
        return v;
    }
    try {
        const result = parseExpr();
        return pos === tokens.length && Number.isFinite(result) ? result : null;
    } catch {
        return null;
    }
}

// resolveValueColor is missing from older server-side SDK builds — resolve it
// dynamically and fall back to the host-pushed valueColors map, then palette.
const resolveCatColor = (context, fieldId, rawValue, index, palette) => {
    if (fieldId) {
        if (typeof querySdk.resolveValueColor === 'function') {
            const c = querySdk.resolveValueColor(context, fieldId, rawValue, index);
            if (c) return c;
        } else {
            const c = context.valueColors?.[fieldId]?.[String(rawValue)];
            if (c) return c;
        }
    }
    return palette[index % palette.length];
};

// Split color groups: "Label=prefix1|prefix2=#hex" rules separated by ";",
// e.g. "Anthropic=claude=#6366F1;OpenAI=gpt|o1|o3=#34D399". A split value
// belongs to the first rule one of whose prefixes it starts with (ignoring
// case). Rules that do not parse are skipped.
const HEX_COLOR = /^#([0-9a-f]{3}|[0-9a-f]{6})$/i;
const parseColorGroups = (text) => String(text ?? '')
    .split(';')
    .map((rule) => rule.split('=').map((part) => part.trim()))
    .filter((parts) => parts.length === 3 && parts[0] !== '' && HEX_COLOR.test(parts[2]))
    .map(([label, prefixes, color]) => ({
        label,
        color,
        prefixes: prefixes.split('|').map((x) => x.trim().toLowerCase()).filter((x) => x !== ''),
    }))
    .filter((rule) => rule.prefixes.length > 0);
const colorGroupOf = (rules, ...names) => {
    const texts = names.filter((n) => n !== null && n !== undefined).map((n) => String(n).trim().toLowerCase());
    return rules.findIndex((rule) => rule.prefixes.some((prefix) => texts.some((t) => t.startsWith(prefix))));
};
// Shades within a group: the base color for its largest series, then lighter
// tints. Five distinct steps before the cycle repeats.
const GROUP_TINTS = [0, 0.28, 0.48, 0.64, 0.77];
const UNMATCHED_GROUP_COLOR = '#71717a';
const tint = (hex, amount) => {
    const full = hex.length === 4 ? `#${[...hex.slice(1)].map((c) => c + c).join('')}` : hex;
    const channel = (at) => {
        const v = parseInt(full.slice(at, at + 2), 16);
        return Math.round(v + (255 - v) * amount).toString(16).padStart(2, '0');
    };
    return `#${channel(1)}${channel(3)}${channel(5)}`;
};

// Shade rank: keywords, strongest first ("opus,sonnet,haiku"). With a list
// set, a series' shade inside its color group comes from the keyword its name
// carries, not from its size. A keyword matches whole parts of the name only:
// the name is cut at - _ . / : and spaces, and the keyword must equal one part
// or a run of parts in a row ("mini" is not found in "gemini", "flash-lite"
// is found in "gemini-3.5-flash-lite"). When several keywords match, the
// longest wins (most parts, then most letters), so "flash-lite" beats "flash".
// The winning keyword's place in the list maps
// onto a fixed ramp from the group's base color (first keyword) to a light
// tint (last keyword). The shade is therefore the same on every chart,
// whatever else is drawn. Series sharing a keyword sit side by side on the
// ramp, the later name first ("5-5" before "4-5"); series matching no keyword
// are lighter than every keyword and keep their order by size. With the
// unranked option set to middle they take a middle shade instead, between two
// listed words, and sit there in the order.
const nameParts = (text) => String(text ?? '').toLowerCase().split(/[-_./:\s]+/).filter((part) => part !== '');
const parseShadeList = (text) => String(text ?? '')
    .split(',')
    .map((word) => nameParts(word))
    .filter((parts) => parts.length > 0);
// One list for every color group ("opus,sonnet,haiku"), or one list per group
// separated by ";", in the order of the color group rules
// ("opus,sonnet,haiku;astra,pro,mini;ultra,pro,flash"). Each group's ramp
// spans its own list, so every group's first word gets that group's base
// color. A group with no list, or an empty one, shades by size.
const parseShadeRank = (text) => {
    const lists = String(text ?? '').split(';').map(parseShadeList);
    return lists.length === 1 ? () => lists[0] : (groupIndex) => lists[groupIndex] ?? [];
};
const hasRun = (parts, run) => {
    for (let at = 0; at + run.length <= parts.length; at += 1) {
        if (run.every((part, i) => parts[at + i] === part)) return true;
    }
    return false;
};
// The ranked ramp stays close to the group's own color: the first word is the
// base color, the last word a half-and-half mix with white, the words between
// evenly spaced. Names with no listed word are at 40% strength: lighter than
// any listed word, still visibly the group's color. With the unranked option
// set to middle they sit in the middle of the ramp instead, half a step off
// the listed words, so they read as full members of the group.
const RANK_TINT_MAX = 0.5;
const UNRANKED_TINT = 0.6;
const UNRANKED_TINT_MAX = 0.66;
// A ranked shade must also stand out from the tile behind it, light or dark.
// A light base (amber, mint) mixed with white drops below that on a white
// tile, so such a shade is then darkened, keeping its paler hue, until it
// reaches the floor. The base color itself is never altered.
const MIN_FILL_CONTRAST = 1.6;
const LIGHT_TILE = '#ffffff';
const DARK_TILE = '#101112';
const channelsOf = (hex) => {
    const full = hex.length === 4 ? `#${[...hex.slice(1)].map((c) => c + c).join('')}` : hex;
    return [1, 3, 5].map((at) => parseInt(full.slice(at, at + 2), 16));
};
const hexOf = (channels) => `#${channels.map((v) => Math.max(0, Math.min(255, Math.round(v))).toString(16).padStart(2, '0')).join('')}`;
const luminanceOf = (channels) => {
    const [r, g, b] = channels.map((v) => {
        const c = v / 255;
        return c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
    });
    return 0.2126 * r + 0.7152 * g + 0.0722 * b;
};
const contrastBetween = (a, b) => {
    const [hi, lo] = [luminanceOf(a), luminanceOf(b)].sort((x, y) => y - x);
    return (hi + 0.05) / (lo + 0.05);
};
const rankedShade = (base, amount) => {
    if (amount <= 0) return tint(base, 0);
    let channels = channelsOf(tint(base, amount));
    const light = channelsOf(LIGHT_TILE);
    const dark = channelsOf(DARK_TILE);
    if (contrastBetween(channels, light) < MIN_FILL_CONTRAST) {
        // Darken evenly (same hue and paleness) to the floor against white.
        let lo = 0;
        let hi = 1;
        for (let i = 0; i < 20; i += 1) {
            const mid = (lo + hi) / 2;
            if (contrastBetween(channels.map((v) => v * mid), light) >= MIN_FILL_CONTRAST) lo = mid;
            else hi = mid;
        }
        channels = channels.map((v) => v * lo);
    }
    if (contrastBetween(channels, dark) < MIN_FILL_CONTRAST) {
        // Too close to a dark tile: lighten to the floor against it.
        let lo = 0;
        let hi = 1;
        for (let i = 0; i < 20; i += 1) {
            const mid = (lo + hi) / 2;
            if (contrastBetween(channels.map((v) => v + (255 - v) * mid), dark) >= MIN_FILL_CONTRAST) hi = mid;
            else lo = mid;
        }
        channels = channels.map((v) => v + (255 - v) * hi);
    }
    return hexOf(channels);
};
// items: [{ names: [raw, label], size, ...rest }]. Returns the same items in
// shade order (darkest first), each with its tint (0 = base color).
const shadePlan = (items, keywords, unrankedMiddle = false) => {
    if (keywords.length === 0) {
        // No list: the largest takes the base color, then lighter tints.
        return [...items]
            .sort((x, y) => y.size - x.size)
            .map((item, rank) => ({ ...item, tint: GROUP_TINTS[rank % GROUP_TINTS.length] }));
    }
    const step = keywords.length > 1 ? RANK_TINT_MAX / (keywords.length - 1) : RANK_TINT_MAX;
    const keywordOf = (item) => {
        const names = item.names.filter((n) => n !== null && n !== undefined).map(nameParts);
        let best = -1;
        keywords.forEach((run, at) => {
            if (!names.some((parts) => hasRun(parts, run))) return;
            const longer = best === -1
                || run.length > keywords[best].length
                || (run.length === keywords[best].length && run.join('').length > keywords[best].join('').length);
            if (longer) best = at;
        });
        return best;
    };
    const nameOf = (item) => String(item.names[item.names.length - 1] ?? item.names[0] ?? '');
    const bySlot = new Map();
    const unranked = [];
    items.forEach((item) => {
        const at = keywordOf(item);
        if (at === -1) unranked.push(item);
        else {
            if (!bySlot.has(at)) bySlot.set(at, []);
            bySlot.get(at).push(item);
        }
    });
    const out = [];
    [...bySlot.keys()].sort((x, y) => x - y).forEach((at) => {
        const slot = bySlot.get(at).sort((x, y) => nameOf(y).localeCompare(nameOf(x), undefined, { numeric: true, sensitivity: 'base' }));
        // Neighbours inside one keyword take small steps beside its place on
        // the ramp, never past the last word's half-strength mix.
        const within = Math.min(step, 0.06) / slot.length;
        const start = Math.max(0, Math.min(at * step, RANK_TINT_MAX - (slot.length - 1) * within));
        slot.forEach((item, i) => out.push({ ...item, ranked: true, tint: start + i * within }));
    });
    unranked.sort((x, y) => y.size - x.size);
    if (!unrankedMiddle) {
        unranked.forEach((item, i) => out.push({ ...item, ranked: true, tint: Math.min(UNRANKED_TINT_MAX, UNRANKED_TINT + i * 0.02) }));
        return out;
    }
    // The middle of the ramp, half a step past a listed word so no listed
    // word has the very same shade. They go after the last name of the middle
    // word; the listed names keep their order by word.
    const middleWord = keywords.length > 1 ? Math.floor((keywords.length - 1) / 2) : 0;
    const middle = keywords.length > 1 ? (middleWord + 0.5) * step : RANK_TINT_MAX / 2;
    const unrankedWithin = (Math.min(step, 0.06) * 0.4) / Math.max(unranked.length, 1);
    const placed = unranked.map((item, i) => ({ ...item, ranked: true, tint: Math.min(RANK_TINT_MAX, middle + i * unrankedWithin) }));
    const before = [...bySlot.keys()].filter((at) => at <= middleWord).reduce((count, at) => count + bySlot.get(at).length, 0);
    out.splice(before, 0, ...placed);
    return out;
};

const asDate = (v) => {
    if (v instanceof Date) return Number.isNaN(v.getTime()) ? null : v;
    if (typeof v !== 'string' && typeof v !== 'number') return null;
    const d = new Date(v);
    return Number.isNaN(d.getTime()) ? null : d;
};
// Auto-detect only treats ISO-shaped values as dates (what hosts send for
// date dimensions). Browsers parse far more: Chrome reads "Store location 01"
// as January 2001, which turned such categories into a time axis.
const ISO_DATE = /^\d{4}-\d{2}(-\d{2})?([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?)?(Z|[+-]\d{2}(:?\d{2})?)?$/;
const asNumber = (v) => {
    if (typeof v === 'number' && Number.isFinite(v)) return v;
    if (typeof v === 'string' && v.trim() !== '' && !Number.isNaN(Number(v))) return Number(v);
    return null;
};
// Date buckets on a time axis (GLITCH-911). A week/month/… dimension arrives
// as bucket starts: warehouse dates at UTC midnight ("2026-09-14T00:00:00Z"),
// or at local midnight for zone-less strings. Plotted in the viewer's zone, a
// UTC-midnight bucket lands at 02:00 (Berlin) or on the previous day (Los
// Angeles), and ECharts' own ticks fall between buckets ("9, 11, 13…").
const DAY_MS = 864e5;
const BUCKET_MS = { day: DAY_MS, week: 7 * DAY_MS, month: 30 * DAY_MS, quarter: 91 * DAY_MS, year: 365 * DAY_MS };
const HOST_INTERVALS = { DAY: 'day', WEEK: 'week', MONTH: 'month', QUARTER: 'quarter', YEAR: 'year' };
// Host date formats per interval (getDateFormat in Lightdash): YYYY-MM-DD for
// day and week, YYYY-MM, YYYY-[Q]Q, YYYY.
const LABEL_INTERVALS = [
    [/^\d{4}$/, 'year'],
    [/^\d{4}-Q[1-4]$/, 'quarter'],
    [/^\d{4}-\d{2}$/, 'month'],
];

/**
 * The bucket a time axis's x values represent, or null for timestamps.
 * The host's field format names the interval when the field declares one;
 * otherwise the host's label shape, then the spacing of the values, decide.
 * `utc` says the buckets start at UTC (not local) midnight, so the axis must
 * lay out in UTC to keep each bucket on its own date.
 */
function detectTimeBucket(xs, hostInterval) {
    const vals = xs.map((x) => x.val).filter((v) => typeof v === 'number');
    if (!vals.length) return null;
    const utc = vals.every((v) => v % DAY_MS === 0);
    if (!utc && !vals.every((v) => new Date(v).getHours() === 0 && new Date(v).getMinutes() === 0 && v % 60000 === 0)) return null;
    const parts = (v) => {
        const d = new Date(v);
        return utc
            ? { y: d.getUTCFullYear(), m: d.getUTCMonth(), day: d.getUTCDate(), dow: d.getUTCDay() }
            : { y: d.getFullYear(), m: d.getMonth(), day: d.getDate(), dow: d.getDay() };
    };
    const known = HOST_INTERVALS[String(hostInterval ?? '').toUpperCase()];
    if (hostInterval && !known && /HOUR|MINUTE|SECOND|RAW/i.test(String(hostInterval))) return null;
    const byLabel = LABEL_INTERVALS.find(([re]) => xs.every((x) => re.test(String(x.label ?? ''))))?.[1];
    let unit = known ?? byLabel;
    if (!unit) {
        const p = vals.map(parts);
        const sorted = [...vals].sort((a, b) => a - b);
        const gaps = sorted.slice(1).map((v, i) => v - sorted[i]);
        // DST moves a local-midnight bucket by an hour; round to whole days.
        const gapDays = gaps.map((g) => Math.round(g / DAY_MS));
        if (p.every((q) => q.day === 1)) {
            const months = p.map((q) => q.y * 12 + q.m).sort((a, b) => a - b);
            const monthGaps = months.slice(1).map((mi, i) => mi - months[i]);
            if (p.every((q) => q.m === 0) && vals.length > 1) unit = 'year';
            else if (vals.length > 1 && p.every((q) => q.m % 3 === 0) && monthGaps.every((g) => g % 3 === 0)) unit = 'quarter';
            else if (vals.length > 1) unit = 'month';
        }
        if (!unit && vals.length > 1 && gapDays.every((g) => g % 7 === 0) && p.every((q) => q.dow === p[0].dow)) unit = 'week';
        unit = unit ?? 'day';
    }
    return { unit, ms: BUCKET_MS[unit], utc };
}

const parseNumMaybe = (s) => {
    const n = asNumber(s);
    return n === null ? undefined : n;
};
// Compact numbers always use K, M, B and T ("10K", "63.3M"), like the host's
// compact format. The viewer's own locale is not used for these: British
// English, for one, writes millions as "m", which reads as milli.
const COMPACT_NUMBER = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 });
// `decimals` fixes the decimal places of a number under a thousand, so the
// labels of one series read "12.50", "3.00", "7.25" and not "12.5", "3", "7.25".
const compact = (v, decimals) => {
    if (typeof v !== 'number' || !Number.isFinite(v)) return v;
    const a = Math.abs(v);
    if (a >= 1000) return COMPACT_NUMBER.format(v);
    if (decimals === undefined) return new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 }).format(v);
    return new Intl.NumberFormat(undefined, { minimumFractionDigits: decimals, maximumFractionDigits: decimals }).format(v);
};
// The decimal places one series' labels share: the most any of its values
// needs, up to two. A label only ever gains zeros ("100.00" beside "0.04");
// no value is written with fewer places than it would have alone. Values of
// a thousand or more are written compact and do not count. Whole numbers
// only: none.
const sharedDecimals = (values) => {
    let needed = 0;
    values.forEach((v) => {
        if (typeof v !== 'number' || !Number.isFinite(v)) return;
        const a = Math.abs(v);
        if (a >= 1000) return;
        const rounded = Math.round(a * 100) / 100;
        if (!Number.isInteger(rounded)) needed = Math.max(needed, Number.isInteger(Math.round(rounded * 100) / 10) ? 1 : 2);
    });
    return needed;
};
// Value axis cap: with the option on, an axis whose largest value is more
// than CAP_TRIGGER times its 90th-percentile value (nearest rank, over the
// values above zero) ends just above that percentile, on a round number.
// One or two giants then no longer flatten every other bar.
const CAP_PERCENTILE = 0.9;
const CAP_TRIGGER = 3;
const CAP_HEADROOM = 1.15;
const CAP_SMALLEST = 1e-6;
const NICE_STEPS = [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10];
const niceCeil = (x) => {
    const magnitude = 10 ** Math.floor(Math.log10(x));
    // The slack is a share of x, so very small values round the same way
    const step = NICE_STEPS.find((n) => n * magnitude >= x * (1 - 1e-9)) ?? 10;
    return Number((step * magnitude).toPrecision(12));
};
const outlierCap = (values) => {
    const positive = values.filter((v) => typeof v === 'number' && Number.isFinite(v) && v > 0).sort((a, b) => a - b);
    if (positive.length < 4) return null;
    const reference = positive[Math.max(0, Math.ceil(CAP_PERCENTILE * positive.length) - 1)];
    const max = positive[positive.length - 1];
    if (max <= reference * CAP_TRIGGER) return null;
    const cap = niceCeil(reference * CAP_HEADROOM);
    // Values this small are left to the axis' own scale
    if (cap < CAP_SMALLEST) return null;
    return cap < max ? cap : null;
};
function Placeholder({ children }) {
    // Transparent canvas: the host tile's surface shows through. --ll-text
    // (not muted) keeps the message readable on the dark tile surface.
    return (
        <div style={{ height: '100vh', display: 'flex', alignItems: 'center', justifyContent: 'center', textAlign: 'center', padding: 24, background: 'transparent', color: 'var(--ll-text)', fontFamily: 'var(--ll-font)', fontSize: 14 }}>
            {children}
        </div>
    );
}

// Grids contain their axis titles as well as the tick labels (GLITCH-909).
// `containLabel` reserved room for tick labels only, so a Y title placed a
// fixed 48px from the axis line hung off the tile whenever the ticks were
// short ("100"). ECharts 6's outer bounds shrink the plot until labels AND
// names fit inside the grid's box, and `nameMoveOverlap` seats each title
// just past its tick labels — however wide they are.
const CONTAIN_LABELS_AND_TITLES = { outerBoundsMode: 'same', outerBoundsContain: 'all' };
const AXIS_TITLE_LAYOUT = { nameLocation: 'center', nameMoveOverlap: true, nameGap: 10 };

// Scroll-to-zoom needs a held modifier (GLITCH-910): a bare wheel over the
// chart scrolls the dashboard. ECharts' own modifiers stop at ctrl/alt/shift,
// so ⌘ (the macOS convention) is handled by zoomOnMetaWheel below; ctrl stays
// native, which also covers trackpad pinch (browsers report it as ctrl+wheel).
const IS_MAC = typeof navigator !== 'undefined' && /Mac|iPhone|iPad/.test(navigator.platform || navigator.userAgent || '');
const WHEEL_ZOOM_HINT = IS_MAC ? 'Hold ⌘ and scroll to zoom' : 'Hold Ctrl and scroll to zoom';
const WHEEL_HINT_MS = 1400;

// ⌘+wheel zoom around the pointer, mirroring ECharts' ctrl+wheel: wheel up
// narrows the window, wheel down widens it, keeping the x under the pointer.
function zoomOnMetaWheel(chart, event, hostEl) {
    const zooms = chart.getOption().dataZoom ?? [];
    const index = zooms.findIndex((dz) => dz.type === 'inside' && !dz.disabled && dz.zoomOnMouseWheel);
    if (index < 0) return;
    const { start = 0, end = 100 } = zooms[index];
    // Grid rect: ECharts exposes no public getter; fall back to the whole chart.
    const rect = chart.getModel?.().getComponent('grid', 0)?.coordinateSystem?.getRect?.() ?? { x: 0, width: chart.getWidth() };
    const px = event.clientX - hostEl.getBoundingClientRect().left;
    const at = Math.min(1, Math.max(0, (px - rect.x) / Math.max(rect.width, 1)));
    const delta = event.deltaY * (event.deltaMode === 1 ? 16 : 1);
    // A mouse notch (~100px) steps ~15%; trackpad deltas are small and many.
    const factor = Math.min(1.4, Math.max(0.7, Math.exp(delta * 0.0015)));
    const span = Math.min(100, Math.max(1, (end - start) * factor));
    const pivot = start + at * (end - start);
    const nextStart = Math.min(100 - span, Math.max(0, pivot - at * span));
    chart.dispatchAction({ type: 'dataZoom', dataZoomIndex: index, start: nextStart, end: nextStart + span });
}

const cssToken = (name, fallback) => {
    if (typeof document === 'undefined') return fallback;
    const v = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    return v || fallback;
};

export default function TheOneChart() {
    const context = useVizContext();
    const hostColorScheme = useColorScheme();
    const { fieldMapping, rows, options, colorPalette, ready, underlyingData, drillDown, pointMenu } = context;
    // useVizContext() returns a fresh wrapper object on every render, so
    // depending on it directly rebuilt the model and the whole chart on any
    // state change — a point-menu click, the drag-zoom flag — throwing away
    // zoom, hover, and legend state. Key the data-dependent work on the
    // host-pushed fields instead; their identity only changes on a push.
    const vizData = useMemo(
        () => context,
        // eslint-disable-next-line react-hooks/exhaustive-deps
        [fieldMapping, rows, options, colorPalette, ready, context.fields, context.seriesColors, context.valueColors, context.pivotDetails],
    );

    const xField = fieldMapping['x'];
    const splitField = fieldMapping['splitBy'];
    // A metric chosen as the reference line's source (#6298) is a reference,
    // not data: it draws as the line, never as its own series.
    const refLineSlot = options.markLineType === 'metric' && ['m2', 'm3', 'm4'].includes(options.markLineMetric ?? 'm2') ? options.markLineMetric ?? 'm2' : null;
    const refLineField = refLineSlot ? fieldMapping[refLineSlot] : null;
    // An optional metric bound to a column with no values draws nothing, so
    // leave it out: the host's sample/preview context binds every declared
    // slot, and an empty one would otherwise add a dead legend entry. m1 is
    // required and always kept, so empty results keep their empty state.
    const metricFields = METRIC_SLOTS.map((s) => ({ slot: s, id: fieldMapping[s] }))
        .filter((m) => m.id && m.slot !== refLineSlot && (m.slot === 'm1' || (rows ?? []).some((r) => getRaw(r, m.id) != null)));

    const opt = (name, fb) => (options[name] !== undefined ? options[name] : fb);
    const seriesType = String(opt('seriesType', 'line'));
    const typeOverride = { m2: String(opt('m2Type', 'auto')), m3: String(opt('m3Type', 'auto')), m4: String(opt('m4Type', 'auto')) };
    const lineDash = {
        m1: String(opt('m1LineStyle', 'solid')),
        m2: String(opt('m2LineStyle', 'solid')),
        m3: String(opt('m3LineStyle', 'solid')),
        m4: String(opt('m4LineStyle', 'solid')),
    };
    const stack = String(opt('stack', 'none'));
    const splitOtherAgg = String(opt('splitOtherAgg', 'sum'));
    const splitTopN = Math.max(0, Number(opt('splitTopN', 0)) || 0);
    // 'none' (default): split series keep the order their values arrive in.
    // 'total': largest total first, so it sits at the bottom of a stack and
    // first in the legend; "Other" always stays last.
    const splitSort = String(opt('splitSort', 'none')) === 'total' ? 'total' : 'none';
    const splitColorGroupsText = String(opt('splitColorGroups', '') ?? '');
    const splitShadeRankText = String(opt('splitShadeRank', '') ?? '');
    const splitShadeUnrankedMiddle = opt('splitShadeUnranked', 'lightest') === 'middle';
    // 'horizontal' turns a bar chart on a category axis on its side: one
    // bar per category down the y axis, values along the x axis.
    const orientation = String(opt('orientation', 'vertical')) === 'horizontal' ? 'horizontal' : 'vertical';
    const layout = String(opt('layout', 'combined'));
    const panelColumns = String(opt('panelColumns', 'auto'));
    const panelArrangement = String(opt('panelArrangement', 'grid'));
    const sharedY = Boolean(opt('sharedY', true));
    const maxPanels = Math.max(1, Number(opt('maxPanels', 12)) || 12);
    const smooth = Boolean(opt('smooth', false));
    const showSymbols = Boolean(opt('showSymbols', false));
    const xTimeFormat = String(opt('xTimeFormat', 'auto'));
    const xTimeFormatCustom = String(opt('xTimeFormatCustom', ''));
    const xCustomOrder = String(opt('xCustomOrder', ''));
    const symbolSize = Number(opt('symbolSize', 6));
    const lineWidth = Number(opt('lineWidth', 2));
    const areaOpacity = Number(opt('areaOpacity', 40)) / 100;
    const barBorderRadius = Number(opt('barBorderRadius', 2));
    const showDataLabels = Boolean(opt('showDataLabels', false));
    const dataLabelPoints = String(opt('dataLabelPoints', 'all'));
    const stackTotalLabels = Boolean(opt('stackTotalLabels', false));
    const lightdashLabels = Boolean(opt('lightdashLabels', true));

    const xAxisType = String(opt('xAxisType', 'auto'));
    const yAxisType = String(opt('yAxisType', 'value'));
    const yMin = parseNumMaybe(opt('yMin', ''));
    const yMax = parseNumMaybe(opt('yMax', ''));
    const yInverse = Boolean(opt('yInverse', false));
    // Whole-number ticks, for counts that only come in integers.
    const yIntegerTicks = Boolean(opt('yIntegerTicks', false));
    const capOutliers = Boolean(opt('capOutliers', false));
    const y2IntegerTicks = Boolean(opt('y2IntegerTicks', false));
    // A color of its own for a metric (m1Color to m4Color), when the chart
    // plots separate metrics. Ignored with a split, where colors belong to the
    // split values, and when the text is not a hex color.
    const metricColor = (slot) => {
        const value = String(opt(`${slot}Color`, '') ?? '').trim();
        return !splitField && HEX_COLOR.test(value) ? value : null;
    };
    const yRange = String(opt('yRange', 'includeZero'));
    const percentZeroBaseline = Boolean(opt('percentZeroBaseline', true));
    const dualAxis = Boolean(opt('dualAxis', false));
    const rightFlags = { m2: Boolean(opt('m2Right', false)), m3: Boolean(opt('m3Right', false)), m4: Boolean(opt('m4Right', false)) };
    const farRightAxisMetric = String(opt('farRightAxisMetric', 'none'));
    const showAxisTitles = Boolean(opt('showAxisTitles', true));
    const xName = String(opt('xName', ''));
    const yName = String(opt('yName', ''));
    const yRightName = String(opt('yRightName', ''));
    const xLabelRotate = Number(opt('xLabelRotate', 0));
    const axisLabelFontSize = Math.min(24, Math.max(8, Number(opt('axisLabelFontSize', 11.5)) || 11.5));
    const xLabelAutoRotate = Boolean(opt('xLabelAutoRotate', true));
    const showSplitLines = Boolean(opt('showSplitLines', true));
    const boundaryGap = Boolean(opt('xBoundaryGap', false));

    const markLineType = String(opt('markLineType', 'none'));
    const markLineValue = String(opt('markLineValue', ''));
    const markLineFormula = String(opt('markLineFormula', ''));
    const markLineStyle = String(opt('markLineStyle', 'dashed'));
    const markLineWidth = Math.max(1, Number(opt('markLineWidth', 1)) || 1);
    const markLineMetric = String(opt('markLineMetric', 'm2'));
    const markLineFrom = String(opt('markLineFrom', '')).trim();
    const markLineTo = String(opt('markLineTo', '')).trim();
    const markLineLabel = String(opt('markLineLabel', 'end'));
    const markLineOpacity = Math.min(100, Math.max(10, Number(opt('markLineOpacity', 100)) || 100)) / 100;
    const markLineBehind = Boolean(opt('markLineBehind', false));
    const shadeFuture = Boolean(opt('shadeFuture', false));
    const trendLine = String(opt('trendLine', 'none'));
    const markMaxMin = Boolean(opt('markMaxMin', false));
    const markAreaFrom = parseNumMaybe(opt('markAreaFrom', ''));
    const markAreaTo = parseNumMaybe(opt('markAreaTo', ''));

    const showBand = Boolean(opt('showBand', false));
    const bandPercent = Number(opt('bandPercent', 15));
    const bandOpacity = Number(opt('bandOpacity', 18)) / 100;

    const title = String(opt('title', ''));
    const showLegend = Boolean(opt('showLegend', true));
    const legendPosition = String(opt('legendPosition', 'top'));
    // 'groups': with color groups and a split, the legend lists the groups
    // (label and base color), not every series.
    const legendMode = String(opt('legendMode', 'series')) === 'groups' ? 'groups' : 'series';
    const showTooltip = Boolean(opt('showTooltip', true));
    const tooltipTrigger = String(opt('tooltipTrigger', 'axis'));
    const tooltipStackPercent = Boolean(opt('tooltipStackPercent', false));
    const dataZoom = String(opt('dataZoom', 'none'));
    const showToolbox = Boolean(opt('showToolbox', false));
    const animation = Boolean(opt('animation', true));

    const chartRef = useRef(null);
    const roRef = useRef(null);
    const metaRef = useRef([]); // seriesMeta[si][di] = { sourceRow, metricSlot, ... }
    const actionableRef = useRef(false);
    const pointMenuRef = useRef(null);
    const [chartInst, setChartInst] = useState(null);
    // Auto-rotated category labels and thinned date-bucket labels depend on
    // the plot width, which changes on resize without an effect re-run. The
    // effect publishes how to re-decide; the resize observer bumps layoutTick
    // only when the decision changes.
    const layoutDecisionRef = useRef(null);
    const [layoutTick, setLayoutTick] = useState(0);
    // Drag (#9093) or ⌘/Ctrl+scroll zoom: whether the x axis is currently zoomed in, for the reset control.
    const [zoomed, setZoomed] = useState(false);
    // Scroll-to-zoom (GLITCH-910): whether the current option wires wheel
    // zoom, and the transient "hold ⌘/Ctrl" hint an unmodified wheel shows.
    const wheelZoomRef = useRef(false);
    const [wheelHint, setWheelHint] = useState(false);
    const wheelHintTimer = useRef(null);
    const wheelOffRef = useRef(null);
    useEffect(() => () => clearTimeout(wheelHintTimer.current), []);
    const [menu, setMenu] = useState(null); // { x, y, datum }

    const palette = colorPalette && colorPalette.length ? colorPalette : FALLBACK_COLORS;
    const actionable = Boolean(pointMenu?.enabled || underlyingData?.enabled || drillDown?.enabled);

    // A metric slot's display name: the "Metric N name" option when set,
    // otherwise the host's field label (getFieldLabel falls back to the raw
    // id only for hosts that predate field metadata).
    const metricName = (slot, id) => {
        const custom = options[`${slot}Name`];
        return typeof custom === 'string' && custom.trim() !== '' ? custom.trim() : getFieldLabel(vizData, id);
    };

    // The reference metric's value: its single value when constant (a target
    // column), otherwise the value at the latest x. Carries the host-formatted
    // cell so the label reads in the metric's own format.
    const refLine = useMemo(() => {
        if (!ready || !refLineField || !xField) return null;
        let best = null;
        const distinct = new Set();
        rows.forEach((r) => {
            const value = asNumber(getRaw(r, refLineField));
            if (value === null) return;
            distinct.add(value);
            const x = getRaw(r, xField);
            if (!best || String(x ?? '') > String(best.x ?? '')) best = { x, value, formatted: getFormatted(r, refLineField) };
        });
        if (!best) return null;
        return { value: best.value, formatted: best.formatted, label: metricName(refLineSlot, refLineField), constant: distinct.size === 1 };
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [ready, rows, xField, refLineField, vizData, refLineSlot, options[`${refLineSlot}Name`]]);

    const model = useMemo(() => {
        if (!ready || !xField || metricFields.length === 0 || rows.length === 0) return null;

        // Names come from the host's field labels unless the author named
        // the metric slot.
        const labelOf = (id) => getFieldLabel(vizData, id);
        const metricInfo = metricFields.map((m) => ({ ...m, label: metricName(m.slot, m.id) }));

        // Host-style number format per metric, sampled from one host cell
        // (nonzero raw preferred), for values that have no host cell of their own.
        const valueFormats = {};
        if (lightdashLabels) {
            metricInfo.forEach((m) => {
                let sample = null;
                for (const r of rows) {
                    const n = asNumber(getRaw(r, m.id));
                    if (n === null || getFormatted(r, m.id) === '') continue;
                    if (!sample) sample = r;
                    if (n !== 0) {
                        sample = r;
                        break;
                    }
                }
                const f = sample ? deriveValueFormatter(getRaw(sample, m.id), getFormatted(sample, m.id)) : null;
                if (f) valueFormats[m.slot] = f;
            });
        }
        const computedLabel = (slot, v) =>
            valueFormats[slot] ? valueFormats[slot](v) : v.toLocaleString(undefined, { maximumFractionDigits: 2 });

        // X-axis kind
        const xSamples = rows.map((r) => getRaw(r, xField));
        let xKind = xAxisType;
        if (xKind === 'auto') {
            if (xSamples.every((v) => asNumber(v) !== null)) xKind = 'value';
            else if (xSamples.every((v) => (v instanceof Date || ISO_DATE.test(String(v))) && asDate(v) !== null)) xKind = 'time';
            else xKind = 'category';
        }
        const xValueOf = (raw) =>
            xKind === 'time' ? asDate(raw)?.getTime() ?? null : xKind === 'value' || xKind === 'log' ? asNumber(raw) : String(raw);

        // Ordered unique x keys with labels.
        const xOrder = [];
        const xSeen = new Map();
        rows.forEach((r) => {
            const raw = getRaw(r, xField);
            const key = String(raw);
            if (!xSeen.has(key)) {
                xSeen.set(key, { key, raw, label: getFormatted(r, xField), val: xValueOf(raw) });
                xOrder.push(xSeen.get(key));
            }
        });
        const catAxis = xKind === 'category';
        if (!catAxis) xOrder.sort((a, b) => (a.val ?? 0) - (b.val ?? 0));
        const timeBucket = xKind === 'time' ? detectTimeBucket(xOrder, vizData.fields?.[xField]?.format?.timeInterval) : null;
        // Manual category order (fiscal months etc.): listed values first, in
        // the given order; anything unlisted keeps its row order after them.
        if (catAxis && xCustomOrder.trim()) {
            const norm = (v) => String(v).trim().toLowerCase();
            const wanted = xCustomOrder.split(',').map(norm).filter(Boolean);
            const rank = new Map(wanted.map((w, i) => [w, i]));
            const rankOf = (x) => rank.get(norm(x.label)) ?? rank.get(norm(x.key)) ?? wanted.length;
            xOrder.sort((a, b) => rankOf(a) - rankOf(b));
        }

        // Small multiples: one series per panel. Panels come from the split
        // values (one metric), the metrics (no split), or both — a metric-row
        // × split-column grid. Stacking/dual-axis are combined-layout concerns.
        const panelsMode = layout === 'panels' && (splitField || metricInfo.length > 1);
        if (panelsMode) {
            const mkPoints = (metricId, rowOf) =>
                xOrder.map((x) => {
                    const r = rowOf(x);
                    const v = r ? asNumber(getRaw(r, metricId)) : null;
                    return { x, value: v, valueLabel: r ? getFormatted(r, metricId) : '', sourceRow: r ?? null };
                });
            let facetSeries;
            let facet;
            // 1D facets honor the arrangement; the 2D metric×split grid has
            // only one sensible shape and ignores it.
            const panelCols = (count) =>
                panelArrangement === 'rows'
                    ? 1
                    : panelArrangement === 'columns'
                      ? count
                      : panelColumns === 'auto'
                        ? Math.ceil(Math.sqrt(count))
                        : Math.max(1, Number(panelColumns) || 1);
            if (splitField) {
                const groups = new Map();
                rows.forEach((r) => {
                    const gk = String(getRaw(r, splitField));
                    if (!groups.has(gk)) groups.set(gk, { key: gk, raw: getRaw(r, splitField), label: getFormatted(r, splitField), byX: new Map() });
                    const g = groups.get(gk);
                    const xk = String(getRaw(r, xField));
                    if (!g.byX.has(xk)) g.byX.set(xk, r);
                });
                const all = [...groups.values()];
                if (metricInfo.length > 1) {
                    // 2D grid: metric rows × split columns.
                    const colCount = Math.max(1, Math.min(all.length, Math.floor(maxPanels / metricInfo.length) || 1));
                    const kept = all.slice(0, colCount);
                    facetSeries = metricInfo.flatMap((metric, ri) =>
                        kept.map((g, ci) => ({
                            key: `${metric.slot}:${g.key}`,
                            label: metric.label,
                            metricSlot: metric.slot,
                            metricLabel: metric.label,
                            color: resolveCatColor(vizData, metric.id, metric.slot, ri, palette),
                            panel: ri * kept.length + ci,
                            row: ri,
                            col: ci,
                            panelTitle: ri === 0 ? g.label : '',
                            points: mkPoints(metric.id, (x) => g.byX.get(x.key)),
                        })),
                    );
                    facet = { rows: metricInfo.length, cols: kept.length, dropped: all.length - kept.length, total: all.length, rowLabels: metricInfo.map((m) => m.label), arrangement: 'grid' };
                } else {
                    const kept = all.slice(0, maxPanels);
                    const metric = metricInfo[0];
                    const cols = panelCols(kept.length);
                    facetSeries = kept.map((g, i) => ({
                        key: g.key,
                        label: g.label,
                        metricSlot: metric.slot,
                        metricLabel: metric.label,
                        color: resolveCatColor(vizData, splitField, g.raw, i, palette),
                        panel: i,
                        row: Math.floor(i / cols),
                        col: i % cols,
                        panelTitle: g.label,
                        points: mkPoints(metric.id, (x) => g.byX.get(x.key)),
                    }));
                    facet = { rows: Math.ceil(kept.length / cols), cols, dropped: all.length - kept.length, total: all.length, rowLabels: null, arrangement: panelArrangement };
                }
            } else {
                const byX = new Map();
                rows.forEach((r) => {
                    const xk = String(getRaw(r, xField));
                    if (!byX.has(xk)) byX.set(xk, r);
                });
                const cols = panelCols(metricInfo.length);
                facetSeries = metricInfo.map((metric, i) => ({
                    key: metric.slot,
                    label: metric.label,
                    metricSlot: metric.slot,
                    metricLabel: metric.label,
                    color: metricColor(metric.slot) ?? resolveCatColor(vizData, metric.id, metric.slot, i, palette),
                    panel: i,
                    row: Math.floor(i / cols),
                    col: i % cols,
                    panelTitle: metric.label,
                    points: mkPoints(metric.id, (x) => byX.get(x.key)),
                }));
                facet = { rows: Math.ceil(metricInfo.length / cols), cols, dropped: 0, total: metricInfo.length, rowLabels: null, arrangement: panelArrangement };
            }
            return { xKind, catAxis, timeBucket, xOrder, series: facetSeries, metricInfo, valueFormats, xLabel: labelOf(xField), percentExtrasHidden: false, facet };
        }

        let series = [];
        let percentExtrasHidden = false;
        let splitGroupLegend = null;
        if (splitField) {
            // Metric 1 fanned into a series per split value; these are the
            // stackable series in split mode.
            const metric = metricInfo[0];
            const groups = new Map();
            rows.forEach((r) => {
                const gk = String(getRaw(r, splitField));
                if (!groups.has(gk)) groups.set(gk, { key: gk, raw: getRaw(r, splitField), label: getFormatted(r, splitField), byX: new Map() });
                const g = groups.get(gk);
                const xk = String(getRaw(r, xField));
                if (!g.byX.has(xk)) g.byX.set(xk, { value: Number(getRaw(r, metric.id) ?? 0), valueLabel: getFormatted(r, metric.id), sourceRow: r });
            });
            series = [...groups.values()].map((g, gi) => ({
                key: g.key,
                label: g.label,
                metricSlot: metric.slot,
                metricLabel: metric.label,
                color: resolveCatColor(vizData, splitField, g.raw, gi, palette),
                right: false,
                inStack: true,
                points: xOrder.map((x) => {
                    const cell = g.byX.get(x.key);
                    return { x, value: cell ? cell.value : null, valueLabel: cell ? cell.valueLabel : '', sourceRow: cell ? cell.sourceRow : null };
                }),
            }));
            const totalOfSeries = new Map(series.map((sr) => [sr, sr.points.reduce((acc, p) => acc + (p.value ?? 0), 0)]));
            const colorGroups = parseColorGroups(splitColorGroupsText);
            const shadeKeywords = parseShadeRank(splitShadeRankText);
            if (colorGroups.length > 0) {
                // Each series joins the first group whose prefix its value
                // starts with; the rest share one grey group, kept last.
                const unmatched = colorGroups.length;
                const members = new Map();
                series.forEach((sr) => {
                    const at = colorGroupOf(colorGroups, groups.get(sr.key).raw, sr.label);
                    const gi = at === -1 ? unmatched : at;
                    if (!members.has(gi)) members.set(gi, []);
                    members.get(gi).push(sr);
                });
                const groupTotal = (gi) => members.get(gi).reduce((acc, sr) => acc + totalOfSeries.get(sr), 0);
                const groupOrder = [...members.keys()].sort((x, y) => {
                    if ((x === unmatched) !== (y === unmatched)) return x === unmatched ? 1 : -1;
                    return groupTotal(y) - groupTotal(x);
                });
                const recolored = new Map();
                const grouped = [];
                groupOrder.forEach((gi) => {
                    const base = gi === unmatched ? UNMATCHED_GROUP_COLOR : colorGroups[gi].color;
                    // Shades run from the group's largest series to its smallest,
                    // or by the shade-rank keywords when a list is set.
                    shadePlan(
                        members.get(gi).map((sr) => ({ sr, names: [groups.get(sr.key).raw, sr.label], size: totalOfSeries.get(sr) })),
                        shadeKeywords(gi),
                        splitShadeUnrankedMiddle,
                    ).forEach(({ sr, tint: amount, ranked }) => {
                        const shaded = { ...sr, color: ranked ? rankedShade(base, amount) : tint(base, amount) };
                        totalOfSeries.set(shaded, totalOfSeries.get(sr));
                        recolored.set(sr, shaded);
                        grouped.push(shaded);
                    });
                });
                // Sorted: one contiguous band per group, largest group first.
                // Unsorted: arrival order, with the group shades.
                series = splitSort === 'total' ? grouped : series.map((sr) => recolored.get(sr));
            } else if (splitSort === 'total') {
                // Palette colors follow the sorted order too: the largest
                // group takes the palette's first color, the next its second.
                // The host's per-value colors are deliberately not used here:
                // the host sends one for every value, in arrival order, so
                // honouring them would leave the colors unsorted.
                series = [...series]
                    .sort((x, y) => totalOfSeries.get(y) - totalOfSeries.get(x))
                    .map((sr, si) => ({ ...sr, color: palette[si % palette.length] }));
            }
            // Top-N bucketing (#13561): keep the biggest split groups, fold
            // the tail into one summed "Other" series. Combined layout only —
            // panels mode has its own max-panels guard. Aggregated points
            // span several rows, so no underlying-data/drill menu for Other.
            if (splitTopN > 0 && series.length > splitTopN) {
                const totalOf = (s) => s.points.reduce((a, p) => a + (p.value ?? 0), 0);
                const keep = new Set([...series].sort((a, b) => totalOf(b) - totalOf(a)).slice(0, splitTopN));
                const rest = series.filter((s) => !keep.has(s));
                series = series.filter((s) => keep.has(s));
                series.push({
                    key: '__split_other__',
                    label: 'Other',
                    metricSlot: metric.slot,
                    metricLabel: metric.label,
                    color: resolveCatColor(vizData, splitField, 'Other', splitTopN, palette),
                    right: false,
                    inStack: true,
                    points: xOrder.map((x, di) => {
                        let sum = 0;
                        let any = false;
                        rest.forEach((s) => {
                            const v = s.points[di].value;
                            if (v !== null) {
                                sum += v;
                                any = true;
                            }
                        });
                        return { x, value: any ? sum : null, valueLabel: any ? computedLabel(metric.slot, sum) : '', sourceRow: null };
                    }),
                });
            }
            // Metrics 2–4 render as whole (unsplit) series alongside the split
            // ones — e.g. a stacked bar per dimension plus one total line.
            // Rows arrive at (x × split) grain, so each metric is aggregated
            // per x. Aggregated points span several rows; no sourceRow means
            // no underlying-data/drill menu for them.
            const rowsByX = new Map();
            rows.forEach((r) => {
                const xk = String(getRaw(r, xField));
                if (!rowsByX.has(xk)) rowsByX.set(xk, []);
                rowsByX.get(xk).push(r);
            });
            const aggregate = (vals) => {
                if (splitOtherAgg === 'avg') return vals.reduce((a, b) => a + b, 0) / vals.length;
                if (splitOtherAgg === 'min') return Math.min(...vals);
                if (splitOtherAgg === 'max') return Math.max(...vals);
                return vals.reduce((a, b) => a + b, 0);
            };
            const splitCount = groups.size;
            const extras = metricInfo.slice(1).map((extra, mi) => ({
                key: extra.slot,
                label: extra.label,
                metricSlot: extra.slot,
                metricLabel: extra.label,
                color: resolveCatColor(vizData, extra.id, extra.slot, splitCount + mi, palette),
                right: dualAxis && rightFlags[extra.slot],
                inStack: false,
                points: xOrder.map((x) => {
                    const xRows = rowsByX.get(x.key) ?? [];
                    if (splitOtherAgg === 'first') {
                        const r = xRows[0];
                        const v = r ? Number(getRaw(r, extra.id) ?? null) : null;
                        return { x, value: Number.isFinite(v) ? v : null, valueLabel: r ? getFormatted(r, extra.id) : '', sourceRow: null };
                    }
                    const vals = xRows.map((r) => asNumber(getRaw(r, extra.id))).filter((v) => v !== null);
                    if (!vals.length) return { x, value: null, valueLabel: '', sourceRow: null };
                    const v = aggregate(vals);
                    return { x, value: v, valueLabel: computedLabel(extra.slot, v), sourceRow: null };
                }),
            }));
            // On a 100% axis an unstacked absolute series is meaningless —
            // keep extras only when they have their own right axis.
            const keptExtras = stack === 'percent' ? extras.filter((s) => s.right) : extras;
            percentExtrasHidden = keptExtras.length < extras.length;
            if (legendMode === 'groups' && colorGroups.length > 0) {
                // One legend entry per color group that is drawn, in the order
                // the groups appear in the stack. Series matching no group, and
                // the top-N "Other" series, share one grey "Other" entry.
                // Metrics drawn beside the split keep their own entries.
                const entries = new Map();
                series.forEach((sr) => {
                    const at = sr.key === '__split_other__' ? -1 : colorGroupOf(colorGroups, groups.get(sr.key).raw, sr.label);
                    if (at === -1) entries.set('__other__', { label: 'Other', color: UNMATCHED_GROUP_COLOR });
                    else if (!entries.has(at)) entries.set(at, { label: colorGroups[at].label, color: colorGroups[at].color });
                });
                const other = entries.get('__other__');
                entries.delete('__other__');
                splitGroupLegend = [
                    ...entries.values(),
                    ...(other ? [other] : []),
                    ...keptExtras.map((extra) => ({ label: extra.label, color: extra.color })),
                ];
            }
            series = [...series, ...keptExtras];
        } else {
            // Each mapped metric is a series.
            const byX = new Map();
            rows.forEach((r) => {
                const xk = String(getRaw(r, xField));
                if (!byX.has(xk)) byX.set(xk, r);
            });
            series = metricInfo.map((metric, mi) => ({
                key: metric.slot,
                label: metric.label,
                metricSlot: metric.slot,
                metricLabel: metric.label,
                color: metricColor(metric.slot) ?? resolveCatColor(vizData, metric.id, metric.slot, mi, palette),
                right: metric.slot !== 'm1' && dualAxis && rightFlags[metric.slot],
                inStack: true,
                points: xOrder.map((x) => {
                    const r = byX.get(x.key);
                    const v = r ? Number(getRaw(r, metric.id) ?? null) : null;
                    return { x, value: Number.isFinite(v) ? v : null, valueLabel: r ? getFormatted(r, metric.id) : '', sourceRow: r ?? null };
                }),
            }));
        }

        // Color groups without a split: one metric on a category axis gets
        // each bar colored by the group its category belongs to. The largest
        // bar of a group takes the base color, the next ones lighter tints.
        // Bars keep the order they arrived in.
        let groupLegend = null;
        const barColorGroups = splitField ? [] : parseColorGroups(splitColorGroupsText);
        if (barColorGroups.length > 0 && catAxis && series.length === 1) {
            const only = series[0];
            const unmatched = barColorGroups.length;
            const members = new Map();
            xOrder.forEach((x, di) => {
                const at = colorGroupOf(barColorGroups, x.key, x.label);
                const gi = at === -1 ? unmatched : at;
                if (!members.has(gi)) members.set(gi, []);
                members.get(gi).push(di);
            });
            const pointColors = [];
            members.forEach((indexes, gi) => {
                const base = gi === unmatched ? UNMATCHED_GROUP_COLOR : barColorGroups[gi].color;
                shadePlan(
                    indexes.map((di) => ({ di, names: [xOrder[di].key, xOrder[di].label], size: only.points[di].value ?? -Infinity })),
                    parseShadeRank(splitShadeRankText)(gi),
                    splitShadeUnrankedMiddle,
                ).forEach(({ di, tint: amount, ranked }) => {
                    pointColors[di] = ranked ? rankedShade(base, amount) : tint(base, amount);
                });
            });
            series = [{ ...only, pointColors }];
            // The legend names the groups that are drawn, in rule order.
            groupLegend = [...members.keys()]
                .sort((x, y) => x - y)
                .map((gi) => (gi === unmatched
                    ? { label: 'Other', color: UNMATCHED_GROUP_COLOR }
                    : { label: barColorGroups[gi].label, color: barColorGroups[gi].color }));
        }

        return { xKind, catAxis, timeBucket, xOrder, series, metricInfo, valueFormats, xLabel: labelOf(xField), percentExtrasHidden, groupLegend: groupLegend ?? splitGroupLegend };
    }, [ready, rows, xField, splitField, xAxisType, dualAxis, options, vizData, palette, stack, splitOtherAgg, splitSort, splitColorGroupsText, splitShadeRankText, splitShadeUnrankedMiddle, legendMode]);

    useEffect(() => {
        actionableRef.current = actionable;
    }, [actionable]);

    useEffect(() => {
        pointMenuRef.current = pointMenu;
    }, [pointMenu]);

    // Init echarts in a callback ref (NOT a mount effect): the chart div is
    // absent while !ready, so a run-once effect would find no node and never
    // init. The ref fires whenever the node actually mounts/unmounts.
    const rootRef = useCallback((el) => {
        if (roRef.current) {
            roRef.current.disconnect();
            roRef.current = null;
        }
        wheelOffRef.current?.();
        wheelOffRef.current = null;
        if (chartRef.current) {
            chartRef.current.dispose();
            chartRef.current = null;
            setChartInst(null);
        }
        if (el) {
            const chart = echarts.init(el, null, { renderer: 'svg' });
            chartRef.current = chart;
            // State, not just the ref: the option effect must re-run when a
            // fresh instance mounts after the effect already fired.
            setChartInst(chart);
            const ro = new ResizeObserver(() => {
                chart.resize();
                const d = layoutDecisionRef.current;
                if (d && d.decide() !== d.key) setLayoutTick((t) => t + 1);
            });
            ro.observe(el);
            roRef.current = ro;
            // The wheel belongs to the page unless a zoom modifier is held
            // (GLITCH-910). ECharts' inside-zoom controller preventDefaults
            // every wheel over the plot — even ones its own modifier setting
            // then ignores, and even the wheel-less drag-zoom mode — so wheels
            // it must not see stop here, in the capture phase, before they
            // reach its canvas. Never preventDefault them: the page scrolls.
            const onWheel = (event) => {
                if (wheelZoomRef.current && event.ctrlKey) return; // ECharts zooms natively
                event.stopPropagation();
                if (!wheelZoomRef.current) return;
                if (event.metaKey) {
                    event.preventDefault();
                    zoomOnMetaWheel(chart, event, el);
                    return;
                }
                setWheelHint(true);
                clearTimeout(wheelHintTimer.current);
                wheelHintTimer.current = setTimeout(() => setWheelHint(false), WHEEL_HINT_MS);
            };
            el.addEventListener('wheel', onWheel, { capture: true, passive: false });
            wheelOffRef.current = () => el.removeEventListener('wheel', onWheel, { capture: true });
            chart.on('click', (params) => {
                if (!actionableRef.current) return;
                const m = metaRef.current?.[params.seriesIndex]?.[params.dataIndex];
                if (!m || !m.sourceRow) return;
                if (pointMenuRef.current?.enabled) {
                    // Host renders its own native menu over the iframe; this
                    // chart renders nothing extra on either outcome.
                    pointMenuRef.current
                        .open({ x: params.event.event.clientX, y: params.event.event.clientY, row: m.sourceRow, metric: m.metricSlot || 'm1' })
                        .catch(() => {});
                    return;
                }
                setMenu({ x: params.event.event.clientX, y: params.event.event.clientY, datum: m });
            });
        }
    }, []);

    // Build + set option on every relevant change.
    useEffect(() => {
        const chart = chartInst;
        if (!chart || !model) return;
        // Panels have no data zoom; the combined layout re-arms it below.
        wheelZoomRef.current = false;

        // Every rebuild is setOption(notMerge), which resets the legend: a
        // host re-push (dashboard refresh, filter change) or a theme toggle
        // used to jump the scroll legend back to page 1 and re-show every
        // series the viewer had hidden (#10029). Carry both across, keyed by
        // legend item name so items that no longer exist simply drop out.
        const prevLegend = chart.getOption()?.legend?.[0];
        const carryLegend = (legend) => {
            if (!legend?.show || !prevLegend) return legend;
            const names = new Set((legend.data ?? []).map((d) => (typeof d === 'string' ? d : d.name)));
            const selected = Object.fromEntries(Object.entries(prevLegend.selected ?? {}).filter(([name]) => names.has(name)));
            const page = Math.min(Number(prevLegend.scrollDataIndex) || 0, Math.max(0, names.size - 1));
            return { ...legend, selected, scrollDataIndex: page };
        };

        // Lightdash Library chrome tokens, resolved per render — the effect
        // re-runs on useColorScheme() changes, so dark toggles re-read them.
        const ll = {
            font: cssToken('--ll-font', "'Inter', sans-serif"),
            ink: cssToken('--ll-ink', '#18181b'),
            text: cssToken('--ll-text', '#52525b'),
            muted: cssToken('--ll-text-muted', '#71717a'),
            axisLine: cssToken('--ll-axis-line', '#a1a1aa'),
            grid: cssToken('--ll-grid-line', '#f4f4f5'),
            gridBar: cssToken('--ll-grid-line-bar', '#ebebee'),
            tooltipBg: cssToken('--ll-tooltip-bg', '#ffffff'),
            tooltipBorder: cssToken('--ll-tooltip-border', '#dcdce0'),
            pointerLine: cssToken('--ll-pointer-line', '#8e8e97'),
            pointerLabelBg: cssToken('--ll-pointer-label-bg', '#52525b'),
            pointerLabelInk: cssToken('--ll-pointer-label-ink', '#ffffff'),
        };
        const axisLabelStyle = { color: ll.text, fontSize: axisLabelFontSize, fontWeight: '500' };
        const axisNameStyle = { color: ll.muted, fontSize: 12, fontWeight: '500' };
        const pointerLabelStyle = { fontSize: 11, fontWeight: '500', color: ll.pointerLabelInk, backgroundColor: ll.pointerLabelBg };
        const splitLineStyleFor = (anyBar) => (anyBar ? { color: ll.gridBar, type: [3, 3] } : { color: ll.grid, type: 'solid' });
        const tooltipChrome = {
            confine: true,
            backgroundColor: ll.tooltipBg,
            borderColor: ll.tooltipBorder,
            borderWidth: 1,
            borderRadius: 8,
            padding: 8,
            textStyle: { color: ll.text, fontSize: 12 },
            extraCssText: 'box-shadow: 0px 8px 8px 0px rgba(0,0,0,0.08), 0px 0px 1px 0px rgba(0,0,0,0.25); overflow-y: auto; max-height: 280px;',
        };
        // Legend chrome: line/area-only charts get the line-with-dot glyph,
        // anything else the rounded-rect swatch (matches native legends).
        const legendChromeFor = (allLineArea) => ({
            type: 'scroll',
            orient: 'horizontal',
            icon: allLineArea ? LINE_LEGEND_ICON : 'roundRect',
            itemWidth: allLineArea ? 18 : 12,
            itemHeight: 12,
            itemGap: 16,
            itemStyle: allLineArea ? undefined : { borderRadius: 3, borderWidth: 0 },
            textStyle: { color: ll.text, fontSize: 12, fontWeight: '500', padding: [0, 0, 0, 2] },
            pageIconColor: ll.text,
            pageIconInactiveColor: ll.tooltipBorder,
            pageIconSize: 12,
            pageTextStyle: { color: ll.muted, fontSize: 12 },
        });

        const resolveType = (slot) => {
            if (slot === 'm1') return seriesType;
            const o = typeOverride[slot];
            return o && o !== 'auto' ? o : seriesType;
        };
        const stackId = stack !== 'none' ? 'total' : undefined;
        const percentStack = stack === 'percent';
        const stackable = (s) => s.inStack && resolveType(s.metricSlot) !== 'scatter';
        // Second right-hand axis (#25203): one metric moves to an offset far-
        // right axis so three different value ranges each stay legible.
        const farRightActive = farRightAxisMetric !== 'none' && !model.facet && model.series.some((s) => s.metricSlot === farRightAxisMetric);
        const refLineOpts = { from: markLineFrom, to: markLineTo, label: markLineLabel, opacity: markLineOpacity, behind: markLineBehind, metric: refLine };
        // A reference line takes its series' color, which on bars is the bar
        // fill itself: the line and its label vanish wherever they cross a
        // bar. Bars get the neutral ink instead; lines and areas keep theirs.
        const refLineStyleFor = (onBar) => ({ type: markLineStyle, width: markLineWidth, ...(onBar ? { color: ll.ink } : {}) });

        // Auto-tilt crowded category labels (#13595): when the flat labels
        // would collide, rotate to 45° instead of letting ECharts drop them.
        // A manual rotation always wins; 0 lets the layout decide (the same
        // rule as the boxplot's category axis). Rotated labels truncate in
        // the middle, not the end: categories that share a prefix ("Store
        // location 01…24", dated names) differ in their tail, and an end
        // ellipsis makes every label identical. The tooltip header keeps the
        // full category.
        const autoRotateOn = xLabelAutoRotate && xLabelRotate === 0 && model.catAxis;
        const xLabels = model.xOrder.map((x) => x.label);
        // Plot width left for the x axis; y tick labels and grid padding are
        // estimated, which is all the density helper needs.
        const plotWidthFor = (fraction, gutter) => chart.getWidth() * fraction - gutter;
        const wantsRotate = (axisLength) =>
            // Flat labels are never truncated, so the fit check measures them whole.
            autoRotateOn && categoryAxisLayout({ labels: xLabels, axisLength, fontSize: axisLabelFontSize, maxChars: Infinity }).rotate;
        const ROTATED_MAX_CHARS = 22;
        const middleTruncate = (text) => {
            const t = String(text ?? '');
            if (t.length <= ROTATED_MAX_CHARS) return t;
            const head = Math.ceil((ROTATED_MAX_CHARS - 1) / 2);
            const tail = ROTATED_MAX_CHARS - 1 - head;
            return `${t.slice(0, head)}…${t.slice(t.length - tail)}`;
        };
        const rotatedLabel = (rotated) => (rotated ? { rotate: 45, formatter: middleTruncate } : { rotate: xLabelRotate });
        const yIdxFor = (s) => (farRightActive && s.metricSlot === farRightAxisMetric ? 2 : dualAxis && s.right ? 1 : 0);
        // Per-metric host-style formatters (empty unless lightdashLabels).
        const fmtOf = model.valueFormats;
        // X tick labels. A date-bucketed time axis (GLITCH-911) labels bucket
        // starts only — ECharts' own ticks fall between buckets ("9, 11,
        // 13…") — thinned to what fits, and writes each the way the host
        // formats the bucket ("2026-09-14", "2026-09", "2026-Q3") unless a
        // date format is chosen. Other time axes keep ECharts' ticks.
        const timeTemplate = xTimeFormatCustom.trim() || (xTimeFormat !== 'auto' ? xTimeFormat : undefined);
        const bucket = model.timeBucket;
        // Bucket starts at UTC midnight lay out in UTC, so each bucket keeps
        // its own date whatever the viewer's zone (a Sep 1 month stays Sep).
        const useUTC = Boolean(bucket?.utc);
        const labelByVal = new Map(model.xOrder.map((x) => [x.val, x.label]));
        const bucketLabel = (v) => (timeTemplate ? echarts.time.format(v, timeTemplate, useUTC) : labelByVal.get(v) ?? '');
        // Greedy over time, so a gap in the data leaves room for a label.
        const bucketTicks = (axisLength) => {
            if (!bucket) return null;
            const vals = model.xOrder.map((x) => x.val);
            const span = vals[vals.length - 1] - vals[0];
            if (!(span > 0) || !(axisLength > 0)) return vals;
            const widest = Math.max(...vals.map((v) => String(bucketLabel(v)).length)) * axisLabelFontSize * 0.62 + 16;
            const ticks = [];
            vals.forEach((v) => {
                if (!ticks.length || ((v - ticks[ticks.length - 1]) / span) * axisLength >= widest) ticks.push(v);
            });
            return ticks;
        };
        const xTickLabelFor = (ticks) =>
            model.xKind === 'time'
                ? ticks
                    ? { formatter: bucketLabel, customValues: ticks, hideOverlap: false, showMinLabel: true, showMaxLabel: true }
                    : { formatter: timeTemplate }
                : { formatter: model.catAxis ? undefined : (v) => compact(v) };
        // What the x layout depends on that a resize can change: the tilt of
        // crowded categories and which bucket starts get a label.
        const layoutKey = (axisLength) => `${wantsRotate(axisLength)}|${bucketTicks(axisLength)?.join(',') ?? ''}`;
        // A shadow pointer is one category wide; on a time or value axis its
        // width is ECharts' guess, so those get the line pointer.
        const pointerFor = (anyBar) =>
            anyBar && model.catAxis
                ? { type: 'shadow', label: pointerLabelStyle }
                : { type: 'line', lineStyle: { color: ll.pointerLine, type: [4, 2], width: 1 }, label: pointerLabelStyle };
        // Future-region shading (#20807): a silent x-band from now to the end
        // of a time axis, so past vs future reads at a glance.
        const lastXVal = model.xOrder[model.xOrder.length - 1]?.val;
        const futureBand =
            shadeFuture && model.xKind === 'time' && typeof lastXVal === 'number' && Date.now() < lastXVal
                ? [[{ xAxis: Date.now(), itemStyle: { color: 'rgba(128,128,128,0.08)' } }, { xAxis: lastXVal }]]
                : [];

        // ── Small-multiples layout ─────────────────────────────────────────
        // One grid + axis pair per panel; the panel's single series carries
        // the full option surface (types, dash, labels, trend, marklines).
        if (model.facet) {
            const { rows: fRows, cols: fCols, rowLabels } = model.facet;
            const panelCount = model.series.length ? Math.max(...model.series.map((s) => s.panel)) + 1 : 0;
            const facetTight = yRange === 'tight' && yAxisType === 'value';

            const stacked = model.facet.arrangement === 'rows';
            const legendOn = showLegend && Boolean(rowLabels) && rowLabels.length > 1;
            const top0 = (title ? 7 : 2) + (legendOn ? 6 : 0);
            const panelFraction = (100 - 2 - 2 - 3 * (fCols - 1)) / fCols / 100;
            const panelGutter = stacked ? 90 : 50;
            const panelAxisLength = plotWidthFor(panelFraction, panelGutter);
            const facetRotated = wantsRotate(panelAxisLength);
            const facetTicks = bucketTicks(panelAxisLength);
            layoutDecisionRef.current = { decide: () => layoutKey(plotWidthFor(panelFraction, panelGutter)), key: layoutKey(panelAxisLength) };
            const bottom0 = 6 + (xLabelRotate || facetRotated ? 3 : 0);
            // A 45° first label's down-left overhang is inside each panel's
            // outer bounds, so the left margin needs no allowance for it.
            const left0 = 2;
            const right0 = 2;
            const gapX = 3;
            // Stacked panels drop the title band (labels render inside the
            // plot) and sit close together so they read as one chart.
            // The 12px title needs a px-derived band: a flat 4% collides
            // with the top tick label in short dashboard tiles.
            const titleBand = stacked
                ? 0
                : Math.max(4, (20 / Math.max(chart.getHeight(), 120)) * 100);
            const gapY = stacked ? 2.5 : 3 + titleBand;
            const cellW = (100 - left0 - right0 - gapX * (fCols - 1)) / fCols;
            const cellH = (100 - top0 - bottom0 - gapY * (fRows - 1)) / fRows;
            const cellPos = (r, c) => ({
                left: left0 + c * (cellW + gapX),
                top: top0 + r * (cellH + gapY) + titleBand,
                width: cellW,
                height: cellH - titleBand,
            });

            // Shared Y: per metric row in the 2D grid (KPIs keep their own
            // scale), global otherwise. Manual yMin/yMax always win.
            const boundsFor = (list) => {
                let lo = Infinity;
                let hi = -Infinity;
                list.forEach((s) => s.points.forEach((pt) => {
                    if (pt.value != null) {
                        lo = Math.min(lo, pt.value);
                        hi = Math.max(hi, pt.value);
                    }
                }));
                if (!(lo <= hi)) return null;
                const pad = (hi - lo) * 0.05 || Math.abs(hi) * 0.05 || 1;
                const min = yAxisType === 'log' ? lo : facetTight ? lo - pad : Math.min(0, lo);
                return { min: yMin !== undefined ? yMin : min, max: yMax !== undefined ? yMax : hi + pad };
            };
            const rowBounds = sharedY
                ? rowLabels
                    ? rowLabels.map((_, ri) => boundsFor(model.series.filter((s) => s.row === ri)))
                    : [boundsFor(model.series)]
                : null;

            // Stacked panels swap containLabel for one shared px gutter, so
            // every plot rect starts at the same x even when panels format
            // different magnitudes (containLabel would give each its own).
            let stackGutter = 0;
            if (stacked) {
                let longest = 2;
                model.series.forEach((s) => {
                    const b = boundsFor([s]);
                    const f = fmtOf[s.metricSlot];
                    [b?.min, b?.max, 0].forEach((v) => {
                        if (v != null && Number.isFinite(v)) longest = Math.max(longest, String(f ? f(v) : compact(v)).length);
                    });
                });
                stackGutter = Math.min(120, Math.max(36, 14 + longest * 7.5));
            }

            const grids = [];
            const xAxes = [];
            const yAxes = [];
            const titles = title ? [{ text: title, left: 'center', top: 4, textStyle: { color: ll.ink, fontSize: 15 } }] : [];
            model.series.forEach((s) => {
                const sBar = resolveType(s.metricSlot) === 'bar';
                const pos = cellPos(s.row, s.col);
                grids[s.panel] = stacked
                    ? { left: stackGutter, top: `${pos.top}%`, right: '2.5%', height: `${pos.height}%` }
                    : { left: `${pos.left}%`, top: `${pos.top}%`, width: `${pos.width}%`, height: `${pos.height}%`, ...CONTAIN_LABELS_AND_TITLES };
                if (s.panelTitle) {
                    titles.push(
                        stacked
                            ? { text: s.panelTitle, left: stackGutter + 6, top: `${pos.top + 0.4}%`, textStyle: { color: ll.ink, fontSize: 11, fontWeight: 600 } }
                            : { text: s.panelTitle, left: `${pos.left}%`, top: `${pos.top - titleBand}%`, textStyle: { color: ll.ink, fontSize: 12, fontWeight: 600 } },
                    );
                }
                const isBottom = s.panel + fCols >= panelCount;
                xAxes[s.panel] = {
                    gridIndex: s.panel,
                    type: model.xKind === 'category' ? 'category' : model.xKind,
                    boundaryGap: model.catAxis ? sBar || boundaryGap : false,
                    data: model.catAxis ? model.xOrder.map((x) => x.label) : undefined,
                    // Pin every panel to the shared x domain: a panel with
                    // missing points would otherwise derive its own extent,
                    // putting the linked crosshair at a different pixel (or
                    // outside the panel entirely).
                    min: model.catAxis ? undefined : model.xOrder[0]?.val,
                    max: model.catAxis ? undefined : model.xOrder[model.xOrder.length - 1]?.val,
                    axisLabel: {
                        show: isBottom,
                        ...axisLabelStyle,
                        hideOverlap: true,
                        ...xTickLabelFor(facetTicks),
                        ...rotatedLabel(facetRotated),
                    },
                    axisLine: { show: true, lineStyle: { color: ll.axisLine } },
                    axisTick: { show: false },
                    splitLine: { show: false },
                };
                const bounds = rowBounds ? rowBounds[rowLabels ? s.row : 0] : null;
                yAxes[s.panel] = {
                    gridIndex: s.panel,
                    type: yAxisType,
                    scale: (!sharedY && facetTight) || undefined,
                    min: bounds?.min,
                    max: bounds?.max,
                    inverse: yInverse,
                    minInterval: yIntegerTicks ? 1 : undefined,
                    name: rowLabels && s.col === 0 ? rowLabels[s.row] : undefined,
                    ...AXIS_TITLE_LAYOUT,
                    nameTextStyle: { ...axisNameStyle },
                    axisLabel: { show: !(sharedY && s.col > 0), ...axisLabelStyle, formatter: (v) => (fmtOf[s.metricSlot] ? fmtOf[s.metricSlot](v) : compact(v)) },
                    axisLine: { show: false },
                    axisTick: { show: false },
                    splitLine: { show: showSplitLines, lineStyle: splitLineStyleFor(sBar) },
                };
            });

            const meta = [];
            const echSeries = model.series.map((s, si) => {
                const t = resolveType(s.metricSlot);
                const isArea = t === 'area';
                const isScatter = t === 'scatter';
                const isBar = t === 'bar';
                const isStep = t === 'step';
                const baseType = isArea || isStep ? 'line' : isScatter ? 'scatter' : t;
                meta[si] = s.points.map((p) => ({
                    sourceRow: p.sourceRow,
                    metricSlot: s.metricSlot,
                    metricLabel: s.metricLabel,
                    seriesLabel: rowLabels ? `${s.label} · ${s.panelTitle || ''}` : s.label,
                    valueLabel: p.valueLabel,
                    xLabel: p.x.label,
                }));
                const dataArr = s.points.map((p) => (p.value === null ? null : model.catAxis ? p.value : [p.x.val, p.value]));
                const labelDecimals = sharedDecimals(s.points.map((p) => p.value));

                let labelAllowed = null;
                if (showDataLabels && dataLabelPoints !== 'all') {
                    const finite = dataArr
                        .map((d, di) => ({ v: model.catAxis ? d : d?.[1], di }))
                        .filter((p) => p.v != null && Number.isFinite(p.v));
                    labelAllowed = new Set();
                    if (finite.length) {
                        if (dataLabelPoints === 'first' || dataLabelPoints === 'first-last') labelAllowed.add(finite[0].di);
                        if (dataLabelPoints === 'last' || dataLabelPoints === 'first-last') labelAllowed.add(finite[finite.length - 1].di);
                        if (dataLabelPoints === 'min-max') {
                            let lo = finite[0];
                            let hi = finite[0];
                            finite.forEach((p) => {
                                if (p.v < lo.v) lo = p;
                                if (p.v > hi.v) hi = p;
                            });
                            labelAllowed.add(lo.di).add(hi.di);
                        }
                    }
                }

                // Each panel holds one series, so per-panel reference lines
                // fall out of attaching to every series; median/formula pool
                // over just that panel's values.
                const markLine = buildMarkLine(markLineType, markLineValue, markLineFormula, { series: [s], xOrder: model.xOrder, catAxis: model.catAxis }, refLineStyleFor(isBar), fmtOf[s.metricSlot], refLineOpts);
                const markPoint = markMaxMin && !isBar ? { data: [{ type: 'max', name: 'max' }, { type: 'min', name: 'min' }], symbolSize: 44 } : undefined;
                const panelYBand = markAreaFrom !== undefined && markAreaTo !== undefined ? [[{ yAxis: markAreaFrom }, { yAxis: markAreaTo }]] : [];
                const markArea =
                    panelYBand.length || futureBand.length
                        ? { silent: true, itemStyle: { color: 'rgba(128,128,128,0.12)' }, data: [...panelYBand, ...futureBand] }
                        : undefined;

                return {
                    name: s.label,
                    type: baseType,
                    xAxisIndex: s.panel,
                    yAxisIndex: s.panel,
                    barCategoryGap: isBar ? '25%' : undefined,
                    smooth: baseType === 'line' ? smooth : undefined,
                    step: isStep ? 'middle' : undefined,
                    symbol: 'circle',
                    showSymbol: isScatter ? true : showSymbols || (showDataLabels && baseType === 'line'),
                    symbolSize: isScatter ? symbolSize + 2 : symbolSize,
                    lineStyle: baseType === 'line' ? { width: lineWidth, type: lineDash[s.metricSlot] || 'solid' } : undefined,
                    itemStyle: { color: s.color, borderRadius: isBar ? [barBorderRadius, barBorderRadius, 0, 0] : undefined },
                    areaStyle: isArea ? { opacity: areaOpacity } : undefined,
                    label: {
                        show: showDataLabels,
                        color: isBar ? ll.ink : s.color,
                        fontSize: 11,
                        fontWeight: '500',
                        formatter: (pp) => {
                            if (labelAllowed && !labelAllowed.has(pp.dataIndex)) return '';
                            const lbl = fmtOf[s.metricSlot] ? s.points[pp.dataIndex]?.valueLabel : '';
                            return lbl || compact(model.catAxis ? pp.value : pp.value?.[1], labelDecimals);
                        },
                    },
                    emphasis: { focus: 'none' },
                    markLine,
                    markPoint,
                    markArea,
                    data: dataArr,
                };
            });
            metaRef.current = meta;

            let trendSeries = [];
            if (trendLine === 'linear') {
                trendSeries = model.series.flatMap((s, si) => {
                    const pts = echSeries[si].data
                        .map((d, di) => ({ t: model.catAxis ? di : d?.[0], v: model.catAxis ? d : d?.[1] }))
                        .filter((p) => p.v != null && Number.isFinite(p.v) && p.t != null);
                    if (pts.length < 2) return [];
                    const n = pts.length;
                    const meanT = pts.reduce((a, p) => a + p.t, 0) / n;
                    const meanV = pts.reduce((a, p) => a + p.v, 0) / n;
                    const denom = pts.reduce((a, p) => a + (p.t - meanT) ** 2, 0);
                    if (denom === 0) return [];
                    const slope = pts.reduce((a, p) => a + (p.t - meanT) * (p.v - meanV), 0) / denom;
                    const fit = (t) => meanV + slope * (t - meanT);
                    return [
                        {
                            name: `${TREND_ID_PREFIX}${s.key}`,
                            type: 'line',
                            xAxisIndex: s.panel,
                            yAxisIndex: s.panel,
                            silent: true,
                            symbol: 'none',
                            showSymbol: false,
                            lineStyle: { width: Math.max(1, lineWidth - 1), type: 'dashed', color: s.color, opacity: 0.55 },
                            itemStyle: { color: s.color },
                            emphasis: { disabled: true },
                            data: model.xOrder.map((x, di) => (model.catAxis ? fit(di) : [x.val, fit(x.val)])),
                        },
                    ];
                });
            }

            // Combined tooltip: every panel's value at the hovered x. In the
            // 2D grid a panel reads "Metric · Split" (column titles only sit
            // on the first row, so look them up by column).
            const colTitles = [];
            model.series.forEach((s) => {
                if (s.row === 0 && s.panelTitle) colTitles[s.col] = s.panelTitle;
            });
            const panels = model.series.map((s) => ({
                color: s.color,
                label: rowLabels ? `${s.label} · ${colTitles[s.col] ?? ''}` : s.panelTitle || s.label,
            }));
            const tooltipCtx = { xOrder: model.xOrder, meta, panels };
            const facetHasBar = model.series.some((s) => resolveType(s.metricSlot) === 'bar');
            const facetAllLine = model.series.every((s) => isLineFamily(resolveType(s.metricSlot)));
            // Row-label legend entries carry the row's series color (custom
            // path:// icons don't inherit it).
            const rowColor = new Map();
            model.series.forEach((s) => {
                if (!rowColor.has(s.label)) rowColor.set(s.label, s.color);
            });
            chart.setOption(
                {
                    animation,
                    useUTC,
                    backgroundColor: 'transparent',
                    textStyle: { fontFamily: ll.font },
                    color: model.series.map((s) => s.color),
                    title: titles,
                    grid: grids,
                    legend: legendOn
                        ? carryLegend({
                              show: true,
                              data: [...new Set(rowLabels)].map((name) => ({ name, itemStyle: { color: rowColor.get(name), borderWidth: 0 } })),
                              ...legendChromeFor(facetAllLine),
                              top: title ? 24 : 0,
                          })
                        : { show: false },
                    // One hover moves the pointer in every panel — they all
                    // share the same x domain.
                    axisPointer: { link: [{ xAxisIndex: 'all' }] },
                    tooltip: showTooltip
                        ? {
                              trigger: tooltipTrigger,
                              className: 'trellis-tooltip',
                              ...tooltipChrome,
                              axisPointer: pointerFor(facetHasBar),
                              formatter: (params) => facetTooltipHtml(params, tooltipCtx),
                          }
                        : { show: false },
                    xAxis: xAxes,
                    yAxis: yAxes,
                    series: [...echSeries, ...trendSeries],
                },
                { notMerge: true },
            );
            return;
        }

        const hasBar = model.series.some((s) => resolveType(s.metricSlot) === 'bar');
        const allLineArea = model.series.every((s) => isLineFamily(resolveType(s.metricSlot)));

        // ECharts has no native 100%-stack: normalize each column to its total
        // across the stacked (non-scatter) series ourselves, and format Y as %.
        // Unsplit combo metrics (inStack false) stay absolute on their own axis.
        const columnTotals = percentStack
            ? model.xOrder.map((_, di) =>
                  model.series.reduce((sum, s) => {
                      const v = s.points[di]?.value;
                      return stackable(s) && v != null ? sum + v : sum;
                  }, 0),
              )
            : null;

        // Confidence intervals (± bandPercent, when not stacking): line/area
        // metrics get a filled band (two hidden stacked helper series drawn
        // beneath the line); bar metrics get error-bar whiskers (a `custom`
        // series drawn above the bars). Combined layout only.
        const bandP = bandPercent / 100;
        const bandSeries = [];
        const errSeries = [];
        const meta = [];
        // Value axis cap: unstacked bars on one linear value axis, no manual
        // maximum, nothing below zero. See outlierCap for the rule.
        const capEligible = capOutliers
            && model.catAxis
            && stack === 'none'
            && yAxisType === 'value'
            && yMax === undefined
            && !yInverse
            && !dualAxis
            && !farRightActive
            && model.series.every((s) => resolveType(s.metricSlot) === 'bar')
            && model.series.every((s) => s.points.every((p) => p.value === null || p.value >= 0));
        const axisCap = capEligible ? outlierCap(model.series.flatMap((s) => s.points.map((p) => p.value))) : null;
        const cutSeries = [];
        const echSeries = model.series.map((s, si) => {
            const t = resolveType(s.metricSlot);
            const isArea = t === 'area';
            const isScatter = t === 'scatter';
            const isBar = t === 'bar';
            const isStep = t === 'step';
            const baseType = isArea || isStep ? 'line' : isScatter ? 'scatter' : t; // area/step render as line
            meta[si] = s.points.map((p) => ({
                sourceRow: p.sourceRow,
                metricSlot: s.metricSlot,
                metricLabel: s.metricLabel,
                seriesLabel: s.label,
                valueLabel: p.valueLabel,
                xLabel: p.x.label,
            }));

            const dataArr = s.points.map((p, di) => {
                if (p.value === null) return null;
                let v = p.value;
                if (columnTotals && !isScatter && s.inStack) {
                    const tot = columnTotals[di];
                    v = tot ? (p.value / tot) * 100 : 0;
                }
                // A bar past the axis cap keeps its true value in the data, so
                // averages, intervals and the tooltip are unchanged: the axis
                // ends at the cap and the bar is clipped there. It is always
                // labelled, whatever the label options say: the true value is
                // what tells the reader the bar is cut.
                if (axisCap !== null && v > axisCap) return { value: v, label: { show: true } };
                return model.catAxis ? v : [p.x.val, v];
            });
            const cutAt = new Set(axisCap === null ? [] : s.points.flatMap((p, di) => (p.value !== null && p.value > axisCap ? [di] : [])));
            const labelDecimals = sharedDecimals(dataArr.map((d) => (model.catAxis ? (d && typeof d === 'object' ? d.value : d) : d?.[1])));
            if (cutAt.size > 0) {
                // The break mark: two slanted strokes across the end of each
                // cut bar, drawn over the bar where it meets the axis cap.
                cutSeries.push({
                    name: `${CUT_ID_PREFIX}${si}`,
                    type: 'custom',
                    z: 4,
                    silent: true,
                    tooltip: { show: false },
                    data: [...cutAt].map((di) => [di, axisCap]),
                    renderItem: (params, api) => {
                        const di = api.value(0);
                        let layout = null;
                        chart.getModel().eachSeries((sm) => {
                            if (sm.subType !== 'bar' || sm.name !== s.label) return;
                            // A zoom filters the bar's data, so its rows are
                            // found by their place in the unfiltered data
                            const at = sm.getData().indexOfRawIndex(di);
                            if (at >= 0) layout = sm.getData().getItemLayout(at);
                        });
                        if (!layout || !Number.isFinite(layout.x) || !Number.isFinite(layout.y)) return null;
                        const alongX = horizontal;
                        // The bar's own layout runs past the axis; the mark
                        // sits where the plot area cuts it
                        const area = params.coordSys;
                        if (alongX) layout = { ...layout, width: area.x + area.width - layout.x };
                        else layout = { ...layout, y: area.y, height: layout.y + layout.height - area.y };
                        const stroke = { stroke: ll.ink, lineWidth: 1.5, fill: null };
                        const over = 4;
                        const slant = 3;
                        const lines = [];
                        const slash = (offset, style) => {
                            if (alongX) {
                                const x = layout.x + layout.width - 9 + offset;
                                lines.push({ type: 'line', shape: { x1: x - slant, y1: layout.y + layout.height + over, x2: x + slant, y2: layout.y - over }, style });
                            } else {
                                const y = layout.y + layout.height + 9 - offset;
                                const left = Math.min(layout.x, layout.x + layout.width);
                                const right = Math.max(layout.x, layout.x + layout.width);
                                lines.push({ type: 'line', shape: { x1: left - over, y1: y + slant, x2: right + over, y2: y - slant }, style });
                            }
                        };
                        slash(0, stroke);
                        slash(5, stroke);
                        return { type: 'group', children: lines };
                    },
                });
            }

            // Restrict labels to first/last/min–max points: the formatter
            // returns '' for everything outside the allowed set.
            let labelAllowed = null;
            if (showDataLabels && dataLabelPoints !== 'all') {
                const finite = dataArr
                    .map((d, di) => ({ v: model.catAxis ? d : d?.[1], di }))
                    .filter((p) => p.v != null && Number.isFinite(p.v));
                labelAllowed = new Set();
                if (finite.length) {
                    if (dataLabelPoints === 'first' || dataLabelPoints === 'first-last') labelAllowed.add(finite[0].di);
                    if (dataLabelPoints === 'last' || dataLabelPoints === 'first-last') labelAllowed.add(finite[finite.length - 1].di);
                    if (dataLabelPoints === 'min-max') {
                        let lo = finite[0];
                        let hi = finite[0];
                        finite.forEach((p) => {
                            if (p.v < lo.v) lo = p;
                            if (p.v > hi.v) hi = p;
                        });
                        labelAllowed.add(lo.di).add(hi.di);
                    }
                }
            }

            const yIdx = yIdxFor(s);
            if (showBand && stack === 'none' && baseType === 'line' && bandP > 0) {
                const at = (pt, factor) => (pt.value == null ? null : model.catAxis ? pt.value * factor : [pt.x.val, pt.value * factor]);
                const common = {
                    stack: `__band_${si}`,
                    yAxisIndex: yIdx,
                    symbol: 'none',
                    showSymbol: false,
                    lineStyle: { opacity: 0 },
                    smooth: smooth,
                    step: isStep ? 'middle' : undefined,
                    silent: true,
                    tooltip: { show: false },
                    z: 1,
                };
                bandSeries.push({ ...common, name: `__band_base_${si}`, type: 'line', data: s.points.map((p) => at(p, 1 - bandP)) });
                bandSeries.push({ ...common, name: `__band_${si}`, type: 'line', areaStyle: { color: s.color, opacity: bandOpacity }, data: s.points.map((p) => at(p, 2 * bandP)) });
            }

            if (showBand && stack === 'none' && isBar && bandP > 0) {
                // Error-bar whiskers via a custom series: a vertical line lower→upper
                // with a cap at each end, centered on the category. (Single bar
                // series align exactly; grouped bars center on the category.)
                const ebColor = ll.ink;
                const ebData = s.points
                    .filter((p) => p.value != null)
                    .map((p) => [model.catAxis ? p.x.label : p.x.val, p.value * (1 - bandP), p.value * (1 + bandP)]);
                errSeries.push({
                    name: `__eb_${si}`,
                    type: 'custom',
                    yAxisIndex: yIdx,
                    z: 3,
                    silent: true,
                    tooltip: { show: false },
                    encode: { x: 0, y: [1, 2] },
                    renderItem: (params, api) => {
                        const xv = api.value(0);
                        const lowPt = api.coord([xv, api.value(1)]);
                        const highPt = api.coord([xv, api.value(2)]);
                        const x = highPt[0];
                        const cap = 4;
                        const style = { stroke: ebColor, lineWidth: 1.5, opacity: 0.75, fill: null };
                        return {
                            type: 'group',
                            children: [
                                { type: 'line', shape: { x1: x, y1: lowPt[1], x2: x, y2: highPt[1] }, style },
                                { type: 'line', shape: { x1: x - cap, y1: highPt[1], x2: x + cap, y2: highPt[1] }, style },
                                { type: 'line', shape: { x1: x - cap, y1: lowPt[1], x2: x + cap, y2: lowPt[1] }, style },
                            ],
                        };
                    },
                    data: ebData,
                });
            }

            const markLine = si === 0 ? buildMarkLine(markLineType, markLineValue, markLineFormula, model, refLineStyleFor(isBar), percentStack ? undefined : fmtOf.m1, refLineOpts) : undefined;
            const markPoint = markMaxMin && !isBar ? { data: [{ type: 'max', name: 'max' }, { type: 'min', name: 'min' }], symbolSize: 44 } : undefined;
            const yBand = markAreaFrom !== undefined && markAreaTo !== undefined ? [[{ yAxis: markAreaFrom }, { yAxis: markAreaTo }]] : [];
            const markArea =
                si === 0 && (yBand.length || futureBand.length)
                    ? { silent: true, itemStyle: { color: 'rgba(128,128,128,0.12)' }, data: [...yBand, ...futureBand] }
                    : undefined;

            return {
                name: s.label,
                type: baseType,
                yAxisIndex: yIdxFor(s),
                stack: !isScatter && s.inStack ? stackId : undefined,
                barCategoryGap: isBar ? '25%' : undefined,
                smooth: baseType === 'line' ? smooth : undefined,
                step: isStep ? 'middle' : undefined,
                symbol: 'circle', // filled dot in legend + on hover, matching native (echarts default is a hollow ring)
                // Line labels attach to symbol elements, so "show data labels"
                // must force symbols on or it silently renders nothing.
                showSymbol: isScatter ? true : showSymbols || (showDataLabels && baseType === 'line'),
                symbolSize: isScatter ? symbolSize + 2 : symbolSize,
                lineStyle: baseType === 'line' ? { width: lineWidth, type: lineDash[s.metricSlot] || 'solid' } : undefined,
                itemStyle: {
                    color: s.pointColors ? (pp) => s.pointColors[pp.dataIndex] ?? s.color : s.color,
                    borderRadius: isBar ? [barBorderRadius, barBorderRadius, 0, 0] : undefined,
                },
                areaStyle: isArea ? { opacity: areaOpacity } : undefined,
                label: {
                    show: showDataLabels,
                    color: isBar ? ll.ink : s.color,
                    fontSize: 11,
                    fontWeight: '500',
                    // Percent stacking plots normalized values, where the
                    // host's absolute string would mislabel the point.
                    formatter: (pp) => {
                        const cut = cutAt.has(pp.dataIndex);
                        if (!cut && !showDataLabels) return '';
                        if (!cut && labelAllowed && !labelAllowed.has(pp.dataIndex)) return '';
                        const lbl = !percentStack && fmtOf[s.metricSlot] ? s.points[pp.dataIndex]?.valueLabel : '';
                        return lbl || compact(model.catAxis ? pp.value : pp.value?.[1], labelDecimals);
                    },
                },
                emphasis: { focus: 'series' },
                markLine,
                markPoint,
                markArea,
                data: dataArr,
            };
        });
        metaRef.current = meta;

        // Which metric slots carry a band/error bar, so the tooltip can show the interval.
        const bandActive = showBand && stack === 'none' && bandP > 0;
        const band = {
            active: bandActive,
            percent: bandPercent,
            slots: bandActive
                ? new Set(model.series.filter((s) => resolveType(s.metricSlot) !== 'scatter').map((s) => s.metricSlot))
                : new Set(),
        };

        // Least-squares trend per series, as a dashed companion line in the
        // series' own color. Fit over the plotted values (post-normalization);
        // t is the category index or the numeric/time x value.
        let trendSeries = [];
        if (trendLine === 'linear') {
            trendSeries = model.series.flatMap((s, si) => {
                const pts = echSeries[si].data
                    .map((d, di) => ({ t: model.catAxis ? di : d?.[0], v: model.catAxis ? d : d?.[1] }))
                    .filter((p) => p.v != null && Number.isFinite(p.v) && p.t != null);
                if (pts.length < 2) return [];
                const n = pts.length;
                const meanT = pts.reduce((a, p) => a + p.t, 0) / n;
                const meanV = pts.reduce((a, p) => a + p.v, 0) / n;
                const denom = pts.reduce((a, p) => a + (p.t - meanT) ** 2, 0);
                if (denom === 0) return [];
                const slope = pts.reduce((a, p) => a + (p.t - meanT) * (p.v - meanV), 0) / denom;
                const fit = (t) => meanV + slope * (t - meanT);
                return [
                    {
                        name: `${TREND_ID_PREFIX}${s.key}`,
                        type: 'line',
                        yAxisIndex: yIdxFor(s),
                        silent: true,
                        symbol: 'none',
                        showSymbol: false,
                        lineStyle: { width: Math.max(1, lineWidth - 1), type: 'dashed', color: s.color, opacity: 0.55 },
                        itemStyle: { color: s.color },
                        emphasis: { disabled: true },
                        data: model.xOrder.map((x, di) => (model.catAxis ? fit(di) : [x.val, fit(x.val)])),
                    },
                ];
            });
        }

        // Totals above stacked columns: an invisible line rides the top of
        // the stack, so totals stay put even when the topmost stacked series
        // has gaps — and the axis tooltip picks the total up as its own row.
        const stackedSeries = model.series.filter(stackable);
        let totalsSeries;
        if (stackTotalLabels && stack === 'normal' && stackedSeries.length > 1) {
            const totals = model.xOrder.map((_, di) => {
                let any = false;
                let sum = 0;
                stackedSeries.forEach((s) => {
                    const v = s.points[di]?.value;
                    if (v != null) {
                        any = true;
                        sum += v;
                    }
                });
                return any ? sum : null;
            });
            totalsSeries = {
                name: STACK_TOTALS_ID,
                type: 'line',
                yAxisIndex: 0,
                silent: true,
                // Labels on line series attach to symbol elements, so the
                // symbols must exist — transparent, not 'none'.
                symbol: 'circle',
                symbolSize: 4,
                showSymbol: true,
                itemStyle: { color: 'transparent' },
                lineStyle: { opacity: 0 },
                emphasis: { disabled: true },
                label: {
                    show: true,
                    position: 'top',
                    color: ll.ink,
                    fontSize: 11,
                    fontWeight: '500',
                    // Stacked series all plot on the left axis — metric 1's format.
                    formatter: (pp) => {
                        const t = model.catAxis ? pp.value : pp.value?.[1];
                        return fmtOf.m1 ? fmtOf.m1(t) : compact(t);
                    },
                },
                data: totals.map((t, di) => (t === null ? null : model.catAxis ? t : [model.xOrder[di].val, t])),
            };
        }

        // Tight ranging hugs the data instead of always spanning down to 0
        // (echarts' default). % -formatted metrics keep a zero baseline even
        // then: the host formats values, so "every left-axis label ends in %"
        // is the format signal; negatives opt out (a zero floor would clip).
        const tightRange = yRange === 'tight' && !percentStack && yAxisType === 'value';
        let autoZeroMin;
        if (tightRange && percentZeroBaseline && yMin === undefined) {
            const leftSeries = model.series.filter((s) => !(dualAxis && s.right));
            const labels = leftSeries.flatMap((s) => s.points.map((p) => p.valueLabel)).filter((l) => l != null && l !== '');
            const allPercent = labels.length > 0 && labels.every((l) => /%\s*$/.test(String(l)));
            const nonNegative = leftSeries.every((s) => s.points.every((p) => p.value === null || p.value >= 0));
            if (allPercent && nonNegative) autoZeroMin = 0;
        }

        const yAxisBase = (name, isRight, tickFmt) => ({
            type: percentStack ? 'value' : yAxisType,
            name: name || undefined,
            ...AXIS_TITLE_LAYOUT,
            nameTextStyle: { ...axisNameStyle },
            scale: tightRange || undefined,
            min: percentStack ? 0 : yMin !== undefined ? yMin : isRight ? undefined : autoZeroMin,
            max: percentStack ? 100 : axisCap !== null && !isRight ? axisCap : yMax,
            inverse: !isRight && yInverse,
            minInterval: (isRight ? y2IntegerTicks : yIntegerTicks) && !percentStack ? 1 : undefined,
            position: isRight ? 'right' : 'left',
            axisLabel: { ...axisLabelStyle, formatter: percentStack ? (v) => `${v}%` : tickFmt ? (v) => tickFmt(v) : (v) => compact(v) },
            axisLine: { show: false },
            axisTick: { show: false },
            splitLine: { show: showSplitLines, lineStyle: splitLineStyleFor(hasBar) },
        });
        // Axis titles: native shows the X-axis title (the dimension label) by
        // default but no Y title, so auto-fill only X from the derived label.
        // Y titles stay manual (yName/yRightName) — combos set them explicitly.
        const xTitle = xName || (showAxisTitles ? model.xLabel : '');
        // The shared left axis formats as metric 1; each right axis as its metric.
        const rightFmt = fmtOf[model.series.find((s) => yIdxFor(s) === 1)?.metricSlot];
        const yAxis = dualAxis
            ? [yAxisBase(yName, false, fmtOf.m1), { ...yAxisBase(yRightName, true, rightFmt), splitLine: { show: false } }]
            : [yAxisBase(yName, false, fmtOf.m1)];
        if (farRightActive) {
            // Index 2 must exist even without dualAxis; pad with a hidden axis.
            while (yAxis.length < 2) yAxis.push({ ...yAxisBase('', true), show: false, splitLine: { show: false } });
            yAxis.push({ ...yAxisBase('', true, fmtOf[farRightAxisMetric]), offset: 52, splitLine: { show: false } });
        }

        const combinedGutter = 110 + (dualAxis ? 50 : 0) + (farRightActive ? 64 : 0);
        const combinedAxisLength = plotWidthFor(1, combinedGutter);
        const combinedRotated = wantsRotate(combinedAxisLength);
        const combinedTicks = bucketTicks(combinedAxisLength);
        layoutDecisionRef.current = { decide: () => layoutKey(plotWidthFor(1, combinedGutter)), key: layoutKey(combinedAxisLength) };

        const xAxis = {
            type: model.xKind === 'category' ? 'category' : model.xKind,
            name: xTitle || undefined,
            ...AXIS_TITLE_LAYOUT,
            nameTextStyle: { ...axisNameStyle },
            // Bars keep the category gap; line/area/scatter run to the edges.
            boundaryGap: model.catAxis ? hasBar || boundaryGap : false,
            data: model.catAxis ? model.xOrder.map((x) => x.label) : undefined,
            axisLabel: {
                ...axisLabelStyle,
                hideOverlap: true,
                // A custom template wins over the preset (both ECharts time templates).
                ...xTickLabelFor(combinedTicks),
                // Last: a tilted category axis swaps in the middle-truncating formatter.
                ...rotatedLabel(combinedRotated),
            },
            axisLine: { show: true, lineStyle: { color: ll.axisLine } },
            axisTick: { show: false },
            splitLine: { show: false },
        };

        // A single series needs no legend — the tile title names it, and the
        // lone metric's raw field id reads as noise. (dataviz: one series → no box.)
        // Bars colored by group get a legend of the groups instead: empty
        // line series carry the names, since they take no room among bars.
        const groupLegend = model.groupLegend ?? null;
        const groupLegendSeries = (groupLegend ?? []).map((g) => ({
            name: g.label, type: 'line', data: [], silent: true, symbol: 'circle', itemStyle: { color: g.color }, lineStyle: { color: g.color }, tooltip: { show: false },
        }));
        const showLegendEff = showLegend && (model.series.length > 1 || groupLegend !== null);
        const legendBottom = legendPosition === 'bottom';
        const zoomInside = dataZoom === 'inside' || dataZoom === 'both';
        const zoomSlider = dataZoom === 'slider' || dataZoom === 'both';
        // Drag-to-zoom (#9093): the brush component owns the drag and the
        // zoom goes to a silent inside dataZoom (wheel/pan off). The toolbox's
        // own box-zoom can't do this — its cursor only activates from a
        // visible toolbox icon.
        const zoomDrag = dataZoom === 'drag';

        // Column totals for the tooltip's %-of-stack share (#14482).
        const stackShare =
            tooltipStackPercent && stack === 'normal'
                ? {
                      totals: model.xOrder.map((_, di) =>
                          model.series.reduce((sum, s) => {
                              const v = s.points[di]?.value;
                              return stackable(s) && v != null ? sum + v : sum;
                          }, 0),
                      ),
                      stacked: model.series.map((s) => stackable(s)),
                  }
                : null;

        const option = {
            animation,
            useUTC,
            backgroundColor: 'transparent',
            textStyle: { fontFamily: ll.font },
            color: model.series.map((s) => s.color),
            title: title ? { text: title, left: 'center', textStyle: { color: ll.ink, fontSize: 15 } } : undefined,
            grid: {
                // The box holds the tick labels and axis titles too, so these
                // are just the breathing room to the tile edge.
                left: 12,
                right: 12,
                top: 30 + (title ? 24 : 0) + (showLegendEff && !legendBottom ? 40 : 0),
                bottom: 8 + (zoomSlider ? 40 : 0) + (showLegendEff && legendBottom ? 40 : 0),
                ...CONTAIN_LABELS_AND_TITLES,
            },
            legend: showLegendEff
                ? carryLegend({
                      show: true,
                      // Custom path:// icons don't inherit the series color —
                      // pin it per item.
                      data: (groupLegend ?? model.series).map((s) => ({ name: s.label, itemStyle: { color: s.color, borderWidth: 0 } })),
                      ...legendChromeFor(groupLegend ? false : allLineArea),
                      ...(groupLegend ? { selectedMode: false } : {}),
                      top: legendBottom ? undefined : title ? 24 : 0,
                      bottom: legendBottom ? 0 : undefined,
                  })
                : { show: false },
            tooltip: showTooltip
                ? {
                      trigger: tooltipTrigger,
                      className: 'chart-tooltip',
                      ...tooltipChrome,
                      axisPointer: pointerFor(hasBar),
                      formatter: (params) => tooltipHtml(params, { catAxis: model.catAxis, xOrder: model.xOrder, labelByVal, meta, muted: ll.muted, percentStack, band, stackShare, valueFormats: fmtOf }),
                  }
                : { show: false },
            toolbox: showToolbox
                ? { right: 10, top: title ? 28 : 6, feature: { dataZoom: { yAxisIndex: 'none' }, restore: {}, saveAsImage: {} }, iconStyle: { borderColor: ll.muted } }
                : undefined,
            ...(zoomDrag
                ? {
                      brush: {
                          toolbox: [],
                          xAxisIndex: 0,
                          brushType: 'lineX',
                          brushMode: 'single',
                          transformable: false,
                          brushStyle: { color: 'rgba(142, 142, 151, 0.18)', borderColor: ll.pointerLine, borderWidth: 1 },
                      },
                  }
                : {}),
            dataZoom: [
                ...(zoomDrag
                    ? [{ type: 'inside', xAxisIndex: 0, zoomOnMouseWheel: false, moveOnMouseMove: false, moveOnMouseWheel: false, preventDefaultMouseMove: false }]
                    : []),
                // Wheel zoom only with ctrl held (⌘ is handled on the host
                // element); a bare wheel scrolls the page, never the axis.
                // Dragging the plot pans the zoomed window; a click without
                // movement still reaches the point menu.
                ...(zoomInside ? [{ type: 'inside', xAxisIndex: 0, zoomOnMouseWheel: 'ctrl', moveOnMouseWheel: false, moveOnMouseMove: true }] : []),
                ...(zoomSlider ? [{ type: 'slider', bottom: 8, height: 20, borderColor: ll.tooltipBorder, textStyle: { color: ll.text } }] : []),
            ],
            xAxis,
            yAxis,
            series: [...echSeries, ...trendSeries, ...(totalsSeries ? [totalsSeries] : []), ...bandSeries, ...errSeries, ...groupLegendSeries, ...cutSeries],
        };

        // Horizontal bars: the category axis moves to the left with its first
        // category at the top, the value axis to the bottom. Only for bars on
        // a category axis with one value axis; anything else stays upright.
        const horizontal = orientation === 'horizontal'
            && model.catAxis
            && !dualAxis
            && !farRightActive
            && model.series.every((s) => resolveType(s.metricSlot) === 'bar');
        if (horizontal) {
            option.xAxis = { ...yAxis[0], position: 'bottom', name: yName || undefined };
            option.yAxis = {
                ...xAxis,
                inverse: true,
                axisLabel: { ...axisLabelStyle, width: Math.max(80, Math.round(chart.getWidth() * 0.3)), overflow: 'truncate' },
            };
            option.dataZoom = [];
            delete option.brush;
            if (showDataLabels || stackTotalLabels || axisCap !== null) option.grid = { ...option.grid, right: 44 };
            option.series = [...echSeries, ...(totalsSeries ? [totalsSeries] : []), ...groupLegendSeries, ...cutSeries].map((sr) => {
                const { markLine: _line, markArea: _area, markPoint: _point, yAxisIndex: _y, ...rest } = sr;
                return {
                    ...rest,
                    itemStyle: rest.type === 'bar' && rest.itemStyle
                        ? { ...rest.itemStyle, borderRadius: rest.itemStyle.borderRadius ? [0, barBorderRadius, barBorderRadius, 0] : undefined }
                        : rest.itemStyle,
                    label: rest.label ? { ...rest.label, position: 'right' } : rest.label,
                };
            });
        }

        chart.setOption(option, { notMerge: true });
        wheelZoomRef.current = zoomInside;
        if (!zoomInside) setWheelHint(false);

        // A rebuild starts unzoomed (notMerge drops the dataZoom window).
        setZoomed(false);
        chart.off('brushEnd');
        chart.off('datazoom');
        // Reset zoom shows whenever the plot itself zooms (drag or wheel);
        // the slider-only mode shows its own window.
        if (zoomDrag || zoomInside) {
            chart.on('datazoom', () => {
                const dz = chart.getOption().dataZoom?.[0];
                setZoomed(Boolean(dz) && (dz.start > 0 || dz.end < 100));
            });
        }
        if (zoomDrag) {
            chart.dispatchAction({ type: 'takeGlobalCursor', key: 'brush', brushOption: { brushType: 'lineX', brushMode: 'single' } });
            chart.on('brushEnd', (params) => {
                const range = params.areas?.[0]?.coordRange;
                // The selection is only a gesture: drop it either way.
                chart.dispatchAction({ type: 'brush', areas: [] });
                if (!range || range[0] === range[1]) return;
                const [startValue, endValue] = range[0] < range[1] ? range : [range[1], range[0]];
                chart.dispatchAction({ type: 'dataZoom', dataZoomIndex: 0, startValue, endValue });
            });
        }
    }, [chartInst, model, options, vizData, hostColorScheme, layoutTick, refLine]);

    if (!ready) return <Placeholder>Loading…</Placeholder>;
    // Mapped but no rows is a result, not a setup problem: say so instead of
    // asking for a mapping. `ready` already means the host delivered the
    // context, so this never shows while data is still loading.
    if (!model && xField && metricFields.length > 0 && rows.length === 0) {
        return (
            <Placeholder>
                <span style={{ fontSize: 13 }}>No rows to display.</span>
            </Placeholder>
        );
    }
    if (!model) {
        return (
            <Placeholder>
                Map an X-axis dimension and at least one metric.
                <br />
                Add more metrics for combos, or a “Split by” dimension for one metric across categories.
            </Placeholder>
        );
    }

    const menuMetricSlot = menu?.datum?.metricSlot || 'm1';
    const menuItems = menu
        ? [
              ...(underlyingData?.enabled
                  ? [{ label: 'View underlying data', onSelect: () => underlyingData.open({ row: menu.datum.sourceRow, metric: menuMetricSlot }).catch(() => {}) }]
                  : []),
              ...(drillDown?.enabled
                  ? [{ label: `Drill into ${menu.datum.valueLabel ?? 'point'}`, onSelect: () => drillDown.open({ row: menu.datum.sourceRow, metric: menuMetricSlot }).catch(() => {}) }]
                  : []),
          ]
        : [];

    return (
        <div style={{ height: '100vh', background: 'transparent', color: 'var(--ll-text)', position: 'relative', overflow: 'hidden' }}>
            <div ref={rootRef} style={{ width: '100%', height: '100%' }} />
            {model.percentExtrasHidden && (
                <div className="chart-tooltip-surface" style={{ position: 'absolute', bottom: 6, right: 6, fontSize: 11, color: 'var(--muted-foreground)', padding: '3px 8px', pointerEvents: 'none' }}>
                    100% stacking — combo metrics show only on the right axis.
                </div>
            )}
            {model.facet && model.facet.dropped > 0 && (
                <div className="chart-tooltip-surface" style={{ position: 'absolute', bottom: 6, right: 6, fontSize: 11, color: 'var(--muted-foreground)', padding: '3px 8px', pointerEvents: 'none' }}>
                    Showing {model.facet.total - model.facet.dropped} of {model.facet.total} panels — raise “Max panels” for more.
                </div>
            )}
            {zoomed && (
                <button
                    type="button"
                    className="chart-tooltip-surface"
                    onClick={() => chartRef.current?.dispatchAction({ type: 'dataZoom', dataZoomIndex: 0, start: 0, end: 100 })}
                    style={{ position: 'absolute', top: 6, right: 6, fontSize: 11, fontWeight: 500, color: 'var(--ll-text)', padding: '3px 10px', cursor: 'pointer', fontFamily: 'var(--ll-font)' }}
                >
                    Reset zoom
                </button>
            )}
            {wheelHint && (
                // Transient, like a map embed's "use ⌘ + scroll to zoom": the
                // page already scrolled; this only says how to zoom instead.
                // Stacked over the ECharts tooltip (z 9999999), which follows
                // the same pointer.
                <div
                    role="status"
                    className="chart-tooltip-surface"
                    style={{ position: 'absolute', zIndex: 10000000, top: '50%', left: '50%', transform: 'translate(-50%, -50%)', fontSize: 13, fontWeight: 500, color: 'var(--ll-text)', padding: '8px 14px', pointerEvents: 'none', fontFamily: 'var(--ll-font)', whiteSpace: 'nowrap' }}
                >
                    {WHEEL_ZOOM_HINT}
                </div>
            )}
            {menu && menuItems.length > 0 && <ActionMenu x={menu.x} y={menu.y} items={menuItems} onClose={() => setMenu(null)} />}
        </div>
    );
}

const MARKLINE_LABEL_POSITION = { end: 'insideEndTop', start: 'insideStartTop', middle: 'insideMiddleTop' };

// Reference line (markLine) for one series. `ref` carries the v2 controls:
// x span (#6390), label position (#16883), opacity and draw-behind (#15309),
// and the metric-bound value (#6298).
function buildMarkLine(type, customValue, formula, model, lineStyle, fmtValue, ref = {}) {
    if (type === 'none') return undefined;
    const labelPos = ref.label ?? 'end';
    const label = labelPos === 'none' ? { show: false } : { position: MARKLINE_LABEL_POSITION[labelPos] ?? 'insideEndTop', color: 'inherit', opacity: ref.opacity ?? 1 };
    if (fmtValue && labelPos !== 'none') label.formatter = (p) => fmtValue(p.value);
    const common = {
        symbol: 'none',
        label,
        lineStyle: { ...(lineStyle ?? { type: 'dashed' }), opacity: ref.opacity ?? 1 },
        // ECharts rounds marker values to `precision` (default 2) before the
        // label formatter sees them: a 19.84% average read as "20.0%".
        precision: 10,
        // Series draw at z 2; markers default to 5 (over the data).
        z: ref.behind ? 1 : 5,
    };
    const seriesValues = (list) => list.flatMap((s) => s.points.map((p) => p.value)).filter((v) => v !== null && v !== undefined);

    let entries;
    if (type === 'formula') {
        const y = evaluateAggregateFormula(formula, seriesValues(model.series));
        entries = y === null ? [] : [{ yAxis: y, name: 'formula' }];
    } else if (type === 'average' || type === 'min' || type === 'max') {
        entries = [{ type, name: type === 'average' ? 'avg' : type }];
    } else if (type === 'median') {
        const vals = seriesValues(model.series).sort((a, b) => a - b);
        if (vals.length) {
            const mid = Math.floor(vals.length / 2);
            entries = [{ yAxis: vals.length % 2 ? vals[mid] : (vals[mid - 1] + vals[mid]) / 2, name: 'median' }];
        } else entries = [];
    } else if (type === 'custom') {
        entries = String(customValue)
            .split(',')
            .map((v) => Number(v.trim()))
            .filter((n) => Number.isFinite(n))
            .map((n) => ({ yAxis: n }));
    } else if (type === 'metric') {
        const m = ref.metric;
        entries = m ? [{ yAxis: m.value, name: m.label }] : [];
        // The host's formatted cell, not a re-derived format of the value.
        if (m && labelPos !== 'none') label.formatter = () => `${m.label}: ${m.formatted || m.value}`;
    } else entries = [];
    if (!entries.length) return undefined;

    const span = markLineSpan(ref.from, ref.to, model);
    if (!span) return { ...common, data: entries };

    // A partial span needs explicit coordinates, so ECharts' computed types
    // (average/min/max over the attached series) become numbers here.
    const firstValues = seriesValues(model.series.slice(0, 1));
    const computed = {
        average: firstValues.length ? firstValues.reduce((a, b) => a + b, 0) / firstValues.length : null,
        min: firstValues.length ? Math.min(...firstValues) : null,
        max: firstValues.length ? Math.max(...firstValues) : null,
    };
    const data = entries
        .map((e) => {
            const y = e.type ? computed[e.type] : e.yAxis;
            if (y === null || y === undefined) return null;
            // `value` feeds the label formatter; coords alone leave it empty.
            return [{ coord: [span[0], y], value: y, name: e.name }, { coord: [span[1], y], value: y }];
        })
        .filter(Boolean);
    return data.length ? { ...common, data } : undefined;
}

// [from, to] in x-axis coordinates, or null for a full-width line. Blank ends
// default to the axis ends; a category that isn't on the axis is ignored.
function markLineSpan(from, to, model) {
    if (!from && !to) return null;
    const xs = model.xOrder ?? [];
    if (!xs.length) return null;
    if (model.catAxis) {
        const labels = xs.map((x) => x.label);
        const hasFrom = labels.includes(from);
        const hasTo = labels.includes(to);
        if (!hasFrom && !hasTo) return null;
        return [hasFrom ? from : labels[0], hasTo ? to : labels[labels.length - 1]];
    }
    const parse = (v) => {
        if (!v) return null;
        const n = Number(v);
        if (Number.isFinite(n)) return n;
        const t = Date.parse(v);
        return Number.isFinite(t) ? t : null;
    };
    const lo = parse(from) ?? xs[0].val;
    const hi = parse(to) ?? xs[xs.length - 1].val;
    return [lo, hi];
}

// Tooltip rows use the Lightdash Library utility classes (the theme css is
// loaded in the iframe); the container chrome comes from the tooltip option.
const tooltipRowHtml = (color, name, value) =>
    `<div class="ll-tooltip-row"><span class="ll-swatch" style="background:${color}"></span><span class="ll-series-name">${name}</span><span class="ll-value-pill">${value}</span></div>`;
const tooltipHeaderHtml = (header) => (header === '' ? '' : `<div class="ll-tooltip-header">${header}</div><div class="ll-tooltip-divider"></div>`);

// Panels-mode tooltip: one row per panel at the hovered x, regardless of
// which panel the pointer sits in. Points come off ctx.meta (indexed by
// series, then data index — every panel's points follow xOrder).
function facetTooltipHtml(params, ctx) {
    const arr = Array.isArray(params) ? params : [params];
    const first = arr.find((p) => !(typeof p.seriesName === 'string' && p.seriesName.startsWith(TREND_ID_PREFIX)));
    if (!first) return '';
    const di = first.dataIndex;
    const header = ctx.xOrder[di]?.label ?? first.axisValueLabel ?? '';
    const lines = ctx.panels
        .map((panel, si) => {
            const m = ctx.meta[si]?.[di];
            const value = m && m.valueLabel !== '' ? m.valueLabel : '–';
            return tooltipRowHtml(panel.color, panel.label, value);
        })
        .join('');
    return `${tooltipHeaderHtml(header)}${lines}`;
}

function tooltipHtml(params, ctx) {
    const arr = Array.isArray(params) ? params : [params];
    if (!arr.length) return '';
    const first = arr[0];
    const di = first.dataIndex;
    // The host-formatted x ("2026-09-14" for a week bucket), never ECharts'
    // own rendering of a time value ("2026-09-14 02:00:00" in the viewer's zone).
    // The hovered point's own x; the pointer's axisValue need not sit on it.
    const xVal = Array.isArray(first.value) ? first.value[0] : first.axisValue;
    const header =
        (ctx.catAxis ? ctx.xOrder[di]?.label : ctx.labelByVal?.get(xVal)) ??
        first.axisValueLabel ??
        ctx.meta[first.seriesIndex]?.[di]?.xLabel ??
        '';
    const lines = arr
        .map((p) => {
            if (typeof p.seriesName === 'string' && p.seriesName.startsWith(TREND_ID_PREFIX)) return '';
            if (p.seriesName === STACK_TOTALS_ID) {
                const t = ctx.catAxis ? p.value : Array.isArray(p.value) ? p.value[1] : p.value;
                if (typeof t !== 'number') return '';
                const totalLabel = ctx.valueFormats?.m1 ? ctx.valueFormats.m1(t) : t.toLocaleString(undefined, { maximumFractionDigits: 2 });
                return tooltipRowHtml('transparent', 'Total', totalLabel);
            }
            const m = ctx.meta[p.seriesIndex]?.[p.dataIndex];
            const absolute = m && m.valueLabel !== '' ? m.valueLabel : ctx.catAxis ? p.value : p.value?.[1];
            if (absolute === '' || absolute === undefined || absolute === null) return '';
            const plotted = ctx.catAxis ? p.value : Array.isArray(p.value) ? p.value[1] : p.value;
            const shown = ctx.percentStack && typeof plotted === 'number' ? `${plotted.toFixed(1)}% · ${absolute}` : absolute;
            // Segment share of the stack total (#14482) — normal stacking
            // only; 100% stacking already leads with the percentage.
            const share =
                ctx.stackShare && ctx.stackShare.stacked[p.seriesIndex] && typeof plotted === 'number' && ctx.stackShare.totals[p.dataIndex] > 0
                    ? ` · ${((plotted / ctx.stackShare.totals[p.dataIndex]) * 100).toFixed(1)}%`
                    : '';
            let bandLine = '';
            if (ctx.band?.active && m && ctx.band.slots.has(m.metricSlot) && typeof plotted === 'number') {
                const f = ctx.band.percent / 100;
                const bandFmt = ctx.valueFormats?.[m.metricSlot] ?? compact;
                bandLine = `<div style="color:${ctx.muted};font-size:11px;margin:1px 0 4px 18px">±${ctx.band.percent}%: ${bandFmt(plotted * (1 - f))} – ${bandFmt(plotted * (1 + f))}</div>`;
            }
            return `${tooltipRowHtml(p.color, p.seriesName, `${shown}${share}`)}${bandLine}`;
        })
        .filter(Boolean)
        .join('');
    return `${tooltipHeaderHtml(header)}${lines}`;
}
