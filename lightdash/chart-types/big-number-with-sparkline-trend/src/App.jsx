import { useLayoutEffect, useMemo, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { useVizContext, getFieldLabel, getFormatted, getRaw } from '@lightdash/query-sdk';
import './design/css/brand.css';
import {
    AreaChart,
    Area,
    Tooltip,
    ResponsiveContainer,
} from 'recharts';

const DEFAULT_POSITIVE = '#2b8a3e';
const DEFAULT_NEGATIVE = '#e03131';
const DEFAULT_SPARKLINE = '#7262ff';
// Comparison-badge sign colors on a dark custom background: light tints on a
// dark pill fill keep the badge at WCAG AA (>= 4.5:1) on anything the
// auto-contrast threshold (luminance < 0.45) treats as dark.
const DARK_BG_POSITIVE = '#b2f2bb';
const DARK_BG_NEGATIVE = '#ffc9c9';
const DARK_BG_BADGE_FILL = 'rgba(0, 0, 0, 0.5)';

// Maps the 1–10 "Big number size" slider to a font size, keeping step 3
// aligned with the brand's default .ld-metric size (32px).
const BIG_NUMBER_SIZES = {
    1: 28,
    2: 36,
    3: 44,
    4: 56,
    5: 68,
    6: 82,
    7: 98,
    8: 116,
    9: 136,
    10: 160,
};

// Every stack resolves to locally-available faces — the deployed iframe CSP
// blocks external font hosts, so only the shipped Inter and system fonts work.
const FONT_STACKS = {
    inter: 'var(--ld-font)',
    system: "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif",
    serif: "Georgia, 'Iowan Old Style', 'Times New Roman', serif",
    mono: 'var(--ld-font-mono)',
    rounded: "ui-rounded, 'SF Pro Rounded', 'Hiragino Maru Gothic ProN', Quicksand, sans-serif",
    condensed: "'Avenir Next Condensed', 'Arial Narrow', 'Helvetica Neue', sans-serif",
};

const LETTER_SPACINGS = { tight: '-0.02em', normal: '0', wide: '0.06em' };

function compactFormat(value) {
    if (value === null || value === undefined || Number.isNaN(value)) return '–';
    return new Intl.NumberFormat('en-US', {
        notation: 'compact',
        maximumFractionDigits: 1,
    }).format(value);
}

// Strict numeric read of a raw cell: numbers and numeric strings only.
// Booleans, empty strings, dates-as-strings, and everything else are null, so
// non-numeric fields degrade to text instead of NaN math (or `0` via
// Number('')). All numeric features (deltas, target, sparkline, rules) key
// off this returning a value.
function toFiniteNumber(raw) {
    if (typeof raw === 'number') return Number.isFinite(raw) ? raw : null;
    if (typeof raw === 'string' && raw.trim() !== '') {
        const n = Number(raw);
        return Number.isFinite(n) ? n : null;
    }
    return null;
}

// Reduces every row's numeric value for `fieldId` to one number: the sum or
// the mean per period. Null/non-numeric cells are skipped (they are not zeros,
// so they do not drag an average down). Returns null when no cell is numeric.
function aggregateField(rows, fieldId, aggregation) {
    if (!fieldId) return null;
    let total = 0;
    let count = 0;
    for (const row of rows) {
        const n = toFiniteNumber(getRaw(row, fieldId));
        if (n === null) continue;
        total += n;
        count += 1;
    }
    if (count === 0) return null;
    return aggregation === 'average' ? total / count : total;
}

// Number of rows whose cell for `fieldId` is numeric.
function countNumeric(rows, fieldId) {
    if (!fieldId) return 0;
    let count = 0;
    for (const row of rows) if (toFiniteNumber(getRaw(row, fieldId)) !== null) count += 1;
    return count;
}

// There is no host-formatted string for a computed total/average, so copy the
// field's styling (currency symbol, percent, separators, decimals, prefix and
// suffix) from a cell the host did format. Reads the digits of the formatted
// text back against the raw value; null when the format cannot be derived
// (e.g. the host's own compact notation), in which case the caller falls back
// to the field's semantic-layer format, then to a plain number.
function deriveFormatter(rows, fieldId) {
    for (let i = rows.length - 1; i >= 0; i -= 1) {
        const raw = toFiniteNumber(getRaw(rows[i], fieldId));
        const formatted = getFormatted(rows[i], fieldId);
        if (raw === null || typeof formatted !== 'string' || formatted === '') continue;
        for (const match of formatted.matchAll(/\d[\d,\s']*(?:\.\d+)?|\.\d+/g)) {
            const token = match[0];
            const dot = token.indexOf('.');
            const decimals = dot === -1 ? 0 : token.length - dot - 1;
            if (decimals > 10) continue;
            const tokenValue = Number(token.replace(/[,\s']/g, ''));
            if (!Number.isFinite(tokenValue)) continue;
            // Lightdash percent formats scale fractions by 100.
            const scale = [1, 100].find(
                (sc) => Math.abs(tokenValue - Math.abs(raw) * sc) <= 0.5 * 10 ** -decimals + 1e-9,
            );
            if (scale === undefined) continue;
            let prefix = formatted.slice(0, match.index ?? 0);
            const suffix = formatted.slice((match.index ?? 0) + token.length);
            if (raw < 0) {
                if (prefix.endsWith('-')) prefix = prefix.slice(0, -1);
                else if (prefix.startsWith('-')) prefix = prefix.slice(1);
                else continue;
            }
            if (prefix === '' && suffix === '' && decimals === 0 && scale === 1) continue;
            return (value) => {
                const abs = Math.abs(value * scale).toLocaleString('en-US', {
                    minimumFractionDigits: decimals,
                    maximumFractionDigits: decimals,
                });
                return `${value < 0 ? '-' : ''}${prefix}${abs}${suffix}`;
            };
        }
    }
    return null;
}

// Formats a computed value from the field's semantic-layer format metadata.
function metadataFormatter(format) {
    if (!format || typeof format !== 'object') return null;
    const { type, round, currency, compact } = format;
    if (!['currency', 'percent', 'number'].includes(type)) return null;
    const digits = Number.isInteger(round) && round >= 0 ? round : undefined;
    try {
        const intl = new Intl.NumberFormat('en-US', {
            ...(type === 'currency' ? { style: 'currency', currency: currency || 'USD' } : {}),
            ...(type === 'percent' ? { style: 'percent' } : {}),
            ...(compact ? { notation: 'compact' } : {}),
            ...(digits !== undefined ? { minimumFractionDigits: digits, maximumFractionDigits: digits } : {}),
        });
        return (value) => `${format.prefix ?? ''}${intl.format(value)}${format.suffix ?? ''}`;
    } catch {
        return null;
    }
}

// Relative luminance of a #rgb/#rrggbb color; null when unparseable (e.g. '').
function hexLuminance(hex) {
    if (typeof hex !== 'string') return null;
    const m = hex.trim().match(/^#([0-9a-f]{3}|[0-9a-f]{6})$/i);
    if (!m) return null;
    let c = m[1];
    if (c.length === 3) c = c.split('').map((ch) => ch + ch).join('');
    const [r, g, b] = [0, 2, 4].map((i) => {
        const ch = parseInt(c.slice(i, i + 2), 16) / 255;
        return ch <= 0.04045 ? ch / 12.92 : ((ch + 0.055) / 1.055) ** 2.4;
    });
    return r * 0.2126 + g * 0.7152 + b * 0.0722;
}

// High/low labels: the font they are drawn in, the room kept for them above
// and below the line, and the smallest sparkline that still shows them.
const HIGH_LOW_FONT_PX = 10;
const HIGH_LOW_ROOM = 14;
const HIGH_LOW_MIN_HEIGHT = 48;
const HIGH_LOW_MIN_WIDTH = 120;

let measureContext = null;
// Rendered width of a label; falls back to an estimate without a canvas.
function textWidth(text, font) {
    try {
        measureContext ??= document.createElement('canvas').getContext('2d');
        if (measureContext) {
            measureContext.font = font;
            return measureContext.measureText(text).width;
        }
    } catch {
        // fall through to the estimate
    }
    return text.length * HIGH_LOW_FONT_PX * 0.62;
}

function formatRawNumber(value, decimals) {
    if (decimals === null) return value.toLocaleString();
    return value.toLocaleString('en-US', {
        minimumFractionDigits: decimals,
        maximumFractionDigits: decimals,
    });
}

// Smallest size the height budget shrinks the value to; below this the
// sparkline gives up height instead, so the headline keeps its hierarchy.
// Sparkline tooltip dates. The grain is read from the gaps between points, so
// a daily or weekly trend reads "Nov 19", a monthly one "Nov 2026", a yearly
// one "2026", and anything finer than a day adds the time. Dates are read in
// UTC, the way the host sends them, so a day never shifts with the viewer's
// time zone. Values that are not dates fall back to the host's own text.
const DAY_MS = 24 * 60 * 60 * 1000;
function sparkDateLabeller(points) {
    const times = points.map((p) => {
        if (p.x === null || p.x === undefined || typeof p.x === 'boolean') return NaN;
        return (p.x instanceof Date ? p.x : new Date(p.x)).getTime();
    });
    const gaps = [];
    for (let i = 1; i < times.length; i += 1) {
        const gap = Math.abs(times[i] - times[i - 1]);
        if (Number.isFinite(gap) && gap > 0) gaps.push(gap);
    }
    gaps.sort((a, b) => a - b);
    const gap = gaps.length ? gaps[Math.floor(gaps.length / 2)] : DAY_MS;
    const finite = times.filter(Number.isFinite);
    const span = finite.length ? Math.max(...finite) - Math.min(...finite) : 0;
    let parts;
    if (gap >= 360 * DAY_MS) parts = { year: 'numeric' };
    else if (gap >= 27 * DAY_MS) parts = { month: 'short', year: 'numeric' };
    else if (gap >= 23 * 60 * 60 * 1000) {
        // Longer than a year of days or weeks: the year tells them apart.
        parts = span > 360 * DAY_MS
            ? { month: 'short', day: 'numeric', year: 'numeric' }
            : { month: 'short', day: 'numeric' };
    } else parts = { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' };
    const format = new Intl.DateTimeFormat(undefined, { ...parts, timeZone: 'UTC' });
    return (index, fallback) => {
        const time = times[index];
        if (!Number.isFinite(time)) return fallback === null || fallback === undefined ? '' : String(fallback);
        return format.format(new Date(time));
    };
}

// The sparkline's hover tooltip. It is drawn on the page itself and placed
// from the hovered point, so no parent can clip it: right of the point, or
// left of it when the tile's right edge is in the way, above the pointer or
// below it when there is no room above, and never past the tile's edges.
const TOOLTIP_GAP = 10;
const TOOLTIP_EDGE = 4;
function SparkTooltip({ coordinate, children }) {
    const anchorRef = useRef(null);
    const tipRef = useRef(null);
    const [pos, setPos] = useState(null);
    const cx = coordinate?.x ?? 0;
    const cy = coordinate?.y ?? 0;
    useLayoutEffect(() => {
        const chart = anchorRef.current?.closest('.recharts-wrapper');
        const tip = tipRef.current;
        if (!chart || !tip) return;
        const box = chart.getBoundingClientRect();
        const { width, height } = tip.getBoundingClientRect();
        const viewW = document.documentElement.clientWidth;
        const viewH = document.documentElement.clientHeight;
        const px = box.left + cx;
        const py = box.top + cy;
        let left = px + TOOLTIP_GAP;
        if (left + width > viewW - TOOLTIP_EDGE) left = px - TOOLTIP_GAP - width;
        left = Math.max(TOOLTIP_EDGE, Math.min(left, viewW - width - TOOLTIP_EDGE));
        let top = py - TOOLTIP_GAP - height;
        if (top < TOOLTIP_EDGE) top = py + TOOLTIP_GAP;
        top = Math.max(TOOLTIP_EDGE, Math.min(top, viewH - height - TOOLTIP_EDGE));
        setPos((cur) => (cur && cur.left === left && cur.top === top ? cur : { left, top }));
    });
    return (
        <>
            <span ref={anchorRef} style={{ display: 'none' }} />
            {createPortal(
                // Lightdash Library tooltip chrome (.ll-tooltip proportions):
                // 8px radius/padding, themed border+shadow, 12px body text.
                <div
                    ref={tipRef}
                    className="ld-sparkline-tooltip"
                    style={{
                        position: 'fixed',
                        left: pos ? pos.left : 0,
                        top: pos ? pos.top : 0,
                        visibility: pos ? 'visible' : 'hidden',
                        zIndex: 1000,
                        pointerEvents: 'none',
                        whiteSpace: 'nowrap',
                        background: 'var(--ll-tooltip-bg)',
                        border: '1px solid var(--ll-tooltip-border)',
                        borderRadius: 8,
                        padding: '6px 10px',
                        fontSize: 12,
                        lineHeight: 1.35,
                        fontFamily: 'var(--ll-font)',
                        color: 'var(--ll-text)',
                        boxShadow: 'var(--ll-tooltip-shadow)',
                    }}
                >
                    {children}
                </div>,
                document.body,
            )}
        </>
    );
}

const MIN_HEIGHT_FIT_SIZE = 20;

// Tile-aware value sizing. In every mode the value only gets the height the
// card has left after its padding, the other rows (label, secondary, target,
// sparkline, comparisons) and the gaps between them, so a stacked card never
// outgrows its tile. `preset`/`custom` sizes act as a maximum (numbers also
// shrink to the card width; text keeps its truncate/wrap handling); `fit`
// grows to fill the width, capped at 60% of the card so the rest keeps room.
// Measures before paint on every render (content can change any row's
// height) and on card resize.
function useTileValueSize({ mode, maxSize, capWidth, reserve = 0 }) {
    const cardRef = useRef(null);
    const contentRef = useRef(null);
    const valueRef = useRef(null);
    const [size, setSize] = useState(null);
    const measureRef = useRef(() => {});
    const observerRef = useRef(null);

    measureRef.current = () => {
        const card = cardRef.current;
        const content = contentRef.current;
        const el = valueRef.current;
        if (!card || !content || !el) return;
        const prevSize = el.style.fontSize;
        const prevWhiteSpace = el.style.whiteSpace;
        el.style.fontSize = '100px';
        el.style.whiteSpace = 'nowrap';
        const w = el.scrollWidth;
        const h = el.offsetHeight;
        el.style.fontSize = prevSize;
        el.style.whiteSpace = prevWhiteSpace;
        if (!w || !h) return;

        const cardStyle = getComputedStyle(card);
        const innerH = card.clientHeight
            - parseFloat(cardStyle.paddingTop)
            - parseFloat(cardStyle.paddingBottom);
        const gap = parseFloat(getComputedStyle(content).rowGap) || 0;
        // Rows that may shrink under CSS (the sparkline) report their
        // requested height, so the value is budgeted against it and the
        // sparkline only gives way once the value hits its floor.
        let others = gap * Math.max(0, content.children.length - 1);
        for (const child of content.children) {
            if (child === el) continue;
            const requested = Number(child.dataset.requestedHeight);
            others += requested > 0 ? requested : child.offsetHeight;
        }
        // Room kept for a row this card does not draw (see `reserve` below).
        others += reserve;
        const byHeight = (100 * Math.max(0, innerH - others)) / h;
        const byWidth = (100 * content.clientWidth) / w;

        let next;
        if (mode === 'fit') {
            const fitHeight = Math.min(byHeight, (100 * Math.max(40, card.clientHeight * 0.6)) / h);
            next = Math.min(300, byWidth, Math.max(MIN_HEIGHT_FIT_SIZE, fitHeight));
        } else {
            const floor = Math.min(maxSize, MIN_HEIGHT_FIT_SIZE);
            next = Math.min(maxSize, Math.max(floor, byHeight), capWidth ? byWidth : Infinity);
        }
        next = Math.max(12, Math.floor(next));
        setSize((cur) => (cur !== null && Math.abs(cur - next) <= 1 ? cur : next));
    };

    useLayoutEffect(() => {
        measureRef.current();
        const card = cardRef.current;
        if (card && observerRef.current?.card !== card) {
            observerRef.current?.observer.disconnect();
            const observer = new ResizeObserver(() => measureRef.current());
            observer.observe(card);
            observerRef.current = { card, observer };
        }
    });
    useLayoutEffect(() => {
        // Web fonts can finish after the first measurement and change widths.
        document.fonts?.ready.then(() => measureRef.current()).catch(() => {});
        return () => {
            observerRef.current?.observer.disconnect();
            observerRef.current = null;
        };
    }, []);

    return { cardRef, contentRef, valueRef, size };
}

function ActionMenu({ x, y, items, onClose }) {
    return createPortal(
        <>
            <div
                onClick={onClose}
                style={{ position: 'fixed', inset: 0, zIndex: 999 }}
            />
            <div
                style={{
                    position: 'fixed',
                    left: x,
                    top: y,
                    zIndex: 1000,
                    background: 'var(--ld-surface, #fff)',
                    border: '1px solid var(--ld-border, #dee2e6)',
                    borderRadius: 'var(--ld-radius, 8px)',
                    boxShadow: 'var(--ld-shadow, 0 4px 12px rgba(0,0,0,0.12))',
                    minWidth: 180,
                    overflow: 'hidden',
                    fontFamily: 'var(--ld-font, sans-serif)',
                }}
            >
                {items.map((item) => (
                    <button
                        key={item.label}
                        onClick={() => {
                            item.onClick();
                            onClose();
                        }}
                        style={{
                            display: 'block',
                            width: '100%',
                            textAlign: 'left',
                            padding: '10px 14px',
                            background: 'none',
                            border: 'none',
                            fontSize: 13,
                            color: 'var(--ld-ink, #1a1b1e)',
                            cursor: 'pointer',
                        }}
                        onMouseEnter={(e) => {
                            e.currentTarget.style.background = 'var(--ld-purple-tint, #efedff)';
                        }}
                        onMouseLeave={(e) => {
                            e.currentTarget.style.background = 'none';
                        }}
                    >
                        {item.label}
                    </button>
                ))}
            </div>
        </>,
        document.body,
    );
}


function Chart() {
    const context = useVizContext();
    const { fieldMapping, rows, options, ready, underlyingData, drillDown, pointMenu } = context;

    const [menuState, setMenuState] = useState(null); // { x, y, sourceRow, metric, title }
    // Drawn size of the sparkline, so high/low labels hide when they cannot fit.
    const [sparkSize, setSparkSize] = useState({ width: 0, height: 0 });

    const valueField = fieldMapping['value'];
    const comparisonField = fieldMapping['comparisonValue'];
    const comparison2Field = fieldMapping['comparisonValue2'];
    const comparison3Field = fieldMapping['comparisonValue3'];
    const secondaryField = fieldMapping['secondary'];
    const targetField = fieldMapping['target'];
    const timeField = fieldMapping['time'];
    const sparklineMetricField = fieldMapping['sparklineMetric'] || valueField;

    const label = options['label'];
    const showLabel = options['showLabel'];
    const style = options['style'];
    const bigNumberSize = Number(options['bigNumberSize'] ?? 8);
    const alignment = options['alignment'] ?? 'left';
    const flexAlign = alignment === 'center' ? 'center' : alignment === 'right' ? 'flex-end' : 'flex-start';
    const sizeMode = options['sizeMode'] ?? 'preset';
    const customValueSize = Number(options['customValueSize'] ?? 64);
    const longTextHandling = options['longTextHandling'] ?? 'truncate';
    const valuePrefix = options['valuePrefix'] ?? '';
    const valueSuffix = options['valueSuffix'] ?? '';
    const valueColorOpt = options['valueColor'] || '';
    // 'latest' (default) shows the newest period's value; 'sum' / 'average'
    // reduce every row of the value metric instead.
    const valueAggregation = ['sum', 'average'].includes(options['valueAggregation'])
        ? options['valueAggregation']
        : 'latest';

    const fontFamily = FONT_STACKS[options['fontFamily']] ?? FONT_STACKS.inter;
    const valueFontWeight = Number(options['valueFontWeight'] ?? 600);
    const letterSpacing = LETTER_SPACINGS[options['letterSpacing']] ?? LETTER_SPACINGS.tight;
    const labelSize = Number(options['labelSize'] ?? 13);
    const labelColorOpt = options['labelColor'] || '';
    const labelTransform = options['labelTransform'] ?? 'uppercase';

    const backgroundMode = options['backgroundMode'] ?? 'theme';
    const backgroundColor = options['backgroundColor'] || '#7262ff';
    const backgroundColor2 = options['backgroundColor2'] || '#4f3fd6';
    const gradientDirection = options['gradientDirection'] ?? 'diagonal';
    const autoContrastText = options['autoContrastText'] ?? true;
    const showCardBorder = options['showCardBorder'] ?? true;
    const cardBorderColor = options['cardBorderColor'] || '';
    const cardBorderRadius = Number(options['cardBorderRadius'] ?? 8);
    const showCardShadow = options['showCardShadow'] ?? true;

    const cardPadding = Number(options['cardPadding'] ?? 20);
    const contentGap = Number(options['contentGap'] ?? 6);
    const outerMargin = Number(options['outerMargin'] ?? 0);
    const verticalAlign = options['verticalAlign'] ?? 'center';
    // `safe`: when the content is taller than the card it starts at the top
    // padding edge instead of overflowing both edges equally.
    const flexJustify = verticalAlign === 'top'
        ? 'flex-start'
        : verticalAlign === 'bottom' ? 'safe flex-end' : 'safe center';

    const secondaryLabel = options['secondaryLabel'] ?? '';
    const secondarySize = Number(options['secondarySize'] ?? 15);
    const secondaryColorOpt = options['secondaryColor'] || '';

    const showComparison = options['showComparison'];
    const comparisonFormat = options['comparisonFormat'];
    const comparisonLabel = options['comparisonLabel'];
    const flipColors = options['flipColors'];
    const positiveColor = options['positiveColor'] || DEFAULT_POSITIVE;
    const negativeColor = options['negativeColor'] || DEFAULT_NEGATIVE;
    const comparisonDecimalsOpt = Number(options['comparisonDecimals'] ?? -1);
    const comparisonDecimals = comparisonDecimalsOpt < 0 ? null : comparisonDecimalsOpt;
    const showComparisonArrow = options['showComparisonArrow'] ?? true;
    const reserveComparisonSpace = options['reserveComparisonSpace'] === true;
    const comparisonSize = Number(options['comparisonSize'] ?? 13);

    const targetDisplay = options['targetDisplay'] ?? 'both';
    const targetLabel = options['targetLabel'] ?? 'of target';
    const progressColor = options['progressColor'] || DEFAULT_SPARKLINE;
    // 'fixed' keeps the bar at 280px at most; 'full' lets it span the card.
    const progressWidth = options['progressWidth'] === 'full' ? 'full' : 'fixed';
    const progressHeightOpt = Number(options['progressHeight'] ?? 6);
    const progressHeight = Math.min(16, Math.max(4, Number.isFinite(progressHeightOpt) && progressHeightOpt > 0 ? progressHeightOpt : 6));

    const colorSparklineByTrend = options['colorSparklineByTrend'];
    const sparklineColorOpt = options['sparklineColor'] || DEFAULT_SPARKLINE;
    const showSparklineArea = options['showSparklineArea'];
    const sparklineStrokeWidth = Number(options['sparklineStrokeWidth'] ?? 2);
    const sparklineLength = Math.min(100, Math.max(10, Number(options['sparklineLength'] ?? 100)));
    const sparklinePosition = options['sparklinePosition'] ?? 'below';
    const sparklineCurve = options['sparklineCurve'] === 'linear'
        ? 'linear'
        : options['sparklineCurve'] === 'step'
            ? 'stepAfter'
            : 'monotone';
    const showHighLow = options['showHighLow'] === true;
    // 'field' (default): the mapped comparison field. 'previousPeriod': with
    // no comparison field mapped, the trend's latest point against the point
    // before it.
    const comparisonSource = options['comparisonSource'] === 'previousPeriod' ? 'previousPeriod' : 'field';
    const sparklineHeightOpt = Number(options['sparklineHeight'] ?? 0);
    // As the sparkline gets shorter it also gets taller, so it keeps roughly
    // the same visual footprint inside the tile instead of just shrinking away.
    const sparklineHeight = sparklineHeightOpt > 0
        ? sparklineHeightOpt
        : Math.round(56 * (100 / sparklineLength));

    const sorted = useMemo(() => {
        if (!timeField) return rows;
        return [...rows].sort((a, b) => {
            const av = getRaw(a, timeField);
            const bv = getRaw(b, timeField);
            return new Date(av).getTime() - new Date(bv).getTime();
        });
    }, [rows, timeField]);

    // Headline row: the last row whose value cell is actually present. A null
    // cell (e.g. the latest week has no payments) would render the host's ∅.
    const headlineIndex = useMemo(() => {
        if (!valueField) return sorted.length - 1;
        for (let i = sorted.length - 1; i >= 0; i -= 1) {
            const raw = getRaw(sorted[i], valueField);
            if (raw !== null && raw !== undefined) return i;
        }
        return -1;
    }, [sorted, valueField]);

    const latestRow = headlineIndex >= 0 ? sorted[headlineIndex] : null;

    const latestRaw = latestRow && valueField ? toFiniteNumber(getRaw(latestRow, valueField)) : null;

    // Sum / average over all rows. Only applies when there is more than one
    // numeric period; a single value or a text-valued field keeps the
    // latest-value rendering exactly as before.
    const aggregation = valueAggregation !== 'latest' && valueField && countNumeric(sorted, valueField) > 1
        ? valueAggregation
        : null;
    const aggregateRaw = aggregation ? aggregateField(sorted, valueField, aggregation) : null;
    const mainRaw = aggregation ? aggregateRaw : latestRaw;

    const aggregateFormatter = useMemo(() => {
        if (!aggregation || !valueField) return null;
        return deriveFormatter(sorted, valueField) ?? metadataFormatter(context.fields?.[valueField]?.format);
    }, [aggregation, sorted, valueField, context.fields]);

    // Compact formatting only applies to numeric values; a non-numeric value
    // falls back to the server-formatted text rather than a '–' placeholder.
    const mainFormatted = aggregation
        ? style === 'compact'
            ? compactFormat(mainRaw)
            : aggregateFormatter
                ? aggregateFormatter(mainRaw)
                : mainRaw.toLocaleString('en-US', { maximumFractionDigits: 2 })
        : latestRow && valueField
            ? style === 'compact' && mainRaw !== null
                ? compactFormat(mainRaw)
                : getFormatted(latestRow, valueField)
            : null;
    const mainDisplay = mainFormatted === null || mainFormatted === undefined
        ? null
        : `${valuePrefix}${mainFormatted}${valueSuffix}`;

    // Previous period: nearest earlier row with a present value cell.
    const previousRow = useMemo(() => {
        for (let i = headlineIndex - 1; i >= 0; i -= 1) {
            if (!valueField) return sorted[i];
            const raw = getRaw(sorted[i], valueField);
            if (raw !== null && raw !== undefined) return sorted[i];
        }
        return null;
    }, [sorted, valueField, headlineIndex]);

    // With sum/average the target is reduced the same way, so progress and
    // threshold rules compare like with like (total vs total target).
    const targetRaw = aggregation && targetField
        ? aggregateField(sorted, targetField, aggregation)
        : latestRow && targetField ? toFiniteNumber(getRaw(latestRow, targetField)) : null;

    // Non-numeric points are dropped rather than plotted as NaN; if fewer
    // than two numeric points remain the sparkline hides entirely
    // (hasSparkline below), so a text-valued field degrades to no trend line
    // instead of a broken one.
    const sparklineData = useMemo(() => {
        if (!timeField || !sparklineMetricField) return [];
        return sorted.flatMap((row) => {
            const y = toFiniteNumber(getRaw(row, sparklineMetricField));
            if (y === null) return [];
            return [{ x: getRaw(row, timeField), y, sourceRow: row }];
        });
    }, [sorted, timeField, sparklineMetricField]);

    const sparkDateLabel = useMemo(() => sparkDateLabeller(sparklineData), [sparklineData]);

    // "Previous point of the trend" comparison: the trend's latest point
    // against the one before it. No badge with fewer than two points, or when
    // the previous point is zero (no percentage to show).
    const trendChange = useMemo(() => {
        if (comparisonSource !== 'previousPeriod' || sparklineData.length < 2) return null;
        const latest = sparklineData[sparklineData.length - 1].y;
        const previous = sparklineData[sparklineData.length - 2].y;
        if (previous === 0) return null;
        const rawDiff = latest - previous;
        return {
            rawDiff,
            pctDiff: rawDiff / Math.abs(previous),
            sign: rawDiff > 0 ? 'positive' : rawDiff < 0 ? 'negative' : 'none',
        };
    }, [comparisonSource, sparklineData]);

    // Comparison rows: the first slot keeps the original semantics (mapped
    // field, else previous time-series point); slots 2–3 render only when
    // their field is mapped. Each diffs its raw value against the main value.
    // With sum/average there is no "previous period" for the big number, so
    // the automatic period-over-period fallback is dropped and each mapped
    // comparison metric is reduced the same way as the value. `trendComparisons`
    // always describe the latest period, which keeps the sparkline's trend color
    // identical in every mode.
    const buildComparisons = (basis, agg) => {
        if (!latestRow || basis === null) return [];
        const defs = [
            {
                key: 'comparisonValue',
                field: comparisonField && comparisonField !== valueField ? comparisonField : null,
                fallbackPrevious: true,
                label: comparisonSource === 'previousPeriod' ? comparisonLabel ?? 'vs previous period' : comparisonLabel,
                format: comparisonFormat,
            },
            {
                key: 'comparisonValue2',
                field: comparison2Field && comparison2Field !== valueField ? comparison2Field : null,
                fallbackPrevious: false,
                label: options['comparison2Label'] ?? '',
                format: options['comparison2Format'] ?? 'percentage',
            },
            {
                key: 'comparisonValue3',
                field: comparison3Field && comparison3Field !== valueField ? comparison3Field : null,
                fallbackPrevious: false,
                label: options['comparison3Label'] ?? '',
                format: options['comparison3Format'] ?? 'percentage',
            },
        ];
        return defs.flatMap((def) => {
            // Trend-based comparison: independent of the big number's
            // aggregation, and never the automatic fallback below.
            if (comparisonSource === 'previousPeriod' && def.fallbackPrevious && !def.field) {
                return trendChange ? [{ ...def, ...trendChange }] : [];
            }
            let comparisonRaw = null;
            if (def.field && agg) {
                comparisonRaw = aggregateField(sorted, def.field, agg);
            } else if (def.field) {
                comparisonRaw = toFiniteNumber(getRaw(latestRow, def.field));
            } else if (def.fallbackPrevious && !agg && previousRow && valueField) {
                comparisonRaw = toFiniteNumber(getRaw(previousRow, valueField));
            }
            if (comparisonRaw === null) return [];
            const rawDiff = basis - comparisonRaw;
            const pctDiff = comparisonRaw === 0 ? null : rawDiff / Math.abs(comparisonRaw);
            const sign = rawDiff > 0 ? 'positive' : rawDiff < 0 ? 'negative' : 'none';
            return [{ ...def, rawDiff, pctDiff, sign }];
        });
    };
    const comparisons = useMemo(
        () => buildComparisons(mainRaw, aggregation),
        // eslint-disable-next-line react-hooks/exhaustive-deps
        [latestRow, previousRow, mainRaw, aggregation, sorted, valueField, comparisonField, comparison2Field,
            comparison3Field, comparisonLabel, comparisonFormat, options, comparisonSource, trendChange],
    );
    const trendComparisons = useMemo(
        () => (aggregation ? buildComparisons(latestRaw, null) : comparisons),
        // eslint-disable-next-line react-hooks/exhaustive-deps
        [aggregation, comparisons, latestRow, previousRow, latestRaw, sorted, valueField, comparisonField,
            comparison2Field, comparison3Field, comparisonLabel, comparisonFormat, options, comparisonSource,
            trendChange],
    );

    // With the arrow shown, the arrow already says which way the number
    // moved, so the amount is written without its minus sign ("↓ 4.17%").
    function formatComparison(cmp) {
        const amount = (v) => (showComparisonArrow && cmp.sign !== 'none' ? Math.abs(v) : v);
        const pctStr = cmp.pctDiff === null
            ? null
            : `${(amount(cmp.pctDiff) * 100).toFixed(comparisonDecimals ?? 2)}%`;
        const rawStr = formatRawNumber(amount(cmp.rawDiff), comparisonDecimals);
        if (cmp.format === 'raw') return rawStr;
        if (cmp.format === 'both') return pctStr === null ? rawStr : `${pctStr} (${rawStr})`;
        return pctStr ?? rawStr;
    }

    // The host sends effective values, so a color still equal to its declared
    // default is the only detectable "not set by the user" state.
    const isExplicitColor = (value, fallback) =>
        Boolean(value) && String(value).trim().toLowerCase() !== fallback;
    const explicitPositive = isExplicitColor(options['positiveColor'], DEFAULT_POSITIVE);
    const explicitNegative = isExplicitColor(options['negativeColor'], DEFAULT_NEGATIVE);

    // Badge color for a comparison (after flipColors). On a dark custom
    // background, auto-contrast swaps the default sign colors for light tints
    // on a dark fill; explicitly chosen colors are kept as-is, the same way
    // an explicit label or value color beats auto-contrast.
    function comparisonBadge(sign) {
        const s = flipColors && sign === 'positive'
            ? 'negative'
            : flipColors && sign === 'negative' ? 'positive' : sign;
        const color = s === 'positive' ? positiveColor : s === 'negative' ? negativeColor : null;
        const explicit = s === 'positive' ? explicitPositive : s === 'negative' && explicitNegative;
        if (darkBackground && !explicit) {
            const tint = s === 'positive' ? DARK_BG_POSITIVE : s === 'negative' ? DARK_BG_NEGATIVE : null;
            return { sign: s, color: tint, text: tint ?? inkColor, fill: DARK_BG_BADGE_FILL };
        }
        return {
            sign: s,
            color,
            text: color ?? mutedColor,
            fill: color ? `color-mix(in srgb, ${color} 10%, transparent)` : 'transparent',
        };
    }

    const trendComparison = trendComparisons[0] ?? null;

    const sparklineColor = colorSparklineByTrend
        ? trendComparison?.sign === 'negative'
            ? negativeColor
            : trendComparison?.sign === 'positive'
                ? positiveColor
                : sparklineColorOpt
        : sparklineColorOpt;

    // Conditional formatting: two rules evaluated in order (rule 2 wins on
    // overlap). A blank threshold reads the mapped target field, so rules can
    // track a per-row goal instead of a static number.
    const conditional = useMemo(() => {
        if (mainRaw === null) return { text: null, background: null };
        const result = { text: null, background: null };
        for (const n of [1, 2]) {
            const op = options[`rule${n}Operator`] ?? 'off';
            if (op === 'off') continue;
            const thresholdText = String(options[`rule${n}Threshold`] ?? '').trim();
            const threshold = thresholdText === '' ? targetRaw : Number(thresholdText);
            if (threshold === null || Number.isNaN(threshold)) continue;
            const hit =
                (op === 'gte' && mainRaw >= threshold) ||
                (op === 'lte' && mainRaw <= threshold) ||
                (op === 'gt' && mainRaw > threshold) ||
                (op === 'lt' && mainRaw < threshold);
            if (!hit) continue;
            const color = options[`rule${n}Color`] || null;
            const apply = options[`rule${n}Apply`] ?? 'text';
            if (color && apply === 'background') result.background = color;
            else if (color) result.text = color;
        }
        return result;
    }, [mainRaw, targetRaw, options]);

    // Effective background: conditional rules > background mode > theme card.
    let cardBackground = null;
    if (conditional.background) {
        cardBackground = conditional.background;
    } else if (backgroundMode === 'solid') {
        cardBackground = backgroundColor;
    } else if (backgroundMode === 'gradient') {
        cardBackground =
            gradientDirection === 'radial'
                ? `radial-gradient(circle at 30% 20%, ${backgroundColor}, ${backgroundColor2})`
                : `linear-gradient(${
                    gradientDirection === 'bottom' ? '180deg' : gradientDirection === 'right' ? '90deg' : '135deg'
                }, ${backgroundColor}, ${backgroundColor2})`;
    }

    // On a custom dark background, flip the ink so text stays readable.
    const bgLuminance = cardBackground
        ? backgroundMode === 'gradient' && !conditional.background
            ? ((hexLuminance(backgroundColor) ?? 1) + (hexLuminance(backgroundColor2) ?? 1)) / 2
            : hexLuminance(conditional.background ?? backgroundColor) ?? 1
        : null;
    const darkBackground = autoContrastText && bgLuminance !== null && bgLuminance < 0.45;
    const inkColor = darkBackground ? '#ffffff' : 'var(--ld-ink, #1a1b1e)';
    const mutedColor = darkBackground ? 'rgba(255,255,255,0.78)' : 'var(--ld-gray-6, #868e96)';

    const valueColor = conditional.text || valueColorOpt || inkColor;
    const labelColor = labelColorOpt || mutedColor;
    const secondaryColor = secondaryColorOpt || mutedColor;

    // Tile-aware value sizing (#13538 long strings, #9077 delivery scaling):
    // the preset/custom size is the most the value grows to, never a size
    // that pushes the rest of the card out of the tile.
    const requestedValueSize = sizeMode === 'fit'
        ? BIG_NUMBER_SIZES[8]
        : sizeMode === 'custom'
            ? Math.min(300, Math.max(12, customValueSize))
            : BIG_NUMBER_SIZES[Math.min(10, Math.max(1, Math.round(bigNumberSize)))];
    // The number's size must not depend on whether this card draws a
    // sparkline, or two cards in equal tiles show different numbers. A card
    // without one budgets the height a sparkline row (plus its gap) would
    // take, so the same preset gives the same size either way. A sparkline
    // drawn behind the number takes no layout height, so nothing is kept.
    const sparklineBelow = sparklinePosition !== 'behind';
    // A card with a target but no sparkline already fills that room with its
    // progress bar and percent line. Keeping the whole sparkline's height free
    // on top of them left the number at its smallest size in an ordinary tile,
    // so only what the target rows do not use is kept free. The number then
    // has the same room as in a neighbouring card that draws a sparkline.
    const hasTargetRows = mainRaw !== null && targetRaw !== null && targetRaw !== 0;
    const targetRowsHeight = hasTargetRows
        ? (targetDisplay !== 'percent' ? progressHeight + contentGap : 0)
            + (targetDisplay !== 'bar' ? Math.ceil(comparisonSize * 1.5) + contentGap : 0)
        : 0;
    const { cardRef, contentRef, valueRef, size: tileValueSize } = useTileValueSize({
        mode: sizeMode,
        maxSize: requestedValueSize,
        capWidth: mainRaw !== null,
        reserve: sparklineBelow && sparklineData.length <= 1
            ? Math.max(0, sparklineHeight + 4 + contentGap - targetRowsHeight)
            : 0,
    });
    const valueFontSize = tileValueSize ?? requestedValueSize;

    // Labels support {field_id} templating resolved from the latest row (#6859).
    function resolveTemplate(template) {
        if (!template || !latestRow) return template;
        return template.replace(/\{([A-Za-z0-9_.]+)\}/g, (token, id) => {
            if (!(id in latestRow)) return token;
            const formatted = getFormatted(latestRow, id);
            return formatted === '' || formatted === undefined ? token : formatted;
        });
    }

    const fieldLabel = label ? resolveTemplate(label) : getFieldLabel(context, valueField);

    // The target label also takes {target} and {value}: the target and the
    // big number as the card shows them, so it can read "of 301 items". They
    // are filled in first; any other {field_id} resolves as in other labels.
    const targetFormatted = targetRaw === null
        ? null
        : style === 'compact'
            ? compactFormat(targetRaw)
            : aggregation || !latestRow || !targetField
                ? targetRaw.toLocaleString('en-US', { maximumFractionDigits: 2 })
                : getFormatted(latestRow, targetField) || targetRaw.toLocaleString('en-US', { maximumFractionDigits: 2 });
    function resolveTargetLabel(template) {
        if (!template) return template;
        const named = { target: targetFormatted, value: mainDisplay };
        return resolveTemplate(template.replace(/\{(target|value)\}/g, (token, name) => named[name] ?? token));
    }

    const secondaryDisplay = latestRow && secondaryField ? getFormatted(latestRow, secondaryField) : null;

    const targetPct = mainRaw !== null && targetRaw !== null && targetRaw !== 0
        ? mainRaw / targetRaw
        : null;
    const showTargetPercent = targetPct !== null && (targetDisplay === 'percent' || targetDisplay === 'both');
    const showTargetBar = targetPct !== null && (targetDisplay === 'bar' || targetDisplay === 'both');

    if (!ready) {
        return (
            <div style={emptyStyle}>Loading…</div>
        );
    }

    if (!valueField) {
        return (
            <div style={emptyStyle}>Map a value field to render this chart.</div>
        );
    }

    function buildMenuItems(sourceRow, metricName, title) {
        const items = [];
        if (underlyingData?.enabled) {
            items.push({
                label: 'View underlying data',
                onClick: () => {
                    underlyingData.open({ row: sourceRow, metric: metricName }).catch(() => {});
                },
            });
        }
        if (drillDown?.enabled) {
            items.push({
                label: `Drill into ${title}`,
                onClick: () => {
                    drillDown.open({ row: sourceRow, metric: metricName }).catch(() => {});
                },
            });
        }
        return items;
    }

    // Hosts with the native data-point menu own the whole menu (copy value,
    // underlying data, drill, cross-filters), built from the clicked source
    // row; older hosts fall back to the chart's own menu below.
    function openPointMenu(e, sourceRow, metricName) {
        if (!pointMenu?.enabled) return false;
        pointMenu.open({ x: e.clientX, y: e.clientY, row: sourceRow, metric: metricName }).catch(() => {});
        return true;
    }

    function onNumberClick(e) {
        if (!latestRow) return;
        if (openPointMenu(e, latestRow, 'value')) return;
        const items = buildMenuItems(latestRow, 'value', mainDisplay ?? 'value');
        if (items.length === 0) return;
        setMenuState({ x: e.clientX, y: e.clientY, items });
    }

    const hasSparkline = timeField && sparklineData.length > 1;
    const sparklineBehind = hasSparkline && sparklinePosition === 'behind';

    // Highest and lowest points of the sparkline, labelled in the card's
    // number format ("High 857.9M"). Skipped for a flat line, for a sparkline
    // drawn behind the number, and whenever the drawn sparkline is too small
    // for a label to fit.
    const sparkNumber = (point) => {
        const text = style === 'compact'
            ? compactFormat(point.y)
            : getFormatted(point.sourceRow, sparklineMetricField) || point.y.toLocaleString();
        return sparklineMetricField === valueField ? `${valuePrefix}${text}${valueSuffix}` : text;
    };
    let highLow = null;
    if (showHighLow && hasSparkline && !sparklineBehind) {
        let hi = 0;
        let lo = 0;
        sparklineData.forEach((point, i) => {
            if (point.y > sparklineData[hi].y) hi = i;
            if (point.y < sparklineData[lo].y) lo = i;
        });
        if (hi !== lo) {
            const font = `500 ${HIGH_LOW_FONT_PX}px ${cardRef.current ? getComputedStyle(cardRef.current).fontFamily : 'sans-serif'}`;
            const mark = (kind, word, index) => {
                const value = sparkNumber(sparklineData[index]);
                return { kind, word, value, index, width: textWidth(`${word} ${value}`, font) + 2 };
            };
            const marks = [mark('high', 'High', hi), mark('low', 'Low', lo)];
            const fits = sparkSize.height >= HIGH_LOW_MIN_HEIGHT
                && sparkSize.width >= HIGH_LOW_MIN_WIDTH
                && marks.every((m) => m.width + 4 <= sparkSize.width);
            if (fits) highLow = marks;
        }
    }
    const highLowDot = (props) => {
        const { key, cx, cy, index } = props;
        const mark = highLow.find((m) => m.index === index);
        if (!mark || !Number.isFinite(cx) || !Number.isFinite(cy)) return <g key={key} />;
        // Keep the whole label inside the sparkline's width.
        const half = mark.width / 2;
        const x = Math.min(Math.max(cx, half + 2), sparkSize.width - half - 2);
        const y = mark.kind === 'high' ? cy - 6 : cy + HIGH_LOW_FONT_PX + 4;
        return (
            <g key={key} className={`ld-sparkline-mark ld-sparkline-${mark.kind}`} style={{ pointerEvents: 'none' }}>
                <circle cx={cx} cy={cy} r={2.5} fill={sparklineColor} />
                <text
                    x={x}
                    y={y}
                    textAnchor="middle"
                    style={{ fontSize: HIGH_LOW_FONT_PX, fontWeight: 500, fill: mutedColor }}
                >
                    {mark.word}{' '}
                    <tspan style={{ fill: inkColor, fontWeight: 600 }}>{mark.value}</tspan>
                </text>
            </g>
        );
    };

    // Room kept on every side of the plot. With no value axis the scale starts
    // at zero, so a trend that dips to zero (or peaks at the scale's top) puts
    // the middle of its line exactly on the plot's edge; with no margin there,
    // half the stroke fell outside the drawing and the troughs looked shaved
    // flat. The room covers half the stroke and the hover dot (3px radius plus
    // its outline).
    const sparkEdge = Math.max(5, Math.ceil(sparklineStrokeWidth / 2) + 2);
    const sparklineChart = hasSparkline && (
        <ResponsiveContainer
            width="100%"
            height="100%"
            onResize={(width, height) =>
                setSparkSize((cur) => (cur.width === width && cur.height === height ? cur : { width, height }))
            }
        >
            <AreaChart
                data={sparklineData}
                margin={highLow
                    ? { top: HIGH_LOW_ROOM, right: sparkEdge, bottom: HIGH_LOW_ROOM, left: sparkEdge }
                    : { top: sparkEdge, right: sparkEdge, bottom: sparkEdge, left: sparkEdge }}
            >
                <defs>
                    <linearGradient id="sparklineFill" x1="0" y1="0" x2="0" y2="1">
                        <stop offset="0%" stopColor={sparklineColor} stopOpacity={0.25} />
                        <stop offset="100%" stopColor={sparklineColor} stopOpacity={0} />
                    </linearGradient>
                </defs>
                <Tooltip
                    cursor={false}
                    // The chart's own tooltip box stays empty; SparkTooltip
                    // draws on the page so the short sparkline cannot clip it.
                    wrapperStyle={{ visibility: 'hidden' }}
                    content={({ active, payload, coordinate }) => {
                        if (!active || !payload?.length) return null;
                        const d = payload[0].payload;
                        const date = sparkDateLabel(sparklineData.indexOf(d), getFormatted(d.sourceRow, timeField));
                        return (
                            <SparkTooltip coordinate={coordinate}>
                                {date !== '' && (
                                    <div className="ld-sparkline-tooltip-date" style={{ fontSize: 11, color: 'var(--ll-text-muted)' }}>
                                        {date}
                                    </div>
                                )}
                                <div className="ld-sparkline-tooltip-value" style={{ fontWeight: 600 }}>
                                    {style === 'compact' ? compactFormat(d.y) : d.y.toLocaleString()}
                                </div>
                            </SparkTooltip>
                        );
                    }}
                />
                <Area
                    type={sparklineCurve}
                    dataKey="y"
                    stroke={sparklineColor}
                    strokeWidth={sparklineStrokeWidth}
                    fill={showSparklineArea ? 'url(#sparklineFill)' : 'transparent'}
                    dot={highLow ? highLowDot : false}
                    activeDot={{
                        r: 3,
                        onClick: (e, payload) => {
                            const d = payload?.payload;
                            if (!d) return;
                            const metricName = sparklineMetricField === valueField ? 'value' : 'sparklineMetric';
                            if (openPointMenu(e, d.sourceRow, metricName)) return;
                            const items = buildMenuItems(
                                d.sourceRow,
                                metricName,
                                style === 'compact' ? compactFormat(d.y) : String(d.y),
                            );
                            if (items.length === 0) return;
                            setMenuState({ x: e.clientX, y: e.clientY, items });
                        },
                    }}
                    isAnimationActive={false}
                />
            </AreaChart>
        </ResponsiveContainer>
    );

    // Truncate/wrap handling is for long STRING values (#13538); numeric
    // values keep the original unconstrained rendering — constrain those with
    // auto-fit sizing instead.
    const isNumericValue = mainRaw !== null;
    const valueOverflowStyle = sizeMode === 'fit'
        ? { whiteSpace: 'nowrap' }
        : isNumericValue
            ? {}
            : longTextHandling === 'wrap'
                ? { overflowWrap: 'anywhere' }
                : {
                    maxWidth: '100%',
                    whiteSpace: 'nowrap',
                    overflow: 'hidden',
                    textOverflow: 'ellipsis',
                };

    return (
        <div style={{ height: '100vh', width: '100%', display: 'flex', fontFamily }}>
            <div
                className="ld-card"
                ref={cardRef}
                style={{
                    flex: 1,
                    display: 'flex',
                    flexDirection: 'column',
                    justifyContent: flexJustify,
                    alignItems: flexAlign,
                    textAlign: alignment,
                    gap: contentGap,
                    padding: cardPadding,
                    margin: outerMargin,
                    borderRadius: cardBorderRadius,
                    position: 'relative',
                    overflow: 'hidden',
                    minWidth: 0,
                    ...(cardBackground ? { background: cardBackground } : {}),
                    ...(showCardBorder
                        ? cardBorderColor
                            ? { border: `1px solid ${cardBorderColor}` }
                            : {}
                        : { border: 'none' }),
                    ...(showCardShadow ? {} : { boxShadow: 'none' }),
                }}
            >
                {sparklineBehind && (
                    <div style={{ position: 'absolute', inset: 0, opacity: 0.6, pointerEvents: 'none' }}>
                        {sparklineChart}
                    </div>
                )}
                <div
                    ref={contentRef}
                    style={{
                        position: 'relative',
                        zIndex: 1,
                        display: 'flex',
                        flexDirection: 'column',
                        alignItems: flexAlign,
                        gap: contentGap,
                        width: '100%',
                        minWidth: 0,
                        // Bounded by the card so, once the value is at its
                        // floor, the sparkline row shrinks instead of the
                        // bottom rows spilling past the padding.
                        minHeight: 0,
                    }}
                >
                    {showLabel && (
                        <div
                            className="ld-metric-label"
                            style={{
                                fontSize: labelSize,
                                color: labelColor,
                                ...(labelTransform === 'none' ? { textTransform: 'none', letterSpacing: 0 } : {}),
                            }}
                        >
                            {fieldLabel}
                        </div>
                    )}
                    <div
                        className="ld-metric"
                        ref={valueRef}
                        onClick={onNumberClick}
                        title={!isNumericValue && longTextHandling === 'truncate' && sizeMode !== 'fit' ? String(mainDisplay ?? '') : undefined}
                        style={{
                            cursor: pointMenu?.enabled || underlyingData?.enabled || drillDown?.enabled ? 'pointer' : 'default',
                            fontSize: valueFontSize,
                            flexShrink: 0,
                            fontWeight: valueFontWeight,
                            letterSpacing,
                            lineHeight: 1.15,
                            color: valueColor,
                            ...valueOverflowStyle,
                        }}
                    >
                        {mainDisplay ?? '–'}
                    </div>
                    {secondaryDisplay !== null && (
                        <div style={{ fontSize: secondarySize, color: secondaryColor, fontWeight: 500 }}>
                            {secondaryDisplay}
                            {secondaryLabel ? ` ${resolveTemplate(secondaryLabel)}` : ''}
                        </div>
                    )}
                    {showTargetBar && (
                        <div
                            className="ld-progress"
                            style={{
                                width: '100%',
                                maxWidth: progressWidth === 'full' ? undefined : 280,
                                height: progressHeight,
                                flexShrink: 0,
                                borderRadius: progressHeight / 2,
                                background: darkBackground ? 'rgba(255,255,255,0.25)' : 'var(--ld-gray-2, #e9ecef)',
                                overflow: 'hidden',
                            }}
                        >
                            <div
                                className="ld-progress-fill"
                                style={{
                                    width: `${Math.min(100, Math.max(0, targetPct * 100))}%`,
                                    height: '100%',
                                    borderRadius: progressHeight / 2,
                                    background: darkBackground ? '#ffffff' : progressColor,
                                }}
                            />
                        </div>
                    )}
                    {showTargetPercent && (
                        <div className="ld-target-text" style={{ fontSize: comparisonSize, color: mutedColor }}>
                            <span style={{ fontWeight: 600, color: darkBackground ? '#ffffff' : 'var(--ld-ink, #1a1b1e)' }}>
                                {`${Math.round(targetPct * 100)}%`}
                            </span>{' '}
                            {resolveTargetLabel(targetLabel)}
                        </div>
                    )}
                    {!sparklineBehind && hasSparkline && (
                        <div
                            data-requested-height={sparklineHeight + 4}
                            style={{
                                height: sparklineHeight,
                                minHeight: Math.min(sparklineHeight, 16),
                                flexShrink: 1,
                                width: `${sparklineLength}%`,
                                margin: '4px 0 0 -4px',
                            }}
                        >
                            {sparklineChart}
                        </div>
                    )}
                    {reserveComparisonSpace && !(showComparison && comparisons.length > 0) && (
                        // An empty line the height of a comparison row, so a card
                        // without a badge lays out like its neighbours with one.
                        <div
                            className="ld-comparison-space"
                            aria-hidden="true"
                            style={{ fontSize: comparisonSize, display: 'flex', visibility: 'hidden' }}
                        >
                            <span style={{ lineHeight: 1.4, padding: '1px 9px', border: '1px solid transparent', fontWeight: 600 }}>0</span>
                        </div>
                    )}
                    {showComparison && comparisons.map((cmp) => {
                        const badge = comparisonBadge(cmp.sign);
                        return (
                            <div
                                key={cmp.key}
                                className="ld-comparison"
                                style={{
                                    fontSize: comparisonSize,
                                    display: 'flex',
                                    alignItems: 'center',
                                    justifyContent: flexAlign,
                                    gap: 6,
                                    minWidth: 0,
                                    maxWidth: '100%',
                                }}
                            >
                                {/* Pill chrome matches the built-in big-number comparison
                                    badge: fully rounded, quiet 1px border, tinted only when
                                    a semantic sign color applies. */}
                                <span
                                    className="ld-comparison-badge"
                                    style={{
                                        display: 'inline-flex',
                                        alignItems: 'center',
                                        // In a narrow card the label gives way
                                        // (ellipsis below), never the badge.
                                        flexShrink: 0,
                                        whiteSpace: 'nowrap',
                                        color: badge.text,
                                        fontWeight: 600,
                                        lineHeight: 1.4,
                                        padding: '1px 9px',
                                        borderRadius: 100,
                                        border: badge.color
                                            ? `1px solid color-mix(in srgb, ${badge.color} 35%, transparent)`
                                            : `1px solid ${darkBackground ? 'rgba(255,255,255,0.3)' : 'var(--ld-border, #dee2e6)'}`,
                                        background: badge.fill,
                                    }}
                                >
                                    {/* The arrow follows the real direction; only the
                                        color follows "Flip comparison colors". */}
                                    {showComparisonArrow
                                        ? cmp.sign === 'positive' ? '↑ ' : cmp.sign === 'negative' ? '↓ ' : ''
                                        : ''}
                                    {formatComparison(cmp)}
                                </span>
                                {cmp.label && (
                                    <span
                                        className="ld-comparison-label"
                                        title={resolveTemplate(cmp.label)}
                                        style={{
                                            color: mutedColor,
                                            minWidth: 0,
                                            overflow: 'hidden',
                                            textOverflow: 'ellipsis',
                                            whiteSpace: 'nowrap',
                                        }}
                                    >
                                        {resolveTemplate(cmp.label)}
                                    </span>
                                )}
                            </div>
                        );
                    })}
                </div>
            </div>
            {menuState && (
                <ActionMenu
                    x={menuState.x}
                    y={menuState.y}
                    items={menuState.items}
                    onClose={() => setMenuState(null)}
                />
            )}
        </div>
    );
}

// Rendered directly on the transparent page canvas (no .ld-card behind it),
// so unlike other muted text in this file this can't use --ld-gray-6
// (--ll-text-muted is scheme-invariant #71717a) — --ll-text keeps it
// readable against a dark host tile.
const emptyStyle = {
    height: '100vh',
    width: '100%',
    display: 'flex',
    alignItems: 'center',
    justifyContent: 'center',
    color: 'var(--ll-text, #52525b)',
    fontFamily: 'var(--ld-font, sans-serif)',
    fontSize: 13,
    textAlign: 'center',
    padding: 24,
};

function App() {
    return <Chart />;
}

export default App;
