// Density layout for hand-rolled categorical axes (see "Category axis
// density" in theme/lightdash-library/instructions/lightdash-library-guide.md).
// Dependency-free and deterministic so charts can vendor it verbatim, the way
// valueFormat travels between charts. Text widths are estimated (~0.62px per
// character per px of font size, Inter at weight 500) rather than measured, so
// the same inputs always produce the same layout.

const CHAR_WIDTH_RATIO = 0.62;

const truncate = (text, max) =>
    text.length > max ? `${text.slice(0, max - 1)}…` : text;

/**
 * Plan which category labels a hand-rolled axis can draw without overlap.
 *
 * @param {object} opts
 * @param {string[]} opts.labels categories in draw order
 * @param {number} opts.axisLength pixels along the category axis
 * @param {number} [opts.fontSize=11.5] tick label font size
 * @param {'horizontal'|'vertical'} [opts.orientation='horizontal']
 *   horizontal: labels sit along a bottom axis (width-constrained);
 *   vertical: labels stack along a left axis (line-height-constrained).
 * @param {number} [opts.maxChars=18] truncation cap; full text stays on hover
 * @param {number} [opts.gap=8] minimum clear space between drawn labels
 * @param {boolean} [opts.allowRotate=true] permit 45° rotation before thinning
 * @returns {{ rotate: boolean, step: number,
 *   ticks: Array<{ index: number, label: string, full: string, truncated: boolean }> }}
 *   `ticks` always includes the first and last category; when the last would
 *   collide with the previous drawn tick, the previous one is dropped.
 */
export function categoryAxisLayout({
    labels,
    axisLength,
    fontSize = 11.5,
    orientation = 'horizontal',
    maxChars = 18,
    gap = 8,
    allowRotate = true,
}) {
    const n = labels.length;
    if (!n || !(axisLength > 0)) return { rotate: false, step: 1, ticks: [] };

    const shortLabels = labels.map((l) => truncate(String(l ?? ''), maxChars));
    const slot = axisLength / n;
    const lineHeight = fontSize * 1.3;

    let rotate = false;
    let needed;
    if (orientation === 'horizontal') {
        const maxWidth = Math.max(...shortLabels.map((l) => l.length * fontSize * CHAR_WIDTH_RATIO));
        needed = maxWidth + gap;
        // Rotating to 45° means each label only needs ~a line height of axis
        // room — do that before thinning any labels away.
        if (needed > slot && allowRotate) {
            rotate = true;
            needed = lineHeight + gap;
        }
    } else {
        needed = lineHeight + gap / 2;
    }

    const step = Math.max(1, Math.ceil(needed / slot));
    const drawn = [];
    for (let i = 0; i < n; i += step) drawn.push(i);
    // The last category is always labeled: it anchors the axis range (think
    // "first and last date"). Drop its neighbor instead of colliding.
    if (drawn[drawn.length - 1] !== n - 1) {
        if (n - 1 - drawn[drawn.length - 1] < step) drawn.pop();
        drawn.push(n - 1);
    }

    return {
        rotate,
        step,
        ticks: drawn.map((index) => ({
            index,
            label: shortLabels[index],
            full: String(labels[index] ?? ''),
            truncated: shortLabels[index] !== String(labels[index] ?? ''),
        })),
    };
}
