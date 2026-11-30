// Derives a number formatter from one host cell (raw + formatted), so values
// with no host cell — axis ticks, stack totals, reference lines — can match
// the semantic layer's formatting (currency, percent, decimals).

const NUMBER_TOKEN = /\d[\d,\s']*(?:\.\d+)?|\.\d+/g;

// Lightdash percent formats scale raw fractions by 100 (0.15 → "15.0%").
const SCALES = [1, 100];

export const deriveValueFormatter = (
    raw: unknown,
    formatted: unknown,
): ((value: unknown) => string) | null => {
    const n =
        typeof raw === 'number'
            ? raw
            : typeof raw === 'string' && raw.trim() !== ''
              ? Number(raw)
              : NaN;
    if (typeof formatted !== 'string' || formatted === '' || !Number.isFinite(n)) return null;
    for (const match of formatted.matchAll(NUMBER_TOKEN)) {
        const token = match[0];
        const dot = token.indexOf('.');
        const decimals = dot === -1 ? 0 : token.length - dot - 1;
        if (decimals > 10) continue;
        const tokenValue = Number(token.replace(/[,\s']/g, ''));
        if (!Number.isFinite(tokenValue)) continue;
        // The token must equal |raw| (possibly percent-scaled) after rounding
        // to its own precision; otherwise the format isn't derivable from it.
        const scale = SCALES.find((s) => Math.abs(tokenValue - Math.abs(n) * s) <= 0.5 * 10 ** -decimals + 1e-9);
        if (scale === undefined) continue;
        let prefix = formatted.slice(0, match.index ?? 0);
        const suffix = formatted.slice((match.index ?? 0) + token.length);
        if (n < 0) {
            // The sign must sit in the prefix ("-US$15" / "US$-15"); formats
            // marking negatives another way (parentheses) aren't derivable.
            if (prefix.endsWith('-')) prefix = prefix.slice(0, -1);
            else if (prefix.startsWith('-')) prefix = prefix.slice(1);
            else continue;
        }
        // A bare unformatted number carries no host styling worth copying —
        // callers keep their current raw presentation (compact ticks).
        if (prefix === '' && suffix === '' && decimals === 0 && scale === 1) return null;
        return (value: unknown) => {
            if (typeof value !== 'number' || !Number.isFinite(value)) return String(value ?? '');
            const abs = Math.abs(value * scale).toLocaleString(undefined, {
                minimumFractionDigits: decimals,
                maximumFractionDigits: decimals,
            });
            return `${value < 0 ? '-' : ''}${prefix}${abs}${suffix}`;
        };
    }
    return null;
};
