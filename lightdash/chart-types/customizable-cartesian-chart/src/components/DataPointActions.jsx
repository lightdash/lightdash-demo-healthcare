export function ActionMenu({ x, y, items, onClose }) {
    return (
        <div style={{ position: 'fixed', inset: 0, zIndex: 999 }} onClick={onClose}>
            <div
                className="chart-tooltip-surface"
                style={{
                    position: 'fixed',
                    left: Math.min(x, window.innerWidth - 220),
                    top: Math.min(y, window.innerHeight - 40 * items.length - 16),
                    fontSize: 13,
                    overflow: 'hidden',
                    padding: 4,
                }}
                onClick={(e) => e.stopPropagation()}
            >
                {items.map((item) => (
                    <div
                        key={item.label}
                        onClick={() => {
                            item.onSelect();
                            onClose();
                        }}
                        style={{ padding: '7px 12px', cursor: 'pointer', borderRadius: 4, whiteSpace: 'nowrap' }}
                        onMouseEnter={(e) => (e.currentTarget.style.background = 'var(--muted)')}
                        onMouseLeave={(e) => (e.currentTarget.style.background = 'transparent')}
                    >
                        {item.label}
                    </div>
                ))}
            </div>
        </div>
    );
}

