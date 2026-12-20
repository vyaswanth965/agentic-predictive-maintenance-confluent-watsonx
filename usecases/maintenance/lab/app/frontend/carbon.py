"""IBM Carbon Design System tokens and CSS injected into the Streamlit dashboard.

Values follow DESIGN.md: white canvas, Gray 100 text, Blue 60 accent, 0px
radius, flat cards, Plex Sans/Mono typography, bottom-border inputs.
"""

# Carbon data-viz palette (Categorical 14), used in order across machines.
DATA_VIZ_COLORS = [
    "#8a3ffc",  # purple 60
    "#33b1ff",  # cyan 40
    "#007d79",  # teal 60
    "#ff7eb6",  # magenta 40
    "#fa4d56",  # red 50
    "#fff1f1",  # red 10 (fallback; rarely used)
    "#6fdc8c",  # green 30
    "#4589ff",  # blue 50
    "#d12771",  # magenta 60
    "#d2a106",  # yellow 40
]

CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;600&family=IBM+Plex+Sans:wght@300;400;600&display=swap');

:root {
    --cds-background: #ffffff;
    --cds-layer-01:   #f4f4f4;
    --cds-layer-02:   #e0e0e0;
    --cds-layer-hover:#e8e8e8;
    --cds-text-primary:   #161616;
    --cds-text-secondary: #525252;
    --cds-text-placeholder:#6f6f6f;
    --cds-border-subtle:  #c6c6c6;
    --cds-link-primary:       #0f62fe;
    --cds-link-primary-hover: #0043ce;
    --cds-button-primary:         #0f62fe;
    --cds-button-primary-hover:   #0353e9;
    --cds-button-primary-active:  #002d9c;
    --cds-support-error:   #da1e28;
    --cds-support-success: #24a148;
    --cds-support-warning: #f1c21b;
    --cds-focus:       #0f62fe;
    --cds-focus-inset: #ffffff;
    --cds-dark-bg:     #161616;
    --cds-dark-text:   #f4f4f4;
}

html, body, [class*="css"] {
    font-family: 'IBM Plex Sans', Helvetica, Arial, sans-serif !important;
    color: var(--cds-text-primary);
    background: var(--cds-background);
}

code, pre, .cds-mono {
    font-family: 'IBM Plex Mono', Menlo, Courier, monospace !important;
    letter-spacing: 0.16px;
    font-size: 0.875rem;
}

.stApp { background: var(--cds-background); }

/* Streamlit renders a fixed header (hamburger, status indicator) that sits
 * on top of the page and overlaps our masthead. Hide it and drop the top
 * toolbar, then tighten block padding so our masthead reaches the top edge. */
header[data-testid="stHeader"] { display: none !important; }
div[data-testid="stToolbar"]    { display: none !important; }
div[data-testid="stDecoration"] { display: none !important; }

.block-container {
    padding-top: 0 !important;
    padding-bottom: 2rem;
}

h1, h2, h3 { font-weight: 300 !important; letter-spacing: 0; color: var(--cds-text-primary); }
h4, h5     { font-weight: 600 !important; letter-spacing: 0; color: var(--cds-text-primary); }
h1 { font-size: 2.625rem !important; line-height: 1.19; }
h2 { font-size: 2.0rem   !important; line-height: 1.25; }
h3 { font-size: 1.5rem   !important; line-height: 1.33; }
h4 { font-size: 1.25rem  !important; line-height: 1.40; }
h5 { font-size: 1.0rem   !important; line-height: 1.50; }

.cds-caption {
    font-size: 0.75rem;
    letter-spacing: 0.32px;
    color: var(--cds-text-secondary);
    text-transform: none;
}

.cds-masthead {
    background: var(--cds-dark-bg);
    color: var(--cds-dark-text);
    height: 48px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 0 16px;
    /* Bleed the masthead to all four viewport edges of the main column.
     * block-container adds its own horizontal padding; negate it. */
    margin: 0 -2rem 1rem -2rem;
    font-size: 0.875rem;
    letter-spacing: 0.16px;
}
.cds-masthead .cds-wordmark {
    font-weight: 600;
}
.cds-masthead .cds-status-pill {
    background: var(--cds-support-success);
    color: #ffffff;
    padding: 4px 12px;
    font-size: 0.75rem;
    letter-spacing: 0.32px;
}

div.stButton > button {
    background: var(--cds-button-primary);
    color: #ffffff;
    border: 1px solid transparent;
    border-radius: 0 !important;
    height: 48px;
    padding: 14px 15px;
    font-family: 'IBM Plex Sans', sans-serif;
    font-size: 0.875rem;
    font-weight: 400;
    letter-spacing: 0.16px;
    transition: background 120ms ease;
}
div.stButton > button:hover { background: var(--cds-button-primary-hover); }
div.stButton > button:active { background: var(--cds-button-primary-active); }
div.stButton > button:focus {
    outline: 2px solid var(--cds-focus);
    outline-offset: -4px;
    box-shadow: inset 0 0 0 1px var(--cds-focus-inset);
}
div.stButton > button[kind="secondary"] {
    background: #393939;
}

input, .stTextInput input,
.stSelectbox div[data-baseweb="select"] > div,
.stNumberInput input {
    background: var(--cds-layer-01) !important;
    color: var(--cds-text-primary) !important;
    border: none !important;
    border-radius: 0 !important;
    border-bottom: 2px solid transparent !important;
    padding: 0 16px !important;
    height: 40px !important;
    font-family: 'IBM Plex Sans', sans-serif !important;
    font-size: 0.875rem !important;
}
.stTextArea textarea {
    background: var(--cds-layer-01) !important;
    color: var(--cds-text-primary) !important;
    border: none !important;
    border-radius: 0 !important;
    border-bottom: 2px solid transparent !important;
    padding: 8px 16px !important;
    height: auto !important;
    font-family: 'IBM Plex Mono', Menlo, monospace !important;
    font-size: 0.8125rem !important;
}
input:focus, textarea:focus,
.stSelectbox div[data-baseweb="select"] > div:focus-within {
    border-bottom: 2px solid var(--cds-focus) !important;
    outline: none !important;
}

[data-testid="stMetricValue"] {
    font-family: 'IBM Plex Sans', sans-serif;
    font-weight: 300;
    font-size: 2rem;
    color: var(--cds-text-primary);
}
[data-testid="stMetricLabel"] {
    font-size: 0.75rem;
    letter-spacing: 0.32px;
    color: var(--cds-text-secondary);
    text-transform: none;
}

[data-testid="stSidebar"] {
    background: var(--cds-layer-01);
    border-right: 1px solid var(--cds-border-subtle);
}

/* Lock the sidebar open — the Demo controls (Inject / Clear / Reset) live
 * there and the demo breaks if a user accidentally collapses them. Force
 * visibility + position so narrow viewports or leftover collapsed state
 * can't hide it, then hide only the collapse chevron. The expand button
 * stays visible as a safety net in case Streamlit collapses it anyway. */
[data-testid="stSidebar"] {
    visibility: visible !important;
    transform: none !important;
    margin-left: 0 !important;
    min-width: 300px !important;
    width: 300px !important;
}
[data-testid="stSidebarCollapseButton"] {
    display: none !important;
}

.cds-card {
    background: var(--cds-layer-01);
    padding: 16px;
    border: none;
    border-radius: 0;
}
.cds-card + .cds-card { margin-top: 1px; }

.cds-machine-pill {
    display: inline-block;
    font-size: 0.875rem;
    font-weight: 600;
    padding: 4px 12px;
    margin-right: 8px;
    border-radius: 0;
    border-left: 4px solid var(--cds-support-success);
    background: var(--cds-layer-01);
    color: var(--cds-text-primary);
}
.cds-machine-pill.alert {
    border-left-color: var(--cds-support-error);
    color: var(--cds-support-error);
}
.cds-machine-meta {
    font-size: 0.75rem;
    letter-spacing: 0.32px;
    color: var(--cds-text-secondary);
    margin-right: 16px;
}

/* Machine filter: left-border accent + status chip (Carbon pastel) */
.cds-machine-status {
    padding: 6px 10px;
    margin: -4px 0 22px 0;          /* tight to the button, generous gap to next machine */
    border-left: 4px solid var(--cds-border-subtle);
    background: var(--cds-background);
    font-size: 0.75rem;
    line-height: 1.4;
}
.cds-machine-status.ok    { border-left-color: #6fdc8c; }
.cds-machine-status.alert { border-left-color: #fa4d56; background: #fff1f1; }

.cds-machine-header {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-bottom: 4px;
}

.cds-machine-ref {
    font-size: 0.75rem;
    font-weight: 600;
    color: var(--cds-text-primary);
    letter-spacing: 0.16px;
}

.cds-machine-values {
    display: block;
    color: var(--cds-text-secondary);
    letter-spacing: 0.32px;
    font-family: 'IBM Plex Mono', Menlo, monospace;
    overflow-wrap: anywhere;
}

.cds-status-chip {
    display: inline-block;
    padding: 2px 10px;
    font-size: 0.6875rem;
    font-weight: 600;
    letter-spacing: 0.32px;
    text-transform: uppercase;
    border-radius: 0;
    font-family: 'IBM Plex Sans', sans-serif;
    white-space: nowrap;
}
.cds-status-chip.ok {
    background: #defbe6;
    color:      #0e6027;
}
.cds-status-chip.alert {
    background: #ffd7d9;
    color:      #a2191f;
    animation:  cds-pulse 2s ease-in-out infinite;
}

@keyframes cds-pulse {
    0%, 100% { opacity: 1; }
    50%      { opacity: 0.72; }
}

/* Investigator chat embed — pinned to a 420x640 box at bottom-right.
 *
 * Earlier we tried a full-viewport transparent iframe so the IBM widget's
 * own fixed-position bubble would anchor at the browser's bottom-right.
 * That worked in Playwright but in practice the IBM widget paints an
 * opaque full-viewport overlay on mount, hiding the dashboard. A corner
 * box contains the paint to a known region, clicks outside hit the
 * dashboard directly, and the launcher still lands at visual bottom-right. */
iframe[src*="/chat.html"] {
    position: fixed !important;
    bottom: 16px !important;
    right: 16px !important;
    width: 420px !important;
    height: 640px !important;
    max-height: 85vh !important;
    max-width:  92vw !important;
    border: 0 !important;
    background: transparent !important;
    z-index: 9999 !important;
}

/* Collapse the Streamlit wrapper so it doesn't reserve layout space where
 * the chat used to render inline. */
div:has(> iframe[src*="/chat.html"]) {
    position: fixed !important;
    bottom: 16px !important;
    right: 16px !important;
    width: 420px !important;
    height: 640px !important;
    max-height: 85vh !important;
    max-width:  92vw !important;
    margin: 0 !important;
    padding: 0 !important;
    z-index: 9999 !important;
}

.cds-log { font-family: 'IBM Plex Mono', Menlo, monospace; font-size: 0.8125rem; line-height: 1.5; }
.cds-log-alert   { color: var(--cds-support-error); }
.cds-log-action  { color: var(--cds-link-primary); }
.cds-log-detail  { color: var(--cds-text-secondary); padding-left: 16px; }
.cds-log-separator { border-top: 1px solid var(--cds-border-subtle); margin: 6px 0; }

.cds-tag {
    display: inline-block;
    background: #edf5ff;
    color: var(--cds-link-primary);
    padding: 4px 8px;
    border-radius: 24px;
    font-size: 0.75rem;
    font-weight: 400;
}
.cds-tag.ok  { background: #defbe6; color: #0e6027; }
.cds-tag.err { background: #fff1f1; color: var(--cds-support-error); }

.cds-chat {
    background: var(--cds-background);
    display: flex;
    flex-direction: column;
    gap: 8px;
    max-height: 520px;
    overflow-y: auto;
    padding: 8px 0;
}
.cds-chat-user, .cds-chat-assistant {
    padding: 12px 16px;
    font-size: 0.875rem;
    line-height: 1.5;
    max-width: 90%;
    border-radius: 0;
}
.cds-chat-user {
    background: var(--cds-link-primary);
    color: #ffffff;
    align-self: flex-end;
}
.cds-chat-assistant {
    background: var(--cds-layer-01);
    color: var(--cds-text-primary);
    align-self: flex-start;
    border-left: 2px solid var(--cds-link-primary);
}
.cds-chat-assistant pre {
    background: var(--cds-dark-bg);
    color: var(--cds-dark-text);
    padding: 12px;
    overflow-x: auto;
}

hr { border: none; border-top: 1px solid var(--cds-border-subtle); margin: 16px 0; }
</style>
"""
