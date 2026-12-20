"""Shared layout for the local history dashboard."""
from html import escape

import streamlit as st


def theme():
    st.html("""
    <style>
    .block-container {padding: 3.6rem clamp(1rem,4vw,4rem) 3rem; max-width: 1580px}
    [data-testid="stMain"] h1 {font-size:clamp(1.65rem,3vw,2.25rem); letter-spacing:-.035em; padding:0 0 .35rem}
    .block-container h2 {font-size:1.4rem}
    .block-container h3 {font-size:1.12rem; padding:.35rem 0}
    [data-testid="stSidebarNav"] {padding-top:0; max-height:none}
    [data-testid="stSidebarNav"] ul {max-height:none; padding-top:0}
    [data-testid="stSidebarNav"] a[aria-current="page"] {background:rgba(33,165,161,.17); border-left:3px solid #20aaa0}
    [data-testid="stMetric"] {
      border:1px solid rgba(130,149,172,.28); background:rgba(128,151,180,.065);
      padding:.8rem 1rem; border-radius:12px; min-height:6.3rem
    }
    [data-testid="stMetricValue"] {font-size:clamp(1.18rem,1.7vw,1.7rem); font-weight:650; letter-spacing:-.025em}
    [data-testid="stMetricValue"] > div, [data-testid="stMetricLabel"] p {white-space:normal; overflow-wrap:anywhere}
    [data-testid="stTabs"] [role="tablist"] {gap:1.5rem}
    [data-testid="stTabs"] [role="tab"] p {font-weight:600}
    [data-testid="stMultiSelect"] [data-baseweb="tag"] {background:#197772}
    .aq-context {display:flex; align-items:center; gap:.6rem; flex-wrap:wrap; font-size:.88rem}
    .aq-context b {background:rgba(39,169,158,.16); border-radius:.4rem; padding:.25rem .55rem}
    .aq-context span {opacity:.78}
    .aq-summary {border-left:4px solid var(--tone); padding:.8rem 1rem;
      background:rgba(110,148,174,.09); border-radius:0 9px 9px 0; line-height:1.5}
    .aq-summary strong {margin-right:.7rem}
    </style>
    """)


def _change_standard():
    st.session_state["std"] = st.session_state["aqi_choice"]


def heading(title, context, guide, *, standard=None):
    if standard:
        left, right = st.columns([3, 1.2])
        left.title(title)
        right.radio("AQI standard", ["vn", "us"], horizontal=True, key="aqi_choice",
                    format_func={"vn": "Vietnam", "us": "US EPA"}.get,
                    index=int(standard == "us"), on_change=_change_standard,
                    help="Vietnam uses Decision 1459. This choice applies only to AQI.")
    else:
        st.title(title)
    st.html(f'<div class="aq-context"><b>{escape(context)}</b><span>{escape(guide)}</span></div>')


def insight(label, message, color="#24aaa1"):
    st.html(f'<div class="aq-summary" style="--tone:{escape(color)}">'
            f'<strong>{escape(label)}</strong>{escape(message)}</div>')
