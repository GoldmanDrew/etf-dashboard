"""Shared constants for YieldBOOST fund-of-funds (YBTY, YBST) dashboard support."""
from __future__ import annotations

# Dashboard-only FoF tickers (not in ls-algo screener CSV).
YIELDBOOST_FOF_SYMBOLS: tuple[str, ...] = ("YBTY", "YBST")

# Child single-stock YieldBOOST ETFs -> underlying (same as build_data / UI).
YIELDBOOST_CHILD_TO_UNDERLYING: dict[str, str] = {
    "AMYY": "AMD",
    "AZYY": "AMZN",
    "BBYY": "BABA",
    "COYY": "COIN",
    "CWY": "CRWV",
    "HMYY": "HIMS",
    "HOYY": "HOOD",
    "IOYY": "IONQ",
    "MAAY": "MARA",
    "FBYY": "META",
    "MTYY": "MSTR",
    "MUYY": "MU",
    "NUGY": "GDX",
    "NVYY": "NVDA",
    "PLYY": "PLTR",
    "QBY": "QBTS",
    "RGYY": "RGTI",
    "RTYY": "RIOT",
    "SEMY": "SOXX",
    "SMYY": "SMCI",
    "TMYY": "TSM",
    "TQQY": "QQQ",
    "TSYY": "TSLA",
    "XBTY": "IBIT",
    "YSPY": "SPY",
}

YIELDBOOST_CHILD_TICKERS: frozenset[str] = frozenset(YIELDBOOST_CHILD_TO_UNDERLYING.keys())

# Temporary sleeve map when unique-underlying auto-map is ambiguous.
# HMYY writes puts only on HIMZ (Nov 23, 2026 holdings); HIMC also tracks HIMS.
# Remove after HMYY's last trading day, Dec 11, 2026 (liquidation ~Dec 14).
YIELDBOOST_SLEEVE_OVERRIDES: dict[str, str] = {
    "HMYY": "HIMZ",
}

FOF_HOLDINGS_LATEST_JSON = "data/yieldboost_fof_holdings_latest.json"
FOF_HOLDINGS_HISTORY_JSON = "data/yieldboost_fof_holdings_history.json"

# Granite YieldBOOST FoF expense ratio (~99 bps) when product JSON unavailable.
FOF_DEFAULT_EXPENSE_RATIO_ANNUAL = 0.0099
