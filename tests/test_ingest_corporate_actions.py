import sys
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
import importlib.util

import requests

sys.path.insert(0, str(Path(__file__).parent.parent))

_MOD_PATH = Path(__file__).parent.parent / "scripts" / "ingest_corporate_actions.py"
_SPEC = importlib.util.spec_from_file_location("etf_dashboard_ingest_corporate_actions", _MOD_PATH)
assert _SPEC and _SPEC.loader
mod = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = mod
_SPEC.loader.exec_module(mod)


def _maps():
    bucket_map = {
        "TOPW": "bucket_2_low_delta",
        "BTFL": "bucket_1_high_delta",
        "XRPK": "bucket_1_high_delta",
        "SOLX": "bucket_1_high_delta",
        "NNEX": "bucket_1_high_delta",
    }
    underlying_map = {
        "TOPW": "TOP",
        "BTFL": "KEEL",
        "XRPK": "XRP",
        "SOLX": "SOL",
        "NNEX": "NNE",
    }
    return bucket_map, underlying_map


def test_google_news_drops_unrelated_symbol_change_spam(monkeypatch):
    bucket_map, underlying_map = _maps()
    monkeypatch.setattr(mod, "GOOGLE_NEWS_QUERIES", [('"changes its ticker"', "symbol_change")])
    monkeypatch.setattr(
        mod,
        "_fetch_google_news_rss",
        lambda _s, _q: [
            {
                "title": "Americas Uranium Corp. will Change its Ticker to NUCA from ASR - marketscreener.com",
                "description": "",
                "link": "https://example.com/bad",
                "pub_date": "Tue, 22 Apr 2026 15:40:32 GMT",
                "source": "marketscreener.com",
            }
        ],
    )

    events, news = mod.phase_5_google_news(
        requests.Session(),
        universe={"TOPW", "BTFL"},
        ever_known={"TOPW", "BTFL"},
        underlyings={"TOP", "KEEL"},
        alias_map={"BITF": {"new": "KEEL", "effective_date": "2026-04-06"}},
        bucket_map=bucket_map,
        underlying_map=underlying_map,
    )
    assert events == []
    assert news == []


def test_google_news_keel_bitf_chain_still_maps_to_btfl(monkeypatch):
    bucket_map, underlying_map = _maps()
    monkeypatch.setattr(mod, "GOOGLE_NEWS_QUERIES", [('"changes its ticker"', "symbol_change")])
    monkeypatch.setattr(
        mod,
        "_fetch_google_news_rss",
        lambda _s, _q: [
            {
                "title": "Keel Infrastructure Corp. will Change its Ticker to KEEL from BITF - marketscreener.com",
                "description": "",
                "link": "https://example.com/keel",
                "pub_date": "Sat, 20 Jun 2026 07:00:00 GMT",
                "source": "marketscreener.com",
            }
        ],
    )

    events, news = mod.phase_5_google_news(
        requests.Session(),
        universe={"BTFL"},
        ever_known={"BTFL"},
        underlyings={"KEEL"},
        alias_map={"BITF": {"new": "KEEL", "effective_date": "2026-04-06"}},
        bucket_map=bucket_map,
        underlying_map=underlying_map,
    )
    assert news and news[0].tickers == ["BTFL"]
    assert news[0].match_tier in {"high", "explicit"}
    assert any(ev.ticker == "BTFL" and ev.type == "symbol_change" for ev in events)


def test_google_news_trex_body_extracts_xrpk_and_solx(monkeypatch):
    bucket_map, underlying_map = _maps()
    monkeypatch.setattr(mod, "GOOGLE_NEWS_QUERIES", [('"ETF" "to liquidate"', "delisting")])
    monkeypatch.setattr(
        mod,
        "_fetch_google_news_rss",
        lambda _s, _q: [
            {
                "title": "T-REX 2X XRP Daily Target ETF and T-REX 2X SOL Daily Target ETF to Liquidate",
                "description": "",
                "link": "https://example.com/trex",
                "pub_date": "Sat, 21 Jun 2026 14:22:53 GMT",
                "source": "ACCESS Newswire",
            }
        ],
    )
    monkeypatch.setattr(
        mod,
        "_fetch_article_body",
        lambda _s, _u: (
            "Announcement: T-REX 2X XRP Daily Target ETF to liquidate. "
            "(Cboe BZX Exchange, Inc: XRPK) and (Cboe BZX Exchange, Inc: SOLX)."
        ),
    )

    events, news = mod.phase_5_google_news(
        requests.Session(),
        universe={"XRPK", "SOLX"},
        ever_known={"XRPK", "SOLX"},
        underlyings={"XRP", "SOL"},
        alias_map={},
        bucket_map=bucket_map,
        underlying_map=underlying_map,
    )
    assert news
    assert news[0].tickers == ["SOLX", "XRPK"] or news[0].tickers == ["XRPK", "SOLX"]
    assert {e.ticker for e in events if e.type == "delisting"} == {"XRPK", "SOLX"}


def test_phase2_delisting_fallback_captures_nnex(monkeypatch):
    # Simulate max-page truncation and no direct hit for NNEX in bulk payload.
    raw = [{"ticker": f"DUMMY{i}", "type": "CS"} for i in range(mod.DELISTINGS_MAX_PAGES * 1000)]
    monkeypatch.setattr(mod, "_bulk_paginate", lambda *args, **kwargs: raw)
    monkeypatch.setattr(mod, "_load_current_universe", lambda: {"NNEX"})
    monkeypatch.setattr(mod, "DELISTING_FALLBACK_MAX_CALLS", 5)
    monkeypatch.setattr(mod, "DELISTING_FALLBACK_SYMBOLS", {"NNEX"})

    def fake_polygon_get(_session, url, params=None, *, raise_on_rate_limit=True):
        if url.endswith("/NNEX"):
            return {
                "results": {
                    "ticker": "NNEX",
                    "active": False,
                    "name": "Tradr 2x Long NNE Daily ETF",
                    "primary_exchange": "NYSE Arca",
                    "delisted_utc": "2026-04-20T00:00:00Z",
                    "type": "ETF",
                }
            }
        return None

    monkeypatch.setattr(mod, "_polygon_get", fake_polygon_get)
    bucket_map, underlying_map = _maps()
    events = mod.phase_2_delistings(
        requests.Session(),
        universe={"NNEX"},
        bucket_map=bucket_map,
        underlying_map=underlying_map,
    )
    assert any(e.ticker == "NNEX" and e.type == "delisting" for e in events)


def test_phase2_delisting_fallback_stops_on_optional_rate_limit_wall(monkeypatch):
    raw = [{"ticker": f"DUMMY{i}", "type": "CS"} for i in range(mod.DELISTINGS_MAX_PAGES * 1000)]
    monkeypatch.setattr(mod, "_bulk_paginate", lambda *args, **kwargs: raw)
    monkeypatch.setattr(mod, "_load_current_universe", lambda: {"ARMW", "NNEX"})
    monkeypatch.setattr(mod, "DELISTING_FALLBACK_MAX_CALLS", 5)
    monkeypatch.setattr(mod, "DELISTING_FALLBACK_SYMBOLS", {"ARMW"})
    monkeypatch.setattr(mod, "MAX_CONSECUTIVE_RATE_LIMITS", 1)
    monkeypatch.setitem(mod._CONSECUTIVE_429_STATE, "count", 0)

    calls = []

    def fake_polygon_get(_session, url, params=None, *, raise_on_rate_limit=True):
        calls.append(url)
        assert raise_on_rate_limit is False
        mod._CONSECUTIVE_429_STATE["count"] = mod.MAX_CONSECUTIVE_RATE_LIMITS + 1
        return None

    monkeypatch.setattr(mod, "_polygon_get", fake_polygon_get)
    bucket_map, underlying_map = _maps()
    events = mod.phase_2_delistings(
        requests.Session(),
        universe={"ARMW", "NNEX"},
        bucket_map=bucket_map,
        underlying_map=underlying_map,
    )

    assert events == []
    assert len(calls) == 1
    assert mod._CONSECUTIVE_429_STATE["count"] == 0


def test_phase2_delisting_truncation_probe_is_capped(monkeypatch):
    raw = [{"ticker": f"DUMMY{i}", "type": "CS"} for i in range(mod.DELISTINGS_MAX_PAGES * 1000)]
    monkeypatch.setattr(mod, "_bulk_paginate", lambda *args, **kwargs: raw)
    live = {f"SYM{i}" for i in range(50)}
    monkeypatch.setattr(mod, "_load_current_universe", lambda: live)
    monkeypatch.setattr(mod, "DELISTING_FALLBACK_MAX_CALLS", 100)
    monkeypatch.setattr(mod, "DELISTING_FALLBACK_SYMBOLS", set())
    monkeypatch.setattr(mod, "DELISTING_TRUNCATION_PROBE_MAX", 5)

    calls = []

    def fake_polygon_get(_session, url, params=None, *, raise_on_rate_limit=True):
        if "/v3/reference/tickers/" in url:
            calls.append(url)
        return None

    monkeypatch.setattr(mod, "_polygon_get", fake_polygon_get)
    bucket_map, underlying_map = _maps()
    mod.phase_2_delistings(
        requests.Session(),
        universe=live,
        bucket_map=bucket_map,
        underlying_map=underlying_map,
    )

    assert len(calls) == 5


def test_collapse_news_by_ticker_category_merges_sources():
    rows = [
        mod.NewsItem(
            id="a",
            tickers=["TOPW"],
            category="symbol_change",
            confidence=0.65,
            published_utc="2026-04-22T12:00:00+00:00",
            title="A",
            publisher="marketscreener.com",
            source_count=1,
            source_publishers=["marketscreener.com"],
            match_tier="inferred",
        ),
        mod.NewsItem(
            id="b",
            tickers=["TOPW"],
            category="symbol_change",
            confidence=0.91,
            published_utc="2026-04-22T13:00:00+00:00",
            title="B",
            publisher="Yahoo Finance",
            source_count=1,
            source_publishers=["Yahoo Finance"],
            match_tier="explicit",
        ),
        mod.NewsItem(
            id="c",
            tickers=["TOPW"],
            category="symbol_change",
            confidence=0.77,
            published_utc="2026-04-22T11:00:00+00:00",
            title="C",
            publisher="ACCESS Newswire",
            source_count=1,
            source_publishers=["ACCESS Newswire"],
            match_tier="high",
        ),
    ]
    out, dropped = mod.collapse_news_by_ticker_category(rows)
    assert dropped == 2
    assert len(out) == 1
    keep = out[0]
    assert keep.tickers == ["TOPW"]
    assert keep.source_count == 3
    assert set(keep.source_publishers) == {"marketscreener.com", "Yahoo Finance", "ACCESS Newswire"}
    assert keep.match_tier == "explicit"


def test_collapse_news_projects_multi_ticker_rows_per_ticker():
    rows = [
        mod.NewsItem(
            id="one",
            tickers=["TOPW"],
            category="delisting",
            confidence=0.82,
            published_utc="2026-03-31T07:00:00+00:00",
            title="BMAX to liquidate",
            publisher="Newswire.com",
            source_count=1,
            source_publishers=["Newswire.com"],
            match_tier="high",
        ),
        mod.NewsItem(
            id="two",
            tickers=["TOPW", "XYZG", "XYZY"],
            category="delisting",
            confidence=0.79,
            published_utc="2026-03-30T07:00:00+00:00",
            title="BMAX to liquidate (regional syndication)",
            publisher="The Norfolk Daily News",
            source_count=1,
            source_publishers=["The Norfolk Daily News"],
            match_tier="high",
        ),
    ]
    out, _dropped = mod.collapse_news_by_ticker_category(rows)
    topw_rows = [r for r in out if r.category == "delisting" and r.tickers == ["TOPW"]]
    xyzg_rows = [r for r in out if r.category == "delisting" and r.tickers == ["XYZG"]]
    assert len(topw_rows) == 1
    assert len(xyzg_rows) == 1
    assert topw_rows[0].source_count == 2


def test_classify_drops_motley_dimon_breaking_down_episode():
    cat, conf = mod.classify_text(
        "Breaking Down Jamie Dimon's Investing Letter — and whether to buy JEPQ on the dip. "
        "Mention of a Universal Music acquisition and merger talk."
    )
    assert cat is None
    assert conf == 0.0


def test_dedupe_news_merges_identical_title_across_ticker_mismatches():
    same_title = "REX Bitcoin Corporate Treasury Convertible Bond ETF (BMAX) to Liquidate - wire"
    a = mod.NewsItem(
        id="a",
        tickers=["WRONG1"],
        category="delisting",
        confidence=0.78,
        published_utc="2026-03-31T07:00:00+00:00",
        title=same_title,
        publisher="A",
        match_tier="inferred",
    )
    b = mod.NewsItem(
        id="b",
        tickers=["WRONG2"],
        category="delisting",
        confidence=0.78,
        # Same calendar day as `a` so dedupe key (title, day, category) matches.
        published_utc="2026-03-31T12:00:00+00:00",
        title=same_title,
        publisher="B",
        match_tier="inferred",
    )
    out = mod.dedupe_news([a, b])
    assert len(out) == 1
    assert out[0].source_count == 2
    # Same tier+confidence: both tickers are unioned; publisher list merged.
    assert "WRONG1" in out[0].tickers and "WRONG2" in out[0].tickers


def test_gnews_opinion_drops_cramer_ticker_suggestion(monkeypatch):
    bucket_map, underlying_map = _maps()
    monkeypatch.setattr(mod, "GOOGLE_NEWS_QUERIES", [('"ETF" "ticker change"', "symbol_change")])
    monkeypatch.setattr(
        mod,
        "_fetch_google_news_rss",
        lambda _s, _q: [
            {
                "title": "Block (XYZ) Shares Up Since Jim Cramer Said It Should Change Its Ticker To 'SELL' - Yahoo",
                "description": "<b>not</b> a filing",
                "link": "https://example.com/op",
                "pub_date": "Mon, 31 Mar 2026 07:00:00 GMT",
                "source": "Yahoo",
            }
        ],
    )
    _events, news = mod.phase_5_google_news(
        requests.Session(),
        universe={"TOPW", "BTFL", "XYZG", "XYZY", "XRPK", "SOLX"},
        ever_known=set(),
        underlyings={"TOP", "KEEL", "XRP", "SOL"},
        alias_map={},
        bucket_map=bucket_map,
        underlying_map=underlying_map,
    )
    assert news == []


def test_title_anchor_prefers_parens_bmax_in_universe(monkeypatch):
    """Headline (BMAX) in universe should emit BMAX, not a weak sidebar guess."""
    bucket_map, underlying_map = _maps()
    bmap = {**dict(bucket_map), "BMAX": "bucket_1_high_delta", "BTFL": "bucket_1_high_delta"}
    umap = {**dict(underlying_map), "BMAX": "BMXX"}
    monkeypatch.setattr(mod, "GOOGLE_NEWS_QUERIES", [('"to liquidate"', "delisting")])
    monkeypatch.setattr(
        mod,
        "_fetch_google_news_rss",
        lambda _s, _q: [
            {
                "title": "REX (BMAX) to Liquidate — placeholder",
                "description": "",
                "link": "https://example.com/bmax1",
                "pub_date": "Mon, 22 Jun 2026 07:00:00 GMT",
                "source": "wire",
            }
        ],
    )
    ev, news = mod.phase_5_google_news(
        requests.Session(),
        universe={"BMAX", "BTFL", "TOPW", "XRPK", "SOLX", "NNEX"},
        ever_known=set(),
        underlyings=set(),
        alias_map={},
        bucket_map=bmap,
        underlying_map=umap,
    )
    assert news
    assert news[0].tickers == ["BMAX"]
    assert "BMAX" in [e.ticker for e in ev if e.type == "delisting"]


def test_gnews_bmax_paren_drops_body_only_tickers(monkeypatch):
    """(BMAX) in title but BMAX not in screener; body must not tag XYZ* from HTML."""
    bucket_map, underlying_map = _maps()
    monkeypatch.setattr(mod, "GOOGLE_NEWS_QUERIES", [('"to liquidate"', "delisting")])
    monkeypatch.setattr(
        mod,
        "_fetch_google_news_rss",
        lambda _s, _q: [
            {
                "title": "REX Bitcoin Corporate Treasury Convertible Bond ETF (BMAX) to Liquidate - test",
                "description": "",
                "link": "https://example.com/bmax-paren",
                "pub_date": "Tue, 1 Apr 2026 07:00:00 GMT",
                "source": "wire",
            }
        ],
    )
    monkeypatch.setattr(
        mod,
        "_fetch_article_body",
        lambda _s, _u: (
            "Press release body with unrelated tickers "
            "XYZG XYZY SQ in a sidebar for testing."
        ),
    )
    _ev, news = mod.phase_5_google_news(
        requests.Session(),
        universe={"XYZG", "XYZY", "TOPW", "BTFL", "XRPK", "SOLX", "NNEX"},
        ever_known=set(),
        underlyings=set(),
        alias_map={},
        bucket_map=bucket_map,
        underlying_map=underlying_map,
    )
    assert news == []


def test_gnews_structured_event_id_symbol_change_ticker_only(monkeypatch):
    """Pinned strip ids must be stable per fund so the UI does not duplicate cards."""
    bucket_map, underlying_map = _maps()
    monkeypatch.setattr(mod, "GOOGLE_NEWS_QUERIES", [('"changes its ticker"', "symbol_change")])
    monkeypatch.setattr(
        mod,
        "_fetch_google_news_rss",
        lambda _s, _q: [
            {
                "title": "Keel Infrastructure Corp. will Change its Ticker to KEEL from BITF - marketscreener.com",
                "description": "",
                "link": "https://example.com/keel2",
                "pub_date": "Sat, 20 Jun 2026 07:00:00 GMT",
                "source": "marketscreener.com",
            }
        ],
    )
    ev, _news = mod.phase_5_google_news(
        requests.Session(),
        universe={"BTFL"},
        ever_known={"BTFL"},
        underlyings={"KEEL"},
        alias_map={"BITF": {"new": "KEEL", "effective_date": "2026-04-06"}},
        bucket_map=bucket_map,
        underlying_map=underlying_map,
    )
    sc = [e for e in ev if e.type == "symbol_change"]
    assert sc and all(e.id == "gnews_symbol_change:BTFL" for e in sc)


def test_classify_close_and_liquidate_is_delisting():
    cat, conf = mod.classify_text(
        "GraniteShares announced today that it will close and liquidate the following ETFs."
    )
    assert cat == "delisting"
    assert conf >= 0.7


def test_delisting_execution_date_prefers_last_trading_day():
    assert mod._extract_delisting_execution_date(
        "On May 8, 2026, the board approved the liquidation. "
        "The last day of trading for the ETFs on NASDAQ Stock Market will be June 18, 2026."
    ) == "2026-06-18"


def test_google_news_generic_lineup_title_fetches_body_and_emits_delistings(monkeypatch):
    bucket_map, underlying_map = _maps()
    bmap = {
        **dict(bucket_map),
        "BULX": "bucket_1_high_delta",
        "ETRL": "bucket_1_high_delta",
        "MSDD": "bucket_4_edge",
    }
    umap = {
        **dict(underlying_map),
        "BULX": "BULL",
        "ETRL": "ETOR",
        "MSDD": "MSTR",
    }
    monkeypatch.setattr(mod, "GOOGLE_NEWS_QUERIES", [('"change in ETF lineup"', "delisting")])
    monkeypatch.setattr(
        mod,
        "_fetch_google_news_rss",
        lambda _s, _q: [
            {
                "title": "GraniteShares Announces Change in ETF Lineup",
                "description": "",
                "link": "https://example.com/granite-lineup",
                "pub_date": "Thu, 18 Jun 2026 21:25:00 GMT",
                "source": "GlobeNewswire",
            }
        ],
    )
    monkeypatch.setattr(
        mod,
        "_fetch_article_body",
        lambda _s, _u: (
            "GraniteShares announced today that it will close and liquidate the following ETFs: "
            "BULX GraniteShares 2x Long BULL Daily ETF. "
            "ETRL GraniteShares 2x Long ETOR Daily ETF. "
            "MSDD GraniteShares 2x Short MSTR Daily ETF. "
            "The last day of trading for the ETFs on NASDAQ Stock Market will be June 18, 2026. "
            "Shares of the ETF will no longer trade after market close on June 18, 2026, "
            "and will be subsequently delisted."
        ),
    )

    events, news = mod.phase_5_google_news(
        requests.Session(),
        universe={"BULX", "ETRL", "MSDD"},
        ever_known={"BULX", "ETRL", "MSDD"},
        underlyings={"BULL", "ETOR", "MSTR"},
        alias_map={},
        bucket_map=bmap,
        underlying_map=umap,
    )
    assert news
    assert set(news[0].tickers) == {"BULX", "ETRL", "MSDD"}
    assert news[0].category == "delisting"
    assert {e.ticker for e in events if e.type == "delisting"} == {"BULX", "ETRL", "MSDD"}
    assert {e.execution_date for e in events if e.type == "delisting"} == {"2026-06-18"}


def test_google_news_launch_headline_emits_listing_not_delisting(monkeypatch):
    """Launch headlines must not fall through as pending delistings (PUL/BBUL)."""
    bucket_map, underlying_map = _maps()
    bmap = {
        **dict(bucket_map),
        "BBUL": "bucket_1_high_delta",
        "PUL": "bucket_1_high_delta",
    }
    umap = {
        **dict(underlying_map),
        "BBUL": "BB",
        "PUL": "EVEX",
    }
    # Delisting-mapped query historically caused the false-positive via
    # query-default fallback when classify_text returned None.
    monkeypatch.setattr(mod, "GOOGLE_NEWS_QUERIES", [('"change in ETF lineup"', "delisting")])
    monkeypatch.setattr(
        mod,
        "_fetch_google_news_rss",
        lambda _s, _q: [
            {
                "title": (
                    "GraniteShares Launches BBUL and PUL, 2x Long ETFs on "
                    "BlackBerry and Everpure - Yahoo Finance"
                ),
                "description": "",
                "link": "https://example.com/granite-launches-bbul-pul",
                # Relative to now so the item stays inside GOOGLE_NEWS_WINDOW_DAYS.
                "pub_date": format_datetime(datetime.now(UTC) - timedelta(days=7), usegmt=True),
                "source": "Yahoo Finance",
            }
        ],
    )
    monkeypatch.setattr(mod, "_fetch_article_body", lambda _s, _u: "")

    events, news = mod.phase_5_google_news(
        requests.Session(),
        universe={"BBUL", "PUL"},
        ever_known={"BBUL", "PUL"},
        underlyings={"BB", "EVEX"},
        alias_map={},
        bucket_map=bmap,
        underlying_map=umap,
    )
    assert news
    assert news[0].category == "listing"
    assert {e.ticker for e in events if e.type == "delisting"} == set()
    assert {e.ticker for e in events if e.type == "listing"} == {"BBUL", "PUL"}
    assert all(e.id.startswith("gnews_listing:") for e in events if e.type == "listing")


def test_classify_launch_headline_is_listing():
    cat, conf = mod.classify_text(
        "GraniteShares Launches BBUL and PUL, 2x Long ETFs on BlackBerry and Everpure"
    )
    assert cat == "listing"
    assert conf > 0


def test_headline_looks_like_listing_helper():
    assert mod.headline_looks_like_listing(
        "GraniteShares Launches SPAL and SNK, Offering 2x Leveraged Access"
    )
    assert not mod.headline_looks_like_listing(
        "T-REX 2X LONG PAAS DAILY TARGET ETF (PAAU) to liquidate"
    )


def test_issuer_press_jsonld_extracts_granite_article():
    html = """
    <script type="application/ld+json">
    {
      "@context": "https://schema.org",
      "@type": "ItemList",
      "itemListElement": [
        {
          "@type": "ListItem",
          "item": {
            "@type": "NewsArticle",
            "headline": "GraniteShares Announces Change in ETF Lineup",
            "url": "/press/graniteshares-announces-change-in-etf-lineup/",
            "datePublished": "2026-06-04T00:00:00Z"
          }
        }
      ]
    }
    </script>
    """
    articles = mod._issuer_press_articles_from_jsonld(html, "https://graniteshares.com/press/")
    assert articles == [
        {
            "title": "GraniteShares Announces Change in ETF Lineup",
            "url": "https://graniteshares.com/press/graniteshares-announces-change-in-etf-lineup/",
            "published_utc": "2026-06-04T00:00:00+00:00",
        }
    ]


def test_issuer_press_granite_lineup_emits_delistings(monkeypatch):
    bucket_map, underlying_map = _maps()
    bmap = {
        **dict(bucket_map),
        "BULX": "bucket_1_high_delta",
        "ETRL": "bucket_1_high_delta",
        "MSDD": "bucket_4_edge",
    }
    umap = {
        **dict(underlying_map),
        "BULX": "BULL",
        "ETRL": "ETOR",
        "MSDD": "MSTR",
    }
    monkeypatch.setattr(
        mod,
        "ISSUER_PRESS_SOURCES",
        ({"issuer": "GraniteShares", "index_url": "https://graniteshares.com/press/"},),
    )
    monkeypatch.setattr(
        mod,
        "_fetch_issuer_press_index",
        lambda _s, _u: """
        <script type="application/ld+json">
        {"@type":"ItemList","itemListElement":[{"@type":"ListItem","item":{
          "@type":"NewsArticle",
          "headline":"GraniteShares Announces Change in ETF Lineup",
          "url":"https://graniteshares.com/press/graniteshares-announces-change-in-etf-lineup/",
          "datePublished":"2026-06-04T00:00:00Z"
        }}]}
        </script>
        """,
    )
    monkeypatch.setattr(
        mod,
        "_fetch_article_body",
        lambda _s, _u: (
            "NEW YORK, May 18, 2026 -- GraniteShares announced today that it will close "
            "and liquidate the following ETFs: BULX GraniteShares 2x Long BULL Daily ETF. "
            "ETRL GraniteShares 2x Long ETOR Daily ETF. MSDD GraniteShares 2x Short MSTR Daily ETF. "
            "Investors may sell shares until market close on June 18, 2026, and shares will be delisted."
        ),
    )

    events, news = mod.phase_6_issuer_press(
        requests.Session(),
        universe={"BULX", "ETRL", "MSDD"},
        ever_known={"BULX", "ETRL", "MSDD"},
        bucket_map=bmap,
        underlying_map=umap,
    )
    assert news
    assert news[0].publisher == "GraniteShares"
    assert set(news[0].tickers) == {"BULX", "ETRL", "MSDD"}
    assert {e.ticker for e in events if e.type == "delisting"} == {"BULX", "ETRL", "MSDD"}
    assert {e.execution_date for e in events if e.type == "delisting"} == {"2026-06-18"}
    assert all(e.source == "issuer_press" for e in events)

def _issuer_item(ticker="AIL", published="2026-11-23T00:00:00+00:00", title="GraniteShares launches AIL"):
    return {
        "id": f"issuer:graniteshares:graniteshares-launches-ail:{published[:10]}:{ticker}",
        "tickers": [ticker],
        "category": "listing",
        "confidence": 0.78,
        "published_utc": published,
        "title": title,
        "summary": title,
        "url": "https://graniteshares.com/press/graniteshares-launches-ail-and-ans/",
        "publisher": "GraniteShares",
        "image_url": None,
        "linked_event_id": None,
        "bucket": "bucket_1_high_delta",
        "match_tier": "explicit",
        "source_count": 1,
        "source_publishers": ["GraniteShares"],
    }


def _gnews_item():
    return {
        "id": "gnews:example-listing:2026-11-23:ANDD",
        "tickers": ["ANDD"],
        "category": "listing",
        "confidence": 0.78,
        "published_utc": "2026-11-23T09:00:00+00:00",
        "title": "ANDD now trading",
        "summary": "ANDD now trading",
        "url": "https://example.com/gnews",
        "publisher": "TradingView",
        "image_url": None,
        "linked_event_id": None,
        "bucket": "bucket_4_edge",
        "match_tier": "explicit",
        "source_count": 1,
        "source_publishers": ["TradingView"],
    }


def test_empty_issuer_fetch_carries_forward_prior_news(tmp_path, caplog):
    prior = {
        "build_time": "2026-11-30T08:43:57+00:00",
        "window_days": 60,
        "items": [_issuer_item(), _gnews_item()],
    }
    path = tmp_path / "etf_news.json"
    path.write_text(__import__("json").dumps(prior), encoding="utf-8")
    now = datetime(2026, 12, 1, tzinfo=UTC)

    carried = mod.carry_forward_issuer_news([], prior_path=path, now=now, window_days=60)

    assert len(carried) == 1
    assert carried[0].id.startswith("issuer:graniteshares:")
    assert carried[0].tickers == ["AIL"]
    assert "carrying forward 1 prior issuer news items" in caplog.text


def test_successful_issuer_fetch_replaces_prior_news(tmp_path, caplog):
    prior = {
        "build_time": "2026-11-30T08:43:57+00:00",
        "window_days": 60,
        "items": [_issuer_item(title="old launch")],
    }
    path = tmp_path / "etf_news.json"
    path.write_text(__import__("json").dumps(prior), encoding="utf-8")
    fresh = [
        mod.NewsItem(
            id="issuer:graniteshares:fresh-launch:2026-12-01:FCEL",
            tickers=["FCEL"],
            category="listing",
            confidence=0.8,
            published_utc="2026-12-01T00:00:00+00:00",
            title="Fresh issuer launch",
            publisher="GraniteShares",
        )
    ]

    result = mod.carry_forward_issuer_news(fresh, prior_path=path, now=datetime(2026, 12, 1, tzinfo=UTC))

    assert result == fresh
    assert result[0].title == "Fresh issuer launch"
    assert "carrying forward" not in caplog.text


def test_issuer_carry_forward_drops_items_outside_window(tmp_path):
    prior = {
        "build_time": "2026-12-01T00:00:00+00:00",
        "window_days": 60,
        "items": [
            _issuer_item(published="2026-09-01T00:00:00+00:00", title="too old"),
            _issuer_item(ticker="ANS", published="2026-11-20T00:00:00+00:00", title="still in window"),
        ],
    }
    path = tmp_path / "etf_news.json"
    path.write_text(__import__("json").dumps(prior), encoding="utf-8")

    carried = mod.carry_forward_issuer_news(
        [],
        prior_path=path,
        now=datetime(2026, 12, 1, tzinfo=UTC),
        window_days=60,
    )

    assert [item.tickers for item in carried] == [["ANS"]]
    assert carried[0].title == "still in window"

