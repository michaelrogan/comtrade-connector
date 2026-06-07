"""
UN Comtrade MCP Connector (SRC-COMTRADE)
========================================

A Model Context Protocol server for UN Comtrade global bilateral trade flows. It
serves SRC-COMTRADE for the Bottleneck framework (M0.5): global flows by HS code
turned into SUPPLY-CONCENTRATION HHI BY COUNTRY and flow chokepoints — the global
complement to the Census (US) and USGS (minerals) connectors.

Tools:
  * supply_concentration -> for an HS commodity, the HHI of EXPORT concentration
                            across countries (who supplies the world, how
                            concentrated), with a verdict (>2,500 concentrated;
                            >5,000 duopoly) + the top suppliers and shares
  * bilateral_flow       -> one reporter<->partner flow for an HS code (the
                            chokepoint detail, e.g. China->US gallium)
  * trade_partners       -> a country's top partners for an HS code (where its
                            exports go / where its imports come from)

The HHI tool is the headline: it queries all reporters' exports to the World, so
it needs no country codes. Bands match the USGS connector: <1500 competitive,
1500-2500 moderate, 2500-5000 concentrated, >5000 duopoly/extreme.

Data access (per the blueprint, SRC-COMTRADE): FREE, REST_API, MONTHLY,
PIT_PARTIAL, LIC_TOS_CHECK. The free tier ("comtrade - v1") needs a free
subscription key (comtradedeveloper.un.org) and is rate-limited. Set
COMTRADE_API_KEY. Data lags + is restated -> PIT_PARTIAL (snapshot for backtests).
Key per the blueprint = reporter + partner + HS + period.

Transports: stdio (default) or streamable-http (MCP_TRANSPORT=http -> /mcp).
"""

from __future__ import annotations

import asyncio
import os
import time
from datetime import date
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------

BASE = os.environ.get("COMTRADE_BASE",
                      "https://comtradeapi.un.org/data/v1/get").rstrip("/")
API_KEY = os.environ.get("COMTRADE_API_KEY", "").strip()
MAX_RPS = float(os.environ.get("COMTRADE_MAX_RPS", "1"))   # free tier is strict

FLOW = {"export": "X", "exports": "X", "import": "M", "imports": "M",
        "re-export": "RX", "re-import": "RM"}

# Comtrade reporter/partner codes (the API uses its own numeric list, mostly M49
# but with some specifics). A few confident majors; pass a numeric code for
# anything else (the response echoes the country name so you can confirm).
COUNTRY = {
    "world": "0", "china": "156", "usa": "842", "united states": "842",
    "japan": "392", "germany": "276", "south korea": "410", "korea": "410",
    "canada": "124", "mexico": "484", "united kingdom": "826", "uk": "826",
    "russia": "643", "taiwan": "490", "netherlands": "528", "brazil": "76",
}

_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
mcp = FastMCP("un-comtrade", transport_security=_security)


# ----------------------------------------------------------------------------
# HTTP layer
# ----------------------------------------------------------------------------

class _RateLimiter:
    def __init__(self, rps: float) -> None:
        self._min_interval = 1.0 / rps
        self._last = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self._lock:
            delta = time.monotonic() - self._last
            if delta < self._min_interval:
                await asyncio.sleep(self._min_interval - delta)
            self._last = time.monotonic()


_limiter = _RateLimiter(MAX_RPS)


class _NeedKey(Exception):
    pass


async def _get(params: dict, freq: str = "A", cl: str = "HS") -> list[dict]:
    """GET goods data; return the 'data' list. Raises on auth / error."""
    if not API_KEY:
        raise _NeedKey("COMTRADE_API_KEY is not set. Get a FREE key (the "
                       "'comtrade - v1' product) at comtradedeveloper.un.org.")
    await _limiter.wait()
    url = f"{BASE}/C/{freq}/{cl}"
    headers = {"Ocp-Apim-Subscription-Key": API_KEY, "Accept": "application/json"}
    async with httpx.AsyncClient(timeout=60.0, follow_redirects=True) as c:
        r = await c.get(url, params=params, headers=headers)
    if r.status_code in (401, 403):
        raise _NeedKey(f"Comtrade returned {r.status_code} — check COMTRADE_API_KEY "
                       "(and that your free subscription is active).")
    if r.status_code == 429:
        raise RuntimeError("Comtrade rate limit hit (free tier). Wait and retry, "
                           "or query less often.")
    txt = (r.text or "").strip()
    if r.status_code >= 400:
        raise RuntimeError(f"Comtrade {r.status_code}: {txt[:300] or '(empty)'}")
    if not txt:
        return []
    try:
        body = r.json()
    except Exception:
        raise RuntimeError(f"Comtrade non-JSON: {txt[:300]}")
    data = body.get("data") if isinstance(body, dict) else body
    return data if isinstance(data, list) else []


def _num(v: Any) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _country_code(name: str) -> str | None:
    s = name.strip().lower()
    if s in COUNTRY:
        return COUNTRY[s]
    if name.strip().isdigit():
        return name.strip()
    return None


def _default_year() -> str:
    # annual data lags; default to last full year
    return str(date.today().year - 1)


def _hhi_band(hhi: float) -> str:
    if hhi >= 5000:
        return "DUOPOLY / EXTREME concentration"
    if hhi >= 2500:
        return "CONCENTRATED"
    if hhi >= 1500:
        return "moderately concentrated"
    return "competitive / unconcentrated"


# ----------------------------------------------------------------------------
# Tools
# ----------------------------------------------------------------------------

@mcp.tool()
async def supply_concentration(hs_code: str, year: str | None = None,
                               flow: str = "export", top_n: int = 15) -> dict:
    """Country-level supply-concentration HHI for an HS commodity.

    The Bottleneck headline: queries every country's exports of this commodity to
    the World, then computes the HHI of supply concentration across countries.

    Args:
        hs_code: Harmonized System code (e.g. "811292" for gallium).
        year: Year (default = last full year). Annual data lags ~1 year.
        flow: "export" (default; who supplies the world) or "import".
        top_n: How many top countries to list (default 15).
    Returns:
        HHI, a concentration verdict, and the top supplying countries with shares.
    """
    yr = (year or _default_year()).strip()
    fl = FLOW.get(flow.strip().lower(), "X")
    try:
        rows = await _get({"reporterCode": "all", "partnerCode": "0",
                           "cmdCode": hs_code.strip(), "flowCode": fl,
                           "period": yr, "maxRecords": "500"})
    except _NeedKey as e:
        return {"hs_code": hs_code, "found": False, "note": str(e)}
    except Exception as e:
        return {"hs_code": hs_code, "found": False, "note": str(e)}
    # one value per reporter; drop aggregates (reporterCode 0 / groups)
    by_country: dict[str, dict] = {}
    for r in rows:
        code = str(r.get("reporterCode"))
        if code in ("0", "None") or not code.isdigit():
            continue
        val = _num(r.get("primaryValue"))
        if val is None or val <= 0:
            continue
        name = r.get("reporterDesc") or code
        cur = by_country.setdefault(code, {"country": name, "value": 0.0})
        cur["value"] += val
    if not by_country:
        return {"hs_code": hs_code, "year": yr, "found": False,
                "note": "No data. Try an earlier year (data lags), check the HS "
                        "code, or the free-tier limit may have been hit."}
    total = sum(c["value"] for c in by_country.values())
    ranked = sorted(by_country.values(), key=lambda x: x["value"], reverse=True)
    for c in ranked:
        c["share_pct"] = round(c["value"] / total * 100, 2)
    hhi = round(sum(c["share_pct"] ** 2 for c in ranked), 0)
    return {
        "hs_code": hs_code, "year": yr, "flow": flow, "found": True,
        "country_count": len(ranked),
        "hhi": hhi, "concentration": _hhi_band(hhi),
        "top_share_pct": ranked[0]["share_pct"],
        "top3_share_pct": round(sum(c["share_pct"] for c in ranked[:3]), 2),
        "top_suppliers": [{"country": c["country"], "share_pct": c["share_pct"],
                           "value_usd": c["value"]} for c in ranked[:top_n]],
        "note": "HHI of export concentration across supplier countries. "
                ">2,500 concentrated, >5,000 duopoly (framework bands).",
        "pit_note": "Comtrade lags + restates (PIT_PARTIAL) — snapshot for backtests.",
    }


@mcp.tool()
async def bilateral_flow(reporter: str, partner: str, hs_code: str,
                         year: str | None = None, flow: str = "export") -> dict:
    """One reporter<->partner trade flow for an HS commodity (chokepoint detail).

    Args:
        reporter: Reporting country (name like "china" or a numeric Comtrade code).
        partner: Partner country (name or numeric code; "world" = all).
        hs_code: HS commodity code.
        year: Year (default last full year).
        flow: "export" (default) or "import".
    Returns:
        The trade value (USD) and net weight for that flow.
    """
    rc, pc = _country_code(reporter), _country_code(partner)
    if rc is None or pc is None:
        bad = reporter if rc is None else partner
        return {"found": False, "note": f"Unknown country '{bad}'. Use a name from "
                f"{list(COUNTRY)} or a numeric Comtrade code."}
    yr = (year or _default_year()).strip()
    fl = FLOW.get(flow.strip().lower(), "X")
    try:
        rows = await _get({"reporterCode": rc, "partnerCode": pc,
                           "cmdCode": hs_code.strip(), "flowCode": fl,
                           "period": yr, "maxRecords": "100"})
    except (_NeedKey, RuntimeError) as e:
        return {"found": False, "note": str(e)}
    rows = [r for r in rows if _num(r.get("primaryValue"))]
    if not rows:
        return {"reporter": reporter, "partner": partner, "hs_code": hs_code,
                "year": yr, "found": False,
                "note": "No record for that flow/year (try another year)."}
    val = sum(_num(r.get("primaryValue")) or 0 for r in rows)
    wgt = sum(_num(r.get("netWgt")) or 0 for r in rows)
    r0 = rows[0]
    return {"found": True, "reporter": r0.get("reporterDesc") or reporter,
            "partner": r0.get("partnerDesc") or partner, "hs_code": hs_code,
            "year": yr, "flow": flow, "trade_value_usd": val,
            "net_weight_kg": wgt or None}


@mcp.tool()
async def trade_partners(reporter: str, hs_code: str, year: str | None = None,
                         flow: str = "export", top_n: int = 15) -> dict:
    """A country's top trading partners for an HS commodity.

    Args:
        reporter: Reporting country (name or numeric Comtrade code).
        hs_code: HS commodity code.
        year: Year (default last full year).
        flow: "export" (where its exports go) or "import" (where imports come from).
        top_n: How many partners to list (default 15).
    Returns:
        Top partners with trade value and share of the reporter's total.
    """
    rc = _country_code(reporter)
    if rc is None:
        return {"found": False, "note": f"Unknown country '{reporter}'. Use a name "
                f"from {list(COUNTRY)} or a numeric Comtrade code."}
    yr = (year or _default_year()).strip()
    fl = FLOW.get(flow.strip().lower(), "X")
    try:
        rows = await _get({"reporterCode": rc, "partnerCode": "all",
                           "cmdCode": hs_code.strip(), "flowCode": fl,
                           "period": yr, "maxRecords": "500"})
    except (_NeedKey, RuntimeError) as e:
        return {"found": False, "note": str(e)}
    parts: dict[str, dict] = {}
    for r in rows:
        code = str(r.get("partnerCode"))
        if code in ("0", "None") or not code.isdigit():   # drop World aggregate
            continue
        val = _num(r.get("primaryValue"))
        if val is None or val <= 0:
            continue
        name = r.get("partnerDesc") or code
        parts.setdefault(code, {"partner": name, "value": 0.0})["value"] += val
    if not parts:
        return {"reporter": reporter, "hs_code": hs_code, "year": yr,
                "found": False, "note": "No partner data (try another year)."}
    total = sum(p["value"] for p in parts.values())
    ranked = sorted(parts.values(), key=lambda x: x["value"], reverse=True)
    for p in ranked:
        p["share_pct"] = round(p["value"] / total * 100, 2)
    return {"found": True, "reporter": reporter, "hs_code": hs_code, "year": yr,
            "flow": flow, "partner_count": len(ranked),
            "top_partners": [{"partner": p["partner"], "share_pct": p["share_pct"],
                              "value_usd": p["value"]} for p in ranked[:top_n]]}


# ----------------------------------------------------------------------------
# Entry point
# ----------------------------------------------------------------------------

if __name__ == "__main__":
    import sys
    print(f"[un-comtrade] build-1 | dns_rebinding_protection="
          f"{_security.enable_dns_rebinding_protection} | "
          f"api_key={'set' if API_KEY else 'MISSING'} | "
          f"transport={os.environ.get('MCP_TRANSPORT', 'stdio')}",
          file=sys.stderr, flush=True)
    transport = os.environ.get("MCP_TRANSPORT", "stdio").lower()
    if transport in ("http", "streamable-http", "streamable_http"):
        mcp.settings.host = os.environ.get("HOST", "0.0.0.0")
        mcp.settings.port = int(os.environ.get("PORT", "8000"))
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")
