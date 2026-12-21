import csv
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://api.mfapi.in/mf"
MAX_WORKERS = 12
REQUEST_TIMEOUT = 15
STALE_DAYS_LIMIT = 10  # Skip merged/wound-up funds with stale NAVs

# Benchmark: UTI Nifty 50 Index Fund - Direct Plan - Growth (fallback search if code changes)
BENCHMARK_SCHEME_CODE = 120716

# Keyword filters for keeping Direct Growth funds and dropping non-equity/payout noise
EXCLUDE_KEYWORDS = (
    "idcw", "dividend", "bonus", "regular", "payout", "reinvest",
    "liquid", "overnight", "money market", "ultra short", "low duration",
    "short duration", "medium duration", "long duration", "dynamic bond",
    "corporate bond", "credit risk", "gilt", "banking & psu", "banking and psu",
    "floater", "floating rate", "fmp", "fixed maturity", "target maturity",
    "arbitrage", "debt", "income plan", "g-sec", "sdl", "t-bill",
)

# Optional: tag core AMCs so you can easily filter them later in Excel/Claude
CORE_AMCS = ("hdfc", "motilal", "franklin", "helios")


def create_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    adapter = HTTPAdapter(max_retries=retries, pool_connections=MAX_WORKERS, pool_maxsize=MAX_WORKERS)
    session.mount("https://", adapter)
    return session


def is_target_scheme(name: str) -> bool:
    low = name.lower()
    if "direct" not in low or "growth" not in low:
        return False
    return not any(bad in low for bad in EXCLUDE_KEYWORDS)


def extract_amc(name: str) -> str:
    # Usually the first 1-3 words before "Mutual Fund" or scheme keyword
    match = re.match(r"^([A-Za-z0-9&.\-\s]+?)\s+(?:Mutual|Equity|Flexi|Mid|Small|Large|Multi|Focused|Index|Nifty|BSE|Sensex|Contra|Value|ELSS|Tax|Balanced|Aggressive|Dynamic|Sector|Thematic|Opportunities|Growth|Quant|Active|Bluechip|Emerging|Digital|Infra|Pharma|Healthcare|PSU|Defence|Defense|Momentum|Alpha)", name, re.IGNORECASE)
    if match:
        return match.group(1).strip()
    return " ".join(name.split()[:2])


def parse_nav_data(raw_data: List[Dict]) -> List[Tuple[datetime, float]]:
    parsed = []
    for row in raw_data:
        try:
            dt = datetime.strptime(row["date"], "%d-%m-%Y")
            nav = float(row["nav"])
            if nav > 0:
                parsed.append((dt, nav))
        except (KeyError, ValueError):
            continue
    # api.mfapi.in returns newest first; ensure sorted descending
    parsed.sort(key=lambda x: x[0], reverse=True)
    return parsed


def nav_on_or_before(history: List[Tuple[datetime, float]], target_date: datetime) -> Optional[float]:
    for dt, nav in history:
        if dt <= target_date:
            # Avoid matching wildly stale data (>15 days before target)
            if (target_date - dt).days <= 15:
                return nav
            return None
    return None


def calc_return(latest_nav: float, old_nav: Optional[float]) -> Optional[float]:
    if old_nav is None or old_nav <= 0:
        return None
    return round(((latest_nav / old_nav) - 1) * 100, 2)


def fetch_scheme_metrics(
    session: requests.Session,
    scheme_code: int,
    scheme_name: str,
    today: datetime,
) -> Optional[Dict]:
    try:
        resp = session.get(f"{BASE_URL}/{scheme_code}", timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            return None
        payload = resp.json()
    except Exception:
        return None

    meta = payload.get("meta", {})
    category = meta.get("scheme_category", "Unknown")
    fund_house = meta.get("fund_house") or extract_amc(scheme_name)

    # Extra safeguard using official category metadata
    cat_low = category.lower()
    if any(bad in cat_low for bad in ("debt", "liquid", "overnight", "money market", "gilt", "arbitrage", "fmp")):
        return None

    history = parse_nav_data(payload.get("data", []))
    if not history:
        return None

    latest_dt, latest_nav = history[0]
    if (today - latest_dt).days > STALE_DAYS_LIMIT:
        return None

    r_1m = calc_return(latest_nav, nav_on_or_before(history, latest_dt - timedelta(days=30)))
    r_3m = calc_return(latest_nav, nav_on_or_before(history, latest_dt - timedelta(days=91)))
    r_6m = calc_return(latest_nav, nav_on_or_before(history, latest_dt - timedelta(days=182)))
    r_1y = calc_return(latest_nav, nav_on_or_before(history, latest_dt - timedelta(days=365)))

    # Require at least 1Y return so ranking is apples-to-apples
    if r_1y is None:
        return None

    return {
        "scheme_code": scheme_code,
        "scheme_name": scheme_name,
        "fund_house": fund_house,
        "is_core_amc": any(c in (fund_house + " " + scheme_name).lower() for c in CORE_AMCS),
        "category": category,
        "latest_date": latest_dt.strftime("%Y-%m-%d"),
        "latest_nav": round(latest_nav, 4),
        "return_1m": r_1m,
        "return_3m": r_3m,
        "return_6m": r_6m,
        "return_1y": r_1y,
    }


def write_csv(path: str, rows: List[Dict], fieldnames: List[str]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    session = create_session()
    today = datetime.now()

    print("Fetching benchmark (UTI Nifty 50 Index Direct Growth)...")
    bench = fetch_scheme_metrics(session, BENCHMARK_SCHEME_CODE, "UTI Nifty 50 Index Direct Growth", today)
    bench_1y = bench["return_1y"] if bench else 0.0
    bench_6m = bench["return_6m"] if bench and bench["return_6m"] is not None else 0.0
    print(f"Benchmark 1Y: {bench_1y}% | 6M: {bench_6m}%")

    print("Fetching master scheme list...")
    all_schemes = session.get(BASE_URL, timeout=30).json()
    targets = [
        (s["schemeCode"], s["schemeName"])
        for s in all_schemes
        if is_target_scheme(s.get("schemeName", ""))
    ]
    print(f"Found {len(targets)} candidate Direct Growth schemes. Fetching NAV histories...")

    results: List[Dict] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(fetch_scheme_metrics, session, code, name, today): code
            for code, name in targets
        }
        for future in as_completed(futures):
            row = future.result()
            if row:
                row["alpha_1y_vs_nifty50"] = round(row["return_1y"] - bench_1y, 2)
                row["alpha_6m_vs_nifty50"] = (
                    round(row["return_6m"] - bench_6m, 2)
                    if row["return_6m"] is not None
                    else None
                )
                results.append(row)

    # Keep positive 1Y returns and sort descending by 1Y return (tie-break on 6M)
    positive_results = [r for r in results if r["return_1y"] > 0]
    positive_results.sort(
        key=lambda r: (r["return_1y"], r["return_6m"] if r["return_6m"] is not None else -999),
        reverse=True,
    )

    top_20 = positive_results[:20]

    fieldnames = [
        "scheme_code", "scheme_name", "fund_house", "is_core_amc", "category",
        "latest_date", "latest_nav", "return_1m", "return_3m", "return_6m",
        "return_1y", "alpha_6m_vs_nifty50", "alpha_1y_vs_nifty50",
    ]

    write_csv("latest_mf_returns.csv", positive_results, fieldnames)
    write_csv("top_20_mf_returns.csv", top_20, fieldnames)

    # Build clean Markdown table for stdout / GitHub Actions summary
    lines = [
        f"## Top 20 Direct Growth Mutual Funds (Updated {today.strftime('%Y-%m-%d')})",
        f"*Benchmark — Nifty 50 Index Direct Growth: **1Y: {bench_1y}% | 6M: {bench_6m}%***",
        f"*Total positive-1Y funds scanned: **{len(positive_results)}***",
        "",
        "| # | Scheme | Category | 1M % | 3M % | 6M % | 1Y % | 1Y vs Nifty |",
        "| :- | :- | :- | -: | -: | -: | -: | -: |",
    ]
    for i, r in enumerate(top_20, start=1):
        lines.append(
            f"| {i} | {r['scheme_name']} | {r['category']} | "
            f"{r['return_1m'] if r['return_1m'] is not None else '-'} | "
            f"{r['return_3m'] if r['return_3m'] is not None else '-'} | "
            f"{r['return_6m'] if r['return_6m'] is not None else '-'} | "
            f"**{r['return_1y']}** | {r['alpha_1y_vs_nifty50']:+.2f} |"
        )

    summary_md = "\n".join(lines)
    print("\n" + summary_md)

    with open("TOP_20.md", "w", encoding="utf-8") as f:
        f.write(summary_md + "\n")


if __name__ == "__main__":
    main()
