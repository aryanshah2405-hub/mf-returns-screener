import csv
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://api.mfapi.in/mf"
MAX_WORKERS = 6
RETRY_WORKERS = 3
REQUEST_TIMEOUT = 20
STALE_DAYS_LIMIT = 10  # Skip merged/wound-up funds with stale NAVs

# Benchmark: UTI Nifty 50 Index Fund - Direct Plan - Growth
BENCHMARK_SCHEME_CODE = 120716

# Keyword filters for keeping Direct Growth funds and dropping non-target debt/payout noise
# Note: "banking & psu", "banking and psu", and "debt" are removed so Banking & PSU Debt funds are kept
EXCLUDE_KEYWORDS = (
    "idcw", "dividend", "bonus", "regular", "payout", "reinvest",
    "liquid", "overnight", "money market", "ultra short", "low duration",
    "short duration", "medium duration", "long duration", "dynamic bond",
    "corporate bond", "credit risk", "gilt",
    "floater", "floating rate", "fmp", "fixed maturity", "target maturity",
    "arbitrage", "income plan", "g-sec", "sdl", "t-bill",
)

# Tag core AMCs so you can toggle them in the web screener or filter in Excel/Claude
CORE_AMCS = ("hdfc", "motilal", "franklin", "helios")


def create_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=4,
        backoff_factor=1.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    adapter = HTTPAdapter(
        max_retries=retries,
        pool_connections=MAX_WORKERS,
        pool_maxsize=MAX_WORKERS,
    )
    session.mount("https://", adapter)
    return session


def is_target_scheme(name: str) -> bool:
    low = name.lower()
    if "direct" not in low or "growth" not in low:
        return False
    return not any(bad in low for bad in EXCLUDE_KEYWORDS)


def extract_amc(name: str) -> str:
    match = re.match(
        r"^([A-Za-z0-9&.\-\s]+?)\s+(?:Mutual|Equity|Flexi|Mid|Small|Large|Multi|Focused|Index|Nifty|BSE|Sensex|Contra|Value|ELSS|Tax|Balanced|Aggressive|Dynamic|Sector|Thematic|Opportunities|Growth|Quant|Active|Bluechip|Emerging|Digital|Infra|Pharma|Healthcare|PSU|Banking|Defence|Defense|Momentum|Alpha)",
        name,
        re.IGNORECASE,
    )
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
    parsed.sort(key=lambda x: x[0], reverse=True)
    return parsed


def nav_on_or_before(history: List[Tuple[datetime, float]], target_date: datetime) -> Optional[float]:
    for dt, nav in history:
        if dt <= target_date:
            if (target_date - dt).days <= 15:
                return nav
            return None
    return None


def calc_return(latest_nav: float, old_nav: Optional[float]) -> Optional[float]:
    if old_nav is None or old_nav <= 0:
        return None
    return round(((latest_nav / old_nav) - 1) * 100, 2)


def calc_cagr(latest_nav: float, old_nav: Optional[float], years: float) -> Optional[float]:
    if old_nav is None or old_nav <= 0 or years <= 0:
        return None
    return round((((latest_nav / old_nav) ** (1 / years)) - 1) * 100, 2)


def fetch_scheme_metrics(
    session: requests.Session,
    scheme_code: int,
    scheme_name: str,
    today: datetime,
) -> Tuple[str, Optional[Dict]]:
    """Returns (status, data) where status is 'ok', 'skip', or 'error'."""
    try:
        resp = session.get(f"{BASE_URL}/{scheme_code}", timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            return "error", None
        payload = resp.json()
    except Exception:
        return "error", None

    meta = payload.get("meta", {})
    category = meta.get("scheme_category", "Unknown")
    fund_house = meta.get("fund_house") or extract_amc(scheme_name)

    cat_low = category.lower()
    name_low = scheme_name.lower()
    is_banking_psu = (
        ("banking" in cat_low and "psu" in cat_low)
        or ("banking" in name_low and "psu" in name_low)
    )
    if not is_banking_psu and any(
        bad in cat_low for bad in ("debt", "liquid", "overnight", "money market", "gilt", "arbitrage", "fmp")
    ):
        return "skip", None

    history = parse_nav_data(payload.get("data", []))
    if not history:
        return "skip", None

    latest_dt, latest_nav = history[0]
    if (today - latest_dt).days > STALE_DAYS_LIMIT:
        return "skip", None

    r_1m = calc_return(latest_nav, nav_on_or_before(history, latest_dt - timedelta(days=30)))
    r_3m = calc_return(latest_nav, nav_on_or_before(history, latest_dt - timedelta(days=91)))
    r_6m = calc_return(latest_nav, nav_on_or_before(history, latest_dt - timedelta(days=182)))
    r_1y = calc_return(latest_nav, nav_on_or_before(history, latest_dt - timedelta(days=365)))
    r_3y = calc_cagr(latest_nav, nav_on_or_before(history, latest_dt - timedelta(days=1095)), 3)

    return "ok", {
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
        "return_3y": r_3y,
    }


def write_csv(path: str, rows: List[Dict], fieldnames: List[str]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def run_batch(
    session: requests.Session,
    schemes: List[Tuple[int, str]],
    today: datetime,
    workers: int,
) -> Tuple[List[Dict], List[Tuple[int, str]], int]:
    ok_rows: List[Dict] = []
    failed: List[Tuple[int, str]] = []
    skipped = 0

    with ThreadPoolExecutor(max_workers=workers) as executor:
        future_map = {
            executor.submit(fetch_scheme_metrics, session, code, name, today): (code, name)
            for code, name in schemes
        }
        for future in as_completed(future_map):
            scheme = future_map[future]
            status, row = future.result()
            if status == "ok" and row is not None:
                ok_rows.append(row)
            elif status == "error":
                failed.append(scheme)
            else:
                skipped += 1

    return ok_rows, failed, skipped


def main() -> None:
    session = create_session()
    today = datetime.now()

    print("Fetching benchmark (UTI Nifty 50 Index Direct Growth)...")
    _, bench = fetch_scheme_metrics(session, BENCHMARK_SCHEME_CODE, "UTI Nifty 50 Index Direct Growth", today)
    bench_3y = bench["return_3y"] if bench and bench["return_3y"] is not None else 0.0
    bench_1y = bench["return_1y"] if bench and bench["return_1y"] is not None else 0.0
    bench_6m = bench["return_6m"] if bench and bench["return_6m"] is not None else 0.0
    print(f"Benchmark 3Y CAGR: {bench_3y}% | 1Y: {bench_1y}% | 6M: {bench_6m}%")

    print("Fetching master scheme list...")
    all_schemes = session.get(BASE_URL, timeout=30).json()
    targets = [
        (s["schemeCode"], s["schemeName"])
        for s in all_schemes
        if is_target_scheme(s.get("schemeName", ""))
    ]
    print(f"Found {len(targets)} candidate Direct Growth schemes. Starting pass 1...")

    results, failed, skipped = run_batch(session, targets, today, MAX_WORKERS)
    print(f"Pass 1 done -> ok: {len(results)} | skipped: {skipped} | failed: {len(failed)}")

    if failed:
        print(f"Cooling down 5s, then retrying {len(failed)} failed schemes...")
        time.sleep(5)
        retry_ok, still_failed, retry_skipped = run_batch(session, failed, today, RETRY_WORKERS)
        results.extend(retry_ok)
        skipped += retry_skipped
        failed = still_failed
        print(f"Retry pass done -> recovered: {len(retry_ok)} | still failed: {len(failed)}")

    for row in results:
        row["alpha_3y_vs_nifty50"] = (
            round(row["return_3y"] - bench_3y, 2)
            if row["return_3y"] is not None
            else None
        )
        row["alpha_1y_vs_nifty50"] = (
            round(row["return_1y"] - bench_1y, 2)
            if row["return_1y"] is not None
            else None
        )
        row["alpha_6m_vs_nifty50"] = (
            round(row["return_6m"] - bench_6m, 2)
            if row["return_6m"] is not None
            else None
        )

    # Keep ALL active Direct Growth funds (positive, negative, newer funds, and Banking & PSU Debt)
    results.sort(
        key=lambda r: (
            r["return_1y"] if r["return_1y"] is not None else -9999,
            r["return_3y"] if r["return_3y"] is not None else -9999,
            r["return_6m"] if r["return_6m"] is not None else -9999,
            r["return_3m"] if r["return_3m"] is not None else -9999,
            r["return_1m"] if r["return_1m"] is not None else -9999,
        ),
        reverse=True,
    )

    top_20 = results[:20]

    fieldnames = [
        "scheme_code", "scheme_name", "fund_house", "is_core_amc", "category",
        "latest_date", "latest_nav", "return_1m", "return_3m", "return_6m",
        "return_1y", "return_3y",
        "alpha_6m_vs_nifty50", "alpha_1y_vs_nifty50", "alpha_3y_vs_nifty50",
    ]

    write_csv("latest_mf_returns.csv", results, fieldnames)
    write_csv("top_20_mf_returns.csv", top_20, fieldnames)

    with open("data.json", "w", encoding="utf-8") as f:
        json.dump(
            {
                "updated_at": today.strftime("%Y-%m-%d %H:%M UTC"),
                "benchmark_3y": bench_3y,
                "benchmark_1y": bench_1y,
                "benchmark_6m": bench_6m,
                "funds": results,
            },
            f,
        )

    lines = [
        f"## Top 20 Direct Growth Mutual Funds (Updated {today.strftime('%Y-%m-%d')})",
        f"*Benchmark — Nifty 50 Index Direct Growth: **3Y CAGR: {bench_3y}% | 1Y: {bench_1y}% | 6M: {bench_6m}%***",
        f"*Active funds saved: **{len(results)}** | Skipped (stale/non-target debt): **{skipped}** | Failed after retry: **{len(failed)}***",
        "",
        "| # | Scheme | Category | 1M % | 3M % | 6M % | 1Y % | 3Y CAGR % | 1Y vs Nifty | 3Y vs Nifty |",
        "| :- | :- | :- | -: | -: | -: | -: | -: | -: | -: |",
    ]
    for i, r in enumerate(top_20, start=1):
        r1m = r["return_1m"] if r["return_1m"] is not None else "-"
        r3m = r["return_3m"] if r["return_3m"] is not None else "-"
        r6m = r["return_6m"] if r["return_6m"] is not None else "-"
        r1y = f"**{r['return_1y']}**" if r["return_1y"] is not None else "-"
        r3y = r["return_3y"] if r["return_3y"] is not None else "-"
        alpha1 = f"{r['alpha_1y_vs_nifty50']:+.2f}" if r["alpha_1y_vs_nifty50"] is not None else "-"
        alpha3 = f"{r['alpha_3y_vs_nifty50']:+.2f}" if r["alpha_3y_vs_nifty50"] is not None else "-"
        lines.append(
            f"| {i} | {r['scheme_name']} | {r['category']} | "
            f"{r1m} | {r3m} | {r6m} | {r1y} | {r3y} | {alpha1} | {alpha3} |"
        )

    summary_md = "\n".join(lines)
    print("\n" + summary_md)

    with open("TOP_20.md", "w", encoding="utf-8") as f:
        f.write(summary_md + "\n")


if __name__ == "__main__":
    main()
