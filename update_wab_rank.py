"""
update_wab_rank.py
Pulls Wins Above Bubble (WAB) for every D1 team from Bart Torvik's team results CSV.

Outputs: data_raw/wab_rankings.csv with columns
    wab_rank   - 1 = best WAB
    team_wab   - team name, normalised to the same names KenPom uses (Torvik uses the same style)
    wab        - the WAB value itself (wins above what an average bubble team would have)

Notes
  * This is Torvik's WAB, not the NCAA's official figure. The two are built the same way
    (wins vs. what a bubble team, roughly No. 45 in NET, would be expected to have against
    the same schedule) but can differ a little. The dashboard labels it "WAB (Torvik)".
  * Tries plain `requests` first and falls back to headless Chrome (browser_fetch.py) if
    Torvik serves its browser-check page instead of the CSV.
  * If anything fails, the previous data_raw/wab_rankings.csv is left in place.
"""

import io
import os
from datetime import datetime

import pandas as pd
import requests

from update_kenpom_rank import normalise_kenpom_name

OUTPUT_PATH = "data_raw/wab_rankings.csv"
MIN_TEAMS = 300  # a real D1 table has ~360 rows; anything much smaller is a bad fetch

# Torvik spellings that neither KenPom's normaliser nor team_alias.csv knows. Maps to canonical names.
_TORVIK_EXTRA = {
    "Cal St. Northridge": "Cal State Northridge",
    "McNeese St.": "McNeese",
    "New Orleans": "LSU New Orleans",
    "Southeast Missouri St.": "Southeast Missouri State",
    "UMKC": "Kansas City",
}


def normalise_torvik_name(raw):
    name = normalise_kenpom_name(raw)
    return _TORVIK_EXTRA.get(name, name)


HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    )
}


def season_year(now=None):
    """Torvik names a season for the year it ends: 2026-27 -> 2027. New season starts in October."""
    now = now or datetime.now()
    return now.year + (1 if now.month >= 10 else 0)


def torvik_url(year):
    return f"https://barttorvik.com/{year}_team_results.csv"


def _looks_like_csv(text):
    head = (text or "").lstrip()[:200].lower()
    return bool(head) and not head.startswith("<") and "team" in head and "," in head


def fetch_csv_text(url):
    """Return the CSV text, or None. Plain request first, headless Chrome second."""
    try:
        r = requests.get(url, headers=HEADERS, timeout=30)
        if r.status_code == 200 and _looks_like_csv(r.text):
            return r.text
        print(f"  requests got status {r.status_code} / non-CSV body; trying headless Chrome")
    except Exception as e:
        print(f"  requests failed ({e}); trying headless Chrome")

    try:
        import time
        from browser_fetch import _get_driver

        driver = _get_driver()
        driver.get(url)
        body = ""
        # A browser-check page usually clears itself after a few seconds; wait up to ~60s for the CSV text.
        for _ in range(15):
            time.sleep(4)
            body = driver.execute_script("return document.body ? document.body.innerText : ''") or ""
            if _looks_like_csv(body):
                return body.strip()
        print(f"  headless Chrome still not CSV after 60s. title={driver.title!r} body starts: {body[:160]!r}")
    except Exception as e:
        print(f"  headless Chrome failed: {e}")
    return None


def parse_torvik_csv(text):
    """Turn Torvik's team results CSV text into the wab_rankings frame. Returns None if unusable."""
    df = pd.read_csv(io.StringIO(text))
    by_lower = {str(c).strip().lower(): c for c in df.columns}

    team_col = by_lower.get("team")
    wab_col = by_lower.get("wab")
    if team_col is None or wab_col is None:
        print(f"  Missing team/WAB columns. Got: {list(df.columns)[:12]} ...")
        return None

    out = pd.DataFrame({
        "team_wab": df[team_col].astype(str).apply(normalise_torvik_name),
        "wab": pd.to_numeric(df[wab_col], errors="coerce"),
    })

    rank_col = by_lower.get("wab rk") or by_lower.get("wab rank")
    if rank_col is not None:
        out["wab_rank"] = pd.to_numeric(df[rank_col], errors="coerce")
    else:
        out["wab_rank"] = float("nan")
    # No usable rank column: rank by WAB value, best first, ties share a rank.
    missing = out["wab_rank"].isna()
    if missing.any():
        out.loc[missing, "wab_rank"] = out["wab"].rank(ascending=False, method="min")[missing]

    out = out.dropna(subset=["wab", "wab_rank"])
    out["wab_rank"] = out["wab_rank"].astype(int)
    out = out.drop_duplicates(subset=["team_wab"]).sort_values("wab_rank").reset_index(drop=True)
    return out[["wab_rank", "team_wab", "wab"]]


def main():
    year = season_year()
    url = torvik_url(year)
    print(f"Fetching WAB from Torvik ({url})...")

    text = fetch_csv_text(url)
    df = parse_torvik_csv(text) if text else None

    if df is None or len(df) < MIN_TEAMS:
        if os.path.exists(OUTPUT_PATH):
            print(f"Failed to fetch usable WAB data. Keeping existing {OUTPUT_PATH}")
        else:
            print("Failed to fetch WAB data.")
        return

    os.makedirs("data_raw", exist_ok=True)
    df.to_csv(OUTPUT_PATH, index=False)
    print(f"Saved {len(df)} WAB rankings to {OUTPUT_PATH}")
    print(df.head(10).to_string(index=False))


if __name__ == "__main__":
    main()
