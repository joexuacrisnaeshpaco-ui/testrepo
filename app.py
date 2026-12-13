import argparse
import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import pandas as pd

try:
    import updater as market_updater
except Exception:
    market_updater = None

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
FILE_PATH = os.path.join(BASE_DIR, "test_data.xlsx")
LIVE_SYNC_INTERVAL_SECONDS = 60
PHT_TZ = timezone(timedelta(hours=8))

_CACHE_LOCK = threading.Lock()
_CACHE_STATE = {"sig": None, "payload": None}
_SYNC_LOCK = threading.Lock()


def get_pse_market_status() -> dict:
    """Computes live PSE regular trading session status (Mon-Fri 09:30-14:50 PHT)."""
    now_pht = datetime.now(PHT_TZ)
    is_weekday = now_pht.weekday() < 5
    hm = (now_pht.hour, now_pht.minute)
    is_open = is_weekday and ((9, 30) <= hm <= (14, 50))
    return {
        "marketOpen": is_open,
        "marketLabel": "PSE OPEN" if is_open else "PSE CLOSED",
    }


def _enrich_payload_meta(base_payload: dict, file_mtime: float | None = None) -> dict:
    """Attaches fresh live market/sync metadata without mutating the cached Excel dict."""
    meta = (
        market_updater.get_last_sync_meta()
        if market_updater and hasattr(market_updater, "get_last_sync_meta")
        else {"source": None, "syncedAt": None, "error": None}
    )
    market_status = get_pse_market_status()

    synced_at = meta.get("syncedAt")
    if not synced_at and file_mtime is not None:
        synced_at = datetime.fromtimestamp(file_mtime, PHT_TZ).strftime("%H:%M")

    sync_source = meta.get("source") or ("Workbook" if file_mtime is not None else None)

    out = dict(base_payload)
    out["syncSource"] = sync_source
    out["lastSyncedAt"] = synced_at
    out["syncError"] = meta.get("error")
    out["marketOpen"] = market_status["marketOpen"]
    out["marketLabel"] = market_status["marketLabel"]
    return out


def sync_market_data(backfill: bool = False, wait: bool = False) -> tuple[bool, str]:
    """Runs updater.update_workbook safely under a lock to refresh test_data.xlsx."""
    if market_updater is None:
        return False, "Market updater module is unavailable."
    acquired = _SYNC_LOCK.acquire(timeout=15) if wait else _SYNC_LOCK.acquire(blocking=False)
    if not acquired:
        return False, "A market sync is already in progress."
    try:
        ok = bool(market_updater.update_workbook(FILE_PATH, backfill=backfill))
        meta = market_updater.get_last_sync_meta() if hasattr(market_updater, "get_last_sync_meta") else {}
        if ok:
            src = meta.get("source") or "PSE feed"
            at = meta.get("syncedAt") or datetime.now(PHT_TZ).strftime("%H:%M")
            return True, f"Synced latest quotes via {src} ({at})"
        return False, meta.get("error") or "Unable to refresh market data right now."
    except Exception as exc:
        print(f"Background market sync error: {exc}")
        return False, f"Sync error: {exc}"
    finally:
        _SYNC_LOCK.release()


def _background_sync_loop(stop_event: threading.Event):
    """Periodically refreshes test_data.xlsx while the popup is open."""
    while not stop_event.wait(LIVE_SYNC_INTERVAL_SECONDS):
        sync_market_data(backfill=False, wait=False)


# --- ORIGINAL EXCEL BACKEND HELPERS ---
def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    df.columns = [str(c).strip() for c in df.columns]
    rules = [
        ("date", "Date"),
        ("company", "Company Name"),
        ("ticker", "Ticker Symbol"),
        ("symbol", "Ticker Symbol"),
        ("price", "Last Traded Price"),
        ("change", "Percent Change"),
        ("percent", "Percent Change"),
    ]
    col_map = {
        c: target
        for c in df.columns
        for key, target in rules
        if key in c.lower()
    }
    return df.rename(columns=col_map)


def load_workbook_payload(force: bool = False) -> dict:
    """Reads RawData and History from test_data.xlsx and attaches live market metadata."""
    if not os.path.exists(FILE_PATH):
        return _enrich_payload_meta(
            {
                "status": "NO WORKBOOK",
                "latestDate": None,
                "earliestDate": None,
                "availableDates": [],
                "error": f"Workbook Not Found: Could not locate test_data.xlsx in {BASE_DIR}.",
                "stocks": [],
            }
        )

    try:
        stat = os.stat(FILE_PATH)
        sig = (stat.st_mtime_ns, stat.st_size)
        file_mtime = stat.st_mtime
    except OSError as exc:
        return _enrich_payload_meta(
            {
                "status": "ERROR",
                "latestDate": None,
                "earliestDate": None,
                "availableDates": [],
                "error": f"Unable to access test_data.xlsx: {exc}",
                "stocks": [],
            }
        )

    with _CACHE_LOCK:
        if not force and _CACHE_STATE["sig"] == sig and _CACHE_STATE["payload"] is not None:
            return _enrich_payload_meta(_CACHE_STATE["payload"], file_mtime=file_mtime)

    try:
        xl = pd.ExcelFile(FILE_PATH, engine="openpyxl")
        raw_sheet = "RawData" if "RawData" in xl.sheet_names else xl.sheet_names[0]
        raw_df = normalize_columns(pd.read_excel(xl, sheet_name=raw_sheet))
        history_df = (
            normalize_columns(pd.read_excel(xl, sheet_name="History"))
            if "History" in xl.sheet_names
            else pd.DataFrame(
                columns=[
                    "Date",
                    "Company Name",
                    "Ticker Symbol",
                    "Last Traded Price",
                    "Percent Change",
                ]
            )
        )

        for df, drop_na in ((raw_df, True), (history_df, False)):
            if "Ticker Symbol" in df.columns:
                if drop_na:
                    df.dropna(subset=["Ticker Symbol"], inplace=True)
                    df.reset_index(drop=True, inplace=True)
                df["Ticker Symbol"] = df["Ticker Symbol"].astype(str).str.strip()
            for col in ("Last Traded Price", "Percent Change"):
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")

        # Group real Excel History rows by ticker, sorted chronologically and deduplicated per date
        history_by_ticker = {}
        all_dates = []

        if not history_df.empty and "Ticker Symbol" in history_df.columns and "Date" in history_df.columns:
            hist_clean = history_df.copy()
            hist_clean["DateDT"] = pd.to_datetime(hist_clean["Date"], errors="coerce")
            hist_clean = hist_clean.dropna(subset=["DateDT", "Last Traded Price"])

            for ticker, grp in hist_clean.groupby("Ticker Symbol", sort=False):
                grp = grp.sort_values("DateDT").drop_duplicates("DateDT", keep="last")
                rows = []
                for _, hrow in grp.iterrows():
                    dt_str = hrow["DateDT"].strftime("%Y-%m-%d")
                    all_dates.append(dt_str)
                    chg_val = hrow.get("Percent Change")
                    rows.append(
                        {
                            "date": dt_str,
                            "close": float(hrow["Last Traded Price"]),
                            "change": float(chg_val) if pd.notna(chg_val) else 0.0,
                        }
                    )
                history_by_ticker[ticker] = rows

        if "Date" in raw_df.columns:
            valid_raw = (
                raw_df.dropna(subset=["Last Traded Price"])
                if "Last Traded Price" in raw_df.columns
                else raw_df
            )
            parsed_raw = pd.to_datetime(valid_raw["Date"], errors="coerce").dropna()
            for dt in parsed_raw:
                all_dates.append(dt.strftime("%Y-%m-%d"))

        available_dates = sorted(set(all_dates))
        latest_date = available_dates[-1] if available_dates else None
        earliest_date = available_dates[0] if available_dates else None

        stocks = []
        for _, row in raw_df.iterrows():
            ticker = str(row.get("Ticker Symbol", "")).strip()
            if not ticker:
                continue
            comp_raw = row.get("Company Name")
            company = str(comp_raw).strip() if pd.notna(comp_raw) and str(comp_raw).strip() else ticker
            price_val = row.get("Last Traded Price")
            chg_val = row.get("Percent Change")

            stocks.append(
                {
                    "symbol": ticker,
                    "name": company,
                    "price": float(price_val) if pd.notna(price_val) else None,
                    "change": float(chg_val) if pd.notna(chg_val) else 0.0,
                    "history": history_by_ticker.get(ticker, []),
                }
            )

        payload = {
            "status": "UPDATED",
            "latestDate": latest_date,
            "earliestDate": earliest_date,
            "availableDates": available_dates,
            "error": None,
            "stocks": stocks,
        }

        with _CACHE_LOCK:
            _CACHE_STATE["sig"] = sig
            _CACHE_STATE["payload"] = payload

        return _enrich_payload_meta(payload, file_mtime=file_mtime)

    except PermissionError:
        return _enrich_payload_meta(
            {
                "status": "LOCKED",
                "latestDate": None,
                "earliestDate": None,
                "availableDates": [],
                "error": "Workbook Locked: Close test_data.xlsx in Excel and try again.",
                "stocks": [],
            },
            file_mtime=file_mtime,
        )
    except Exception as exc:
        return _enrich_payload_meta(
            {
                "status": "ERROR",
                "latestDate": None,
                "earliestDate": None,
                "availableDates": [],
                "error": f"Workbook Unreadable: {exc}",
                "stocks": [],
            },
            file_mtime=file_mtime,
        )


# --- EMBEDDED DARK-THEME DESKTOP UI ---
CSS_CODE = r"""
:root {
  --bg-backdrop: #0c0d10;
  --bg-bar: #111318;
  --bg-card: #14161a;
  --bg-elevated: #1c1f26;
  --bg-hover: #1b1f27;
  --border-subtle: #21242c;
  --border-card: #23262e;
  --border-strong: #2e3340;
  --text-primary: #f3f4f6;
  --text-secondary: #a1a8b5;
  --text-muted: #6e7687;
  --gain: #22c55e;
  --gain-bg: rgba(34, 197, 94, 0.13);
  --loss: #ef4444;
  --loss-bg: rgba(239, 68, 68, 0.13);
  --flat: #94a3b8;
  --flat-bg: rgba(148, 163, 184, 0.12);
  --accent: #3b82f6;
  --accent-bright: #60a5fa;
  --accent-bg: rgba(59, 130, 246, 0.14);
  --amber: #f59e0b;
}

* {
  box-sizing: border-box;
  margin: 0;
  padding: 0;
  font-family: "Segoe UI", -apple-system, BlinkMacSystemFont, "Inter", Roboto, sans-serif;
}

html, body {
  width: 100%;
  height: 100%;
  background: var(--bg-backdrop);
  color: var(--text-primary);
  overflow: hidden;
  user-select: none;
  color-scheme: dark;
  -webkit-font-smoothing: antialiased;
}

.popup-shell {
  width: 100vw;
  height: 100vh;
  min-width: 760px;
  background: var(--bg-backdrop);
  display: flex;
  flex-direction: column;
  overflow: hidden;
  position: relative;
}

/* TOP BAR */
.top-bar {
  height: 50px;
  min-height: 50px;
  padding: 0 22px;
  background: var(--bg-bar);
  border-bottom: 1px solid var(--border-subtle);
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  position: relative;
  z-index: 40;
}

.brand {
  display: flex;
  align-items: center;
  gap: 9px;
  min-width: 0;
}

.brand-icon {
  width: 26px;
  height: 26px;
  border-radius: 7px;
  background: linear-gradient(135deg, #1d2638 0%, #151c29 100%);
  border: 1px solid rgba(59, 130, 246, 0.35);
  display: flex;
  align-items: flex-end;
  justify-content: center;
  gap: 3px;
  padding: 6px 5px;
  flex-shrink: 0;
}

.brand-icon span {
  width: 3px;
  border-radius: 1.5px;
}

.brand-icon span:nth-child(1) { height: 6px; background: #60a5fa; }
.brand-icon span:nth-child(2) { height: 12px; background: #3b82f6; }
.brand-icon span:nth-child(3) { height: 9px; background: #22c55e; }

.brand-title {
  font-size: 14px;
  font-weight: 700;
  color: var(--text-primary);
  letter-spacing: -0.1px;
  white-space: nowrap;
}

.status-pill {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 3px 9px;
  border-radius: 999px;
  font-size: 10.5px;
  font-weight: 700;
  letter-spacing: 0.4px;
  background: var(--gain-bg);
  color: #4ade80;
  border: 1px solid rgba(34, 197, 94, 0.25);
  white-space: nowrap;
}

.status-pill::before {
  content: "";
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--gain);
  box-shadow: 0 0 8px rgba(34, 197, 94, 0.8);
}

.status-pill.closed {
  background: rgba(148, 163, 184, 0.11);
  color: #cbd5e1;
  border-color: rgba(148, 163, 184, 0.24);
}

.status-pill.closed::before {
  background: #94a3b8;
  box-shadow: none;
}

.status-pill.archive {
  background: rgba(245, 158, 11, 0.14);
  color: #fbbf24;
  border-color: rgba(245, 158, 11, 0.3);
}

.status-pill.archive::before {
  background: var(--amber);
  box-shadow: 0 0 8px rgba(245, 158, 11, 0.7);
}

.status-pill.error {
  background: var(--loss-bg);
  color: #f87171;
  border-color: rgba(239, 68, 68, 0.3);
}

.status-pill.error::before {
  background: var(--loss);
  box-shadow: 0 0 8px rgba(239, 68, 68, 0.7);
}

.sync-meta-chip {
  font-size: 11px;
  font-weight: 500;
  color: var(--text-muted);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  font-variant-numeric: tabular-nums;
}

.top-right {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-shrink: 0;
}

/* REFRESH BUTTON */
.refresh-btn {
  height: 30px;
  padding: 0 10px;
  border-radius: 8px;
  border: 1px solid var(--border-card);
  background: var(--bg-card);
  color: var(--text-secondary);
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
  transition: background 0.14s ease, color 0.14s ease, border-color 0.14s ease;
}

.refresh-btn:hover:not(:disabled) {
  background: var(--bg-elevated);
  color: var(--text-primary);
  border-color: var(--border-strong);
}

.refresh-btn:disabled {
  opacity: 0.65;
  cursor: wait;
}

.refresh-btn.spinning svg {
  animation: spin360 0.75s linear infinite;
  color: var(--accent-bright);
}

@keyframes spin360 {
  from { transform: rotate(0deg); }
  to { transform: rotate(360deg); }
}

/* CUSTOM DARK DATE PICKER */
.date-nav-wrap {
  position: relative;
  display: flex;
  align-items: center;
  gap: 6px;
}

body.in-detail .date-nav-wrap {
  display: none;
}

.date-stepper-group {
  display: inline-flex;
  align-items: center;
  background: var(--bg-card);
  border: 1px solid var(--border-card);
  border-radius: 9px;
  padding: 2px;
  gap: 2px;
}

.date-step-btn {
  width: 26px;
  height: 26px;
  border: none;
  background: transparent;
  color: var(--text-secondary);
  border-radius: 6px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
  transition: background 0.14s ease, color 0.14s ease;
}

.date-step-btn:hover:not(:disabled) {
  background: var(--bg-elevated);
  color: var(--text-primary);
}

.date-step-btn:disabled {
  opacity: 0.3;
  cursor: not-allowed;
}

.date-trigger-btn {
  height: 26px;
  padding: 0 9px;
  border: none;
  background: transparent;
  color: var(--text-primary);
  border-radius: 6px;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 12.5px;
  font-weight: 600;
  cursor: pointer;
  transition: background 0.14s ease, color 0.14s ease;
  font-variant-numeric: tabular-nums;
}

.date-trigger-btn:hover,
.date-trigger-btn.open {
  background: var(--bg-elevated);
}

.date-trigger-btn svg.cal-ic {
  color: var(--accent-bright);
  flex-shrink: 0;
}

.date-trigger-btn svg.chev-ic {
  color: var(--text-muted);
  transition: transform 0.15s ease;
}

.date-trigger-btn.open svg.chev-ic {
  transform: rotate(180deg);
}

.archive-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--amber);
  display: inline-block;
}

.archive-dot.hidden {
  display: none;
}

.latest-jump-btn {
  height: 30px;
  padding: 0 9px;
  border-radius: 8px;
  border: 1px solid rgba(59, 130, 246, 0.35);
  background: rgba(59, 130, 246, 0.14);
  color: var(--accent-bright);
  font-size: 11.5px;
  font-weight: 600;
  cursor: pointer;
  transition: background 0.14s ease, border-color 0.14s ease;
}

.latest-jump-btn:hover {
  background: rgba(59, 130, 246, 0.24);
  border-color: rgba(96, 165, 250, 0.55);
}

.latest-jump-btn.hidden {
  display: none;
}

/* FLOATING DARK CALENDAR POPOVER */
.date-popover {
  position: absolute;
  top: calc(100% + 8px);
  right: 0;
  width: 286px;
  background: #161920;
  border: 1px solid var(--border-strong);
  border-radius: 12px;
  padding: 12px;
  box-shadow: 0 20px 48px rgba(0, 0, 0, 0.68), 0 0 0 1px rgba(255, 255, 255, 0.03);
  z-index: 80;
}

.date-popover.hidden {
  display: none;
}

.cal-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 10px;
}

.cal-month-title {
  font-size: 13px;
  font-weight: 700;
  color: var(--text-primary);
  letter-spacing: 0.1px;
}

.cal-nav-btn {
  width: 26px;
  height: 26px;
  border: 1px solid var(--border-card);
  background: var(--bg-card);
  color: var(--text-secondary);
  border-radius: 7px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
  transition: background 0.14s ease, color 0.14s ease, border-color 0.14s ease;
}

.cal-nav-btn:hover {
  background: var(--bg-elevated);
  color: var(--text-primary);
  border-color: var(--border-strong);
}

.cal-weekdays {
  display: grid;
  grid-template-columns: repeat(7, 1fr);
  margin-bottom: 6px;
  text-align: center;
  font-size: 10px;
  font-weight: 700;
  letter-spacing: 0.5px;
  color: var(--text-muted);
}

.cal-grid {
  display: grid;
  grid-template-columns: repeat(7, 1fr);
  gap: 3px;
}

.cal-cell {
  height: 33px;
  border-radius: 8px;
  border: 1px solid transparent;
  background: transparent;
  color: var(--text-muted);
  font-size: 12px;
  font-weight: 500;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  position: relative;
  font-variant-numeric: tabular-nums;
  transition: background 0.12s ease, color 0.12s ease, border-color 0.12s ease;
}

.cal-cell.outside {
  opacity: 0.22;
}

.cal-cell.unavailable {
  color: #3f4654;
  cursor: default;
}

.cal-cell.available {
  color: #e5e7eb;
  font-weight: 600;
  background: rgba(255, 255, 255, 0.03);
  cursor: pointer;
}

.cal-cell.available::after {
  content: "";
  width: 4px;
  height: 4px;
  border-radius: 50%;
  background: var(--accent);
  position: absolute;
  bottom: 3px;
}

.cal-cell.available:hover {
  background: rgba(59, 130, 246, 0.2);
  border-color: rgba(59, 130, 246, 0.45);
  color: #ffffff;
}

.cal-cell.is-latest:not(.selected) {
  border-color: rgba(34, 197, 94, 0.5);
}

.cal-cell.is-latest:not(.selected)::after {
  background: var(--gain);
}

.cal-cell.selected {
  background: var(--accent);
  color: #ffffff;
  font-weight: 700;
  border-color: var(--accent-bright);
  box-shadow: 0 2px 10px rgba(59, 130, 246, 0.45);
}

.cal-cell.selected::after {
  background: #ffffff;
}

.cal-footer {
  margin-top: 10px;
  padding-top: 9px;
  border-top: 1px solid var(--border-subtle);
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: 11px;
  color: var(--text-muted);
}

.cal-latest-link {
  border: none;
  background: transparent;
  color: var(--accent-bright);
  font-size: 11.5px;
  font-weight: 600;
  cursor: pointer;
  padding: 2px 4px;
  border-radius: 5px;
}

.cal-latest-link:hover {
  background: rgba(59, 130, 246, 0.14);
}

.icon-close {
  width: 28px;
  height: 28px;
  border: 1px solid transparent;
  background: transparent;
  border-radius: 7px;
  font-size: 18px;
  color: var(--text-muted);
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  line-height: 1;
  transition: background 0.14s ease, color 0.14s ease;
}

.icon-close:hover {
  background: var(--bg-elevated);
  color: var(--text-primary);
}

/* ERROR BANNER */
.error-banner {
  margin: 10px 22px 0;
  padding: 9px 14px;
  border-radius: 9px;
  background: rgba(239, 68, 68, 0.12);
  border: 1px solid rgba(239, 68, 68, 0.3);
  color: #fca5a5;
  font-size: 12.5px;
  font-weight: 600;
}

.error-banner.hidden {
  display: none;
}

/* MAIN VIEW CONTAINERS */
.content-area {
  flex: 1;
  padding: 13px 22px 13px;
  display: none;
  flex-direction: column;
  min-height: 0;
}

.content-area.active {
  display: flex;
}

/* WATCHLIST HEADER + FILTER BAR */
.watchlist-header-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 10px;
}

.watchlist-title-group {
  display: flex;
  align-items: center;
  gap: 12px;
  min-width: 0;
}

.section-title {
  font-size: 19px;
  font-weight: 700;
  color: var(--text-primary);
  letter-spacing: -0.25px;
}

.breadth-strip {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  padding: 4px 10px;
  border-radius: 8px;
  background: var(--bg-card);
  border: 1px solid var(--border-card);
  font-size: 11.5px;
  font-weight: 600;
  font-variant-numeric: tabular-nums;
}

.breadth-item {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}

.breadth-item.up { color: #4ade80; }
.breadth-item.flat { color: var(--text-secondary); }
.breadth-item.down { color: #f87171; }
.breadth-sep { color: #363c4a; }

.add-stock-btn {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  height: 31px;
  padding: 0 12px;
  border-radius: 8px;
  border: 1px solid rgba(59, 130, 246, 0.45);
  background: rgba(59, 130, 246, 0.16);
  color: #93c5fd;
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
  transition: background 0.14s ease, border-color 0.14s ease, color 0.14s ease;
}

.add-stock-btn:hover {
  background: var(--accent);
  border-color: var(--accent-bright);
  color: #ffffff;
}

.filter-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  margin-bottom: 10px;
}

.filter-left {
  display: flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
  flex: 1;
}

.search-box {
  position: relative;
  display: flex;
  align-items: center;
  width: 240px;
  max-width: 100%;
}

.search-box svg.search-ic {
  position: absolute;
  left: 10px;
  color: var(--text-muted);
  pointer-events: none;
}

.search-input {
  width: 100%;
  height: 31px;
  padding: 0 28px 0 30px;
  border-radius: 8px;
  border: 1px solid var(--border-card);
  background: var(--bg-card);
  color: var(--text-primary);
  font-size: 12px;
  outline: none;
  user-select: text;
  transition: border-color 0.14s ease, background 0.14s ease;
}

.search-input::placeholder {
  color: var(--text-muted);
}

.search-input:focus {
  border-color: var(--accent);
  background: #171a21;
}

.search-clear-btn {
  position: absolute;
  right: 6px;
  width: 20px;
  height: 20px;
  border: none;
  border-radius: 5px;
  background: transparent;
  color: var(--text-muted);
  font-size: 14px;
  line-height: 1;
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  justify-content: center;
}

.search-clear-btn:hover {
  color: var(--text-primary);
  background: var(--bg-elevated);
}

.search-clear-btn.hidden {
  display: none;
}

.filter-pills {
  display: inline-flex;
  background: var(--bg-card);
  border: 1px solid var(--border-card);
  border-radius: 8px;
  padding: 2px;
  gap: 2px;
  flex-shrink: 0;
}

.filter-pill {
  height: 25px;
  padding: 0 10px;
  border: none;
  border-radius: 6px;
  background: transparent;
  color: var(--text-muted);
  font-size: 11.5px;
  font-weight: 600;
  cursor: pointer;
  transition: background 0.13s ease, color 0.13s ease;
}

.filter-pill:hover:not(.active) {
  color: var(--text-primary);
}

.filter-pill.active {
  background: var(--bg-elevated);
  color: var(--text-primary);
  box-shadow: inset 0 0 0 1px var(--border-strong);
}

.filter-pill.active[data-filter="gainers"] {
  color: #4ade80;
  box-shadow: inset 0 0 0 1px rgba(34, 197, 94, 0.35);
}

.filter-pill.active[data-filter="losers"] {
  color: #f87171;
  box-shadow: inset 0 0 0 1px rgba(239, 68, 68, 0.35);
}

.sort-control {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  font-size: 12px;
  color: var(--text-muted);
  font-weight: 600;
  flex-shrink: 0;
}

.sort-control select {
  height: 31px;
  border: 1px solid var(--border-card);
  background-color: var(--bg-card);
  color: var(--text-primary);
  border-radius: 8px;
  padding: 0 10px;
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
  outline: none;
  transition: border-color 0.14s ease, background-color 0.14s ease;
}

.sort-control select:hover,
.sort-control select:focus {
  border-color: var(--border-strong);
  background-color: var(--bg-elevated);
}

.sort-control select option {
  background: #181b22;
  color: var(--text-primary);
}

/* UNIFIED DARK WATCHLIST CARD */
.table-card {
  flex: 1;
  min-height: 0;
  background: var(--bg-card);
  border: 1px solid var(--border-card);
  border-radius: 12px;
  display: flex;
  flex-direction: column;
  overflow: hidden;
  box-shadow: 0 8px 24px rgba(0, 0, 0, 0.32);
}

.table-header-row {
  display: grid;
  grid-template-columns: 100px 1fr 122px 112px 128px;
  align-items: center;
  padding: 11px 22px;
  background: var(--bg-elevated);
  border-bottom: 1px solid #262a34;
  font-size: 11px;
  font-weight: 600;
  letter-spacing: 0.75px;
  color: #7d8596;
  text-transform: uppercase;
  flex-shrink: 0;
}

.table-header-row .right {
  text-align: right;
}

.watchlist-box {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
}

.watchlist-box::-webkit-scrollbar,
.history-table-wrap::-webkit-scrollbar,
.modal-results::-webkit-scrollbar {
  width: 6px;
}

.watchlist-box::-webkit-scrollbar-track,
.history-table-wrap::-webkit-scrollbar-track,
.modal-results::-webkit-scrollbar-track {
  background: transparent;
}

.watchlist-box::-webkit-scrollbar-thumb,
.history-table-wrap::-webkit-scrollbar-thumb,
.modal-results::-webkit-scrollbar-thumb {
  background: #2b303c;
  border-radius: 999px;
}

.watchlist-box::-webkit-scrollbar-thumb:hover,
.history-table-wrap::-webkit-scrollbar-thumb:hover,
.modal-results::-webkit-scrollbar-thumb:hover {
  background: #3d4454;
}

.stock-row {
  display: grid;
  grid-template-columns: 100px 1fr 122px 112px 128px;
  align-items: center;
  padding: 12.5px 22px;
  border-bottom: 1px solid var(--border-subtle);
  cursor: pointer;
  transition: background 0.13s ease;
}

.stock-row:last-child {
  border-bottom: none;
}

.stock-row:hover {
  background: var(--bg-hover);
}

.symbol-cell {
  font-size: 14px;
  font-weight: 700;
  color: var(--text-primary);
  letter-spacing: 0.3px;
}

.name-cell {
  font-size: 13.5px;
  font-weight: 400;
  color: var(--text-secondary);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  padding-right: 12px;
}

.price-cell {
  text-align: right;
  font-size: 14px;
  font-weight: 500;
  color: var(--text-primary);
  font-variant-numeric: tabular-nums;
}

.change-cell {
  text-align: right;
  font-size: 14px;
  font-weight: 600;
  font-variant-numeric: tabular-nums;
}

.change-cell.up { color: var(--gain); }
.change-cell.down { color: var(--loss); }
.change-cell.flat { color: var(--flat); }

.actions-cell {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: 6px;
}

.action-btn {
  width: 29px;
  height: 29px;
  border-radius: 7px;
  border: 1px solid transparent;
  background: transparent;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
  transition: background 0.14s ease, color 0.14s ease, border-color 0.14s ease, opacity 0.14s ease, transform 0.12s ease;
}

.action-btn.chart-btn {
  color: var(--accent);
  background: rgba(59, 130, 246, 0.08);
  border-color: rgba(59, 130, 246, 0.16);
}

.stock-row:hover .action-btn.chart-btn {
  background: rgba(59, 130, 246, 0.16);
  border-color: rgba(59, 130, 246, 0.35);
  color: var(--accent-bright);
}

.action-btn.chart-btn:hover {
  background: rgba(59, 130, 246, 0.28) !important;
  border-color: rgba(96, 165, 250, 0.65) !important;
  color: #93c5fd !important;
  transform: translateY(-1px);
}

.action-btn.info-btn {
  color: #747d8f;
}

.action-btn.info-btn:hover {
  background: rgba(255, 255, 255, 0.08);
  border-color: var(--border-strong);
  color: #e5e7eb;
  transform: translateY(-1px);
}

.action-btn.remove-btn {
  color: #5b6374;
  opacity: 0.45;
}

.stock-row:hover .action-btn.remove-btn {
  opacity: 1;
}

.action-btn.remove-btn:hover {
  background: rgba(239, 68, 68, 0.16);
  border-color: rgba(239, 68, 68, 0.4);
  color: #f87171;
  transform: translateY(-1px);
}

.empty-watchlist-msg {
  padding: 46px 20px;
  text-align: center;
  color: var(--text-muted);
  font-size: 13px;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 10px;
}

.clear-filters-btn {
  border: 1px solid var(--border-strong);
  background: var(--bg-elevated);
  color: var(--accent-bright);
  border-radius: 7px;
  padding: 5px 12px;
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
}

.clear-filters-btn:hover {
  background: #252a36;
}

/* FOOTER BAR */
.bottom-bar {
  margin-top: 11px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-shrink: 0;
}

.footer-hint {
  font-size: 12px;
  color: var(--text-muted);
  font-variant-numeric: tabular-nums;
}

.footer-hint strong {
  color: var(--text-secondary);
  font-weight: 600;
}

.primary-btn {
  background: var(--bg-elevated);
  color: var(--text-primary);
  border: 1px solid var(--border-strong);
  border-radius: 8px;
  padding: 7px 18px;
  font-size: 12.5px;
  font-weight: 600;
  cursor: pointer;
  transition: background 0.14s ease, border-color 0.14s ease;
}

.primary-btn:hover {
  background: #262b36;
  border-color: #3f4758;
}

/* =================================================== */
/* VIEW 2: UPGRADED DARK ANALYTICS & GRAPH VIEW        */
/* =================================================== */
.detail-top-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 14px;
  margin-bottom: 10px;
}

.detail-left {
  display: flex;
  align-items: center;
  gap: 12px;
  min-width: 0;
}

.back-btn {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  background: var(--bg-card);
  border: 1px solid var(--border-card);
  color: var(--text-secondary);
  border-radius: 8px;
  padding: 6px 11px;
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
  flex-shrink: 0;
  transition: background 0.14s ease, color 0.14s ease, border-color 0.14s ease;
}

.back-btn:hover {
  background: var(--bg-elevated);
  color: var(--text-primary);
  border-color: var(--border-strong);
}

.detail-identity {
  display: flex;
  align-items: baseline;
  gap: 9px;
  min-width: 0;
}

.detail-symbol {
  font-size: 18px;
  font-weight: 800;
  color: var(--text-primary);
  letter-spacing: 0.2px;
  flex-shrink: 0;
}

.detail-name {
  font-size: 13.5px;
  font-weight: 500;
  color: var(--text-secondary);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.detail-right {
  display: flex;
  align-items: center;
  gap: 14px;
  flex-shrink: 0;
}

.detail-quote-inline {
  display: flex;
  align-items: center;
  gap: 8px;
}

.detail-price {
  font-size: 19px;
  font-weight: 700;
  color: var(--text-primary);
  font-variant-numeric: tabular-nums;
  letter-spacing: -0.2px;
}

.detail-change {
  font-size: 12px;
  font-weight: 700;
  padding: 3px 9px;
  border-radius: 6px;
  font-variant-numeric: tabular-nums;
}

.detail-change.up {
  background: var(--gain-bg);
  color: #4ade80;
  border: 1px solid rgba(34, 197, 94, 0.25);
}

.detail-change.down {
  background: var(--loss-bg);
  color: #f87171;
  border: 1px solid rgba(239, 68, 68, 0.25);
}

.detail-change.flat {
  background: var(--flat-bg);
  color: var(--flat);
  border: 1px solid rgba(148, 163, 184, 0.22);
}

.view-tabs {
  display: inline-flex;
  background: var(--bg-card);
  border: 1px solid var(--border-card);
  padding: 3px;
  border-radius: 8px;
  gap: 2px;
}

.tab-btn {
  border: none;
  background: transparent;
  color: var(--text-secondary);
  font-size: 12px;
  font-weight: 600;
  padding: 5px 13px;
  border-radius: 6px;
  cursor: pointer;
  transition: background 0.14s ease, color 0.14s ease;
}

.tab-btn:hover:not(.active) {
  color: var(--text-primary);
}

.tab-btn.active {
  background: var(--accent);
  color: #ffffff;
}

/* 4-CARD COMPACT KPI STRIP */
.kpi-grid {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 10px;
  margin-bottom: 10px;
  flex-shrink: 0;
}

.kpi-card {
  background: var(--bg-card);
  border: 1px solid var(--border-card);
  border-radius: 10px;
  padding: 9px 14px;
  display: flex;
  flex-direction: column;
  gap: 3px;
}

.kpi-label {
  font-size: 10px;
  font-weight: 700;
  letter-spacing: 0.65px;
  color: var(--text-muted);
}

.kpi-val {
  font-size: 15px;
  font-weight: 700;
  color: var(--text-primary);
  font-variant-numeric: tabular-nums;
}

/* DETAIL PANELS */
.detail-panel {
  display: none;
  flex-direction: column;
  background: var(--bg-card);
  border: 1px solid var(--border-card);
  border-radius: 12px;
  flex: 1;
  min-height: 0;
  overflow: hidden;
  box-shadow: 0 8px 24px rgba(0, 0, 0, 0.28);
}

.detail-panel.active {
  display: flex;
}

.chart-toolbar,
.table-toolbar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 10px;
  padding: 9px 14px;
  border-bottom: 1px solid var(--border-subtle);
  background: #171a20;
  flex-shrink: 0;
}

.chart-toolbar-left {
  display: flex;
  align-items: center;
  gap: 12px;
  flex-wrap: wrap;
}

.timeframe-pills {
  display: inline-flex;
  background: var(--bg-backdrop);
  border: 1px solid var(--border-subtle);
  border-radius: 7px;
  padding: 2px;
  gap: 2px;
}

.tf-pill {
  border: none;
  background: transparent;
  color: var(--text-muted);
  font-size: 11px;
  font-weight: 700;
  padding: 4px 9px;
  border-radius: 5px;
  cursor: pointer;
  transition: background 0.13s ease, color 0.13s ease;
}

.tf-pill:hover:not(.active) {
  color: var(--text-primary);
}

.tf-pill.active {
  background: var(--bg-elevated);
  color: var(--accent-bright);
  box-shadow: inset 0 0 0 1px rgba(59, 130, 246, 0.35);
}

.chart-legend {
  display: flex;
  align-items: center;
  gap: 12px;
  font-size: 11.5px;
  color: var(--text-secondary);
  font-weight: 500;
}

.legend-item {
  display: inline-flex;
  align-items: center;
  gap: 5px;
}

.legend-toggle {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  border: 1px solid var(--border-card);
  background: var(--bg-card);
  color: var(--text-secondary);
  border-radius: 6px;
  padding: 3px 8px;
  font-size: 11px;
  font-weight: 600;
  cursor: pointer;
  transition: border-color 0.14s ease, color 0.14s ease, opacity 0.14s ease;
}

.legend-toggle.active {
  border-color: rgba(245, 158, 11, 0.45);
  color: #fbbf24;
  background: rgba(245, 158, 11, 0.08);
}

.legend-toggle:not(.active) {
  opacity: 0.55;
}

.dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  display: inline-block;
}

.dot.price { background: var(--accent); box-shadow: 0 0 6px rgba(59, 130, 246, 0.7); }
.dot.ma { background: var(--amber); }
.dot.bar { background: var(--gain); border-radius: 2px; }

.zoom-controls {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}

.zoom-btn {
  height: 25px;
  min-width: 26px;
  padding: 0 7px;
  border: 1px solid var(--border-card);
  background: var(--bg-card);
  color: var(--text-secondary);
  border-radius: 6px;
  font-size: 11.5px;
  font-weight: 700;
  cursor: pointer;
  transition: background 0.13s ease, color 0.13s ease, border-color 0.13s ease;
}

.zoom-btn:hover {
  background: var(--bg-elevated);
  color: var(--text-primary);
  border-color: var(--border-strong);
}

.zoom-label {
  font-size: 11px;
  font-weight: 700;
  color: var(--text-secondary);
  min-width: 32px;
  text-align: center;
  font-variant-numeric: tabular-nums;
}

.export-csv-btn {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  height: 28px;
  padding: 0 11px;
  border-radius: 7px;
  border: 1px solid rgba(59, 130, 246, 0.4);
  background: rgba(59, 130, 246, 0.14);
  color: #93c5fd;
  font-size: 11.5px;
  font-weight: 600;
  cursor: pointer;
  transition: background 0.14s ease, color 0.14s ease, border-color 0.14s ease;
}

.export-csv-btn:hover:not(:disabled) {
  background: var(--accent);
  border-color: var(--accent-bright);
  color: #ffffff;
}

.export-csv-btn:disabled {
  opacity: 0.4;
  cursor: not-allowed;
}

.canvas-wrapper {
  position: relative;
  flex: 1;
  min-height: 0;
  cursor: crosshair;
  padding: 6px 8px 6px 6px;
}

.canvas-wrapper.dragging {
  cursor: grabbing;
}

#trend-canvas {
  display: block;
  width: 100%;
  height: 100%;
}

.empty-state {
  position: absolute;
  inset: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  color: var(--text-muted);
  font-size: 13px;
  font-weight: 600;
  background: var(--bg-card);
}

.empty-state.hidden {
  display: none;
}

.chart-tooltip {
  position: absolute;
  background: rgba(17, 20, 27, 0.94);
  border: 1px solid #303746;
  color: var(--text-primary);
  padding: 8px 11px;
  border-radius: 9px;
  font-size: 11.5px;
  pointer-events: none;
  box-shadow: 0 12px 28px rgba(0, 0, 0, 0.55);
  backdrop-filter: blur(8px);
  line-height: 1.5;
  z-index: 20;
  min-width: 142px;
  font-variant-numeric: tabular-nums;
}

.chart-tooltip.hidden {
  display: none;
}

.tt-date {
  font-size: 10.5px;
  font-weight: 700;
  color: var(--text-muted);
  letter-spacing: 0.3px;
  margin-bottom: 3px;
}

.tt-row {
  display: flex;
  justify-content: space-between;
  gap: 14px;
}

.tt-key {
  color: var(--text-secondary);
}

/* DARK HISTORICAL TABLE */
.history-table-wrap {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
}

.history-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 13px;
}

.history-table th {
  text-align: left;
  font-size: 10.5px;
  font-weight: 600;
  letter-spacing: 0.7px;
  color: #7d8596;
  padding: 11px 18px;
  border-bottom: 1px solid #262a34;
  position: sticky;
  top: 0;
  background: var(--bg-elevated);
  z-index: 2;
}

.history-table td {
  padding: 10px 18px;
  border-bottom: 1px solid var(--border-subtle);
  color: var(--text-primary);
  font-variant-numeric: tabular-nums;
}

.history-table tbody tr:hover {
  background: var(--bg-hover);
}

.history-table tbody tr:last-child td {
  border-bottom: none;
}

.history-table .right {
  text-align: right;
}

/* MODALS (ADD STOCK & REMOVE CONFIRM) */
.modal-backdrop {
  position: fixed;
  inset: 0;
  background: rgba(6, 8, 12, 0.72);
  backdrop-filter: blur(4px);
  display: flex;
  align-items: center;
  justify-content: center;
  z-index: 120;
  padding: 20px;
}

.modal-backdrop.hidden {
  display: none;
}

.modal-card {
  width: 480px;
  max-width: 100%;
  max-height: 82vh;
  background: #15181f;
  border: 1px solid var(--border-strong);
  border-radius: 14px;
  box-shadow: 0 24px 60px rgba(0, 0, 0, 0.72);
  display: flex;
  flex-direction: column;
  overflow: hidden;
}

.modal-card.compact {
  width: 390px;
}

.modal-header {
  padding: 14px 18px;
  border-bottom: 1px solid var(--border-subtle);
  display: flex;
  align-items: center;
  justify-content: space-between;
  background: #181c24;
}

.modal-title {
  font-size: 14.5px;
  font-weight: 700;
  color: var(--text-primary);
}

.modal-body {
  padding: 14px 18px;
  display: flex;
  flex-direction: column;
  gap: 10px;
  min-height: 0;
  flex: 1;
}

.modal-desc {
  font-size: 12.5px;
  color: var(--text-secondary);
  line-height: 1.5;
}

.modal-search-wrap {
  position: relative;
  display: flex;
  align-items: center;
}

.modal-search-wrap svg {
  position: absolute;
  left: 11px;
  color: var(--text-muted);
  pointer-events: none;
}

.modal-search-input {
  width: 100%;
  height: 36px;
  padding: 0 12px 0 34px;
  border-radius: 9px;
  border: 1px solid var(--border-strong);
  background: var(--bg-backdrop);
  color: var(--text-primary);
  font-size: 13px;
  outline: none;
  user-select: text;
}

.modal-search-input:focus {
  border-color: var(--accent);
}

.modal-status {
  font-size: 11.5px;
  color: var(--text-muted);
}

.modal-results {
  flex: 1;
  min-height: 180px;
  max-height: 320px;
  overflow-y: auto;
  border: 1px solid var(--border-subtle);
  border-radius: 10px;
  background: var(--bg-card);
}

.modal-stock-row {
  display: grid;
  grid-template-columns: 78px 1fr 84px 74px;
  align-items: center;
  gap: 8px;
  padding: 10px 14px;
  border-bottom: 1px solid var(--border-subtle);
}

.modal-stock-row:last-child {
  border-bottom: none;
}

.modal-stock-row:hover {
  background: var(--bg-hover);
}

.modal-sym {
  font-size: 13px;
  font-weight: 700;
  color: var(--text-primary);
}

.modal-name {
  font-size: 12px;
  color: var(--text-secondary);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.modal-price {
  text-align: right;
  font-size: 12.5px;
  font-weight: 600;
  color: var(--text-primary);
  font-variant-numeric: tabular-nums;
}

.modal-add-btn {
  height: 27px;
  border-radius: 7px;
  border: 1px solid rgba(59, 130, 246, 0.45);
  background: rgba(59, 130, 246, 0.16);
  color: #93c5fd;
  font-size: 11.5px;
  font-weight: 700;
  cursor: pointer;
  transition: background 0.13s ease, color 0.13s ease;
}

.modal-add-btn:hover:not(:disabled) {
  background: var(--accent);
  color: #ffffff;
}

.modal-add-btn.added {
  border-color: rgba(34, 197, 94, 0.35);
  background: rgba(34, 197, 94, 0.12);
  color: #4ade80;
  cursor: default;
}

.modal-add-btn:disabled:not(.added) {
  opacity: 0.6;
  cursor: wait;
}

.modal-footer {
  padding: 12px 18px;
  border-top: 1px solid var(--border-subtle);
  display: flex;
  justify-content: flex-end;
  gap: 8px;
  background: #181c24;
}

.btn-secondary {
  height: 32px;
  padding: 0 14px;
  border-radius: 8px;
  border: 1px solid var(--border-strong);
  background: var(--bg-card);
  color: var(--text-secondary);
  font-size: 12.5px;
  font-weight: 600;
  cursor: pointer;
}

.btn-secondary:hover {
  background: var(--bg-elevated);
  color: var(--text-primary);
}

.btn-danger {
  height: 32px;
  padding: 0 14px;
  border-radius: 8px;
  border: 1px solid rgba(239, 68, 68, 0.5);
  background: rgba(239, 68, 68, 0.18);
  color: #fca5a5;
  font-size: 12.5px;
  font-weight: 700;
  cursor: pointer;
}

.btn-danger:hover:not(:disabled) {
  background: #dc2626;
  color: #ffffff;
}

.btn-danger:disabled {
  opacity: 0.6;
  cursor: wait;
}

/* TOAST NOTIFICATION */
.toast {
  position: fixed;
  bottom: 16px;
  left: 50%;
  transform: translateX(-50%) translateY(0);
  background: #1a1f29;
  border: 1px solid var(--border-strong);
  color: var(--text-primary);
  padding: 8px 16px;
  border-radius: 9px;
  font-size: 12px;
  font-weight: 600;
  box-shadow: 0 12px 32px rgba(0, 0, 0, 0.65);
  z-index: 200;
  transition: opacity 0.18s ease, transform 0.18s ease;
  pointer-events: none;
  white-space: nowrap;
}

.toast.success {
  border-color: rgba(34, 197, 94, 0.45);
  color: #86efac;
}

.toast.error {
  border-color: rgba(239, 68, 68, 0.45);
  color: #fca5a5;
}

.toast.hidden {
  opacity: 0;
  transform: translateX(-50%) translateY(8px);
}
"""

JS_CODE = r"""
const watchlistEl = document.getElementById("watchlist");
const footerCountEl = document.getElementById("footer-count");
const sortSelect = document.getElementById("sort-select");
const errorBannerEl = document.getElementById("error-banner");
const badgeEl = document.getElementById("status-badge");
const syncMetaLabelEl = document.getElementById("sync-meta-label");
const refreshBtn = document.getElementById("refresh-btn");
const breadthUpEl = document.getElementById("breadth-up");
const breadthFlatEl = document.getElementById("breadth-flat");
const breadthDownEl = document.getElementById("breadth-down");

// Search & quick filter controls
const searchInput = document.getElementById("search-input");
const searchClearBtn = document.getElementById("search-clear-btn");
const filterPillsEl = document.getElementById("filter-pills");
const addStockBtn = document.getElementById("add-stock-btn");

// Custom dark date picker controls
const dateNavWrap = document.getElementById("date-nav-wrap");
const prevDateBtn = document.getElementById("prev-date-btn");
const nextDateBtn = document.getElementById("next-date-btn");
const datePickerBtn = document.getElementById("date-picker-btn");
const datePickerLabel = document.getElementById("date-picker-label");
const dateArchiveDot = document.getElementById("date-archive-tag");
const resetLatestBtn = document.getElementById("reset-latest-btn");
const datePopover = document.getElementById("date-popover");
const calPrevMonthBtn = document.getElementById("cal-prev-month");
const calNextMonthBtn = document.getElementById("cal-next-month");
const calMonthLabel = document.getElementById("cal-month-label");
const calGridEl = document.getElementById("cal-grid");
const calSessionCountEl = document.getElementById("cal-session-count");
const calLatestBtn = document.getElementById("cal-latest-btn");

// Modals & toast
const addModalEl = document.getElementById("add-modal");
const addModalCloseBtn = document.getElementById("add-modal-close");
const modalSearchInput = document.getElementById("modal-search-input");
const modalStatusEl = document.getElementById("modal-status");
const modalResultsEl = document.getElementById("modal-results");

const removeModalEl = document.getElementById("remove-modal");
const removeModalCloseBtn = document.getElementById("remove-modal-close");
const removeModalTitleEl = document.getElementById("remove-modal-title");
const removeModalDescEl = document.getElementById("remove-modal-desc");
const removeCancelBtn = document.getElementById("remove-cancel-btn");
const removeConfirmBtn = document.getElementById("remove-confirm-btn");
const toastEl = document.getElementById("toast");

const closeXBtn = document.getElementById("close-x");
const gotItBtn = document.getElementById("got-it-btn");
const detailCloseBtn = document.getElementById("detail-close-btn");

// Views & detail elements
const watchlistView = document.getElementById("watchlist-view");
const detailView = document.getElementById("detail-view");
const backToListBtn = document.getElementById("back-to-list-btn");
const detailSymbolEl = document.getElementById("detail-symbol");
const detailNameEl = document.getElementById("detail-name");
const detailPriceEl = document.getElementById("detail-price");
const detailChangeEl = document.getElementById("detail-change");

const kpiHighEl = document.getElementById("kpi-high");
const kpiLowEl = document.getElementById("kpi-low");
const kpiAvgEl = document.getElementById("kpi-avg");
const kpiReturnEl = document.getElementById("kpi-return");
const timeframePillsEl = document.getElementById("timeframe-pills");
const tableTimeframePillsEl = document.getElementById("table-timeframe-pills");
const toggleMaBtn = document.getElementById("toggle-ma-btn");
const exportCsvBtn = document.getElementById("export-csv-btn");

const tabChartBtn = document.getElementById("tab-chart");
const tabTableBtn = document.getElementById("tab-table");
const chartPanel = document.getElementById("chart-panel");
const tablePanel = document.getElementById("table-panel");
const historyTbodyEl = document.getElementById("history-tbody");
const detailFooterHintEl = document.getElementById("detail-footer-hint");

const canvasWrap = document.querySelector(".canvas-wrapper");
const canvas = document.getElementById("trend-canvas");
const ctx = canvas.getContext("2d");
const chartEmptyEl = document.getElementById("chart-empty-state");
const tooltipEl = document.getElementById("chart-tooltip");
const panLeftBtn = document.getElementById("pan-left-btn");
const panRightBtn = document.getElementById("pan-right-btn");
const zoomInBtn = document.getElementById("zoom-in-btn");
const zoomOutBtn = document.getElementById("zoom-out-btn");
const zoomResetBtn = document.getElementById("zoom-reset-btn");
const zoomLevelLabel = document.getElementById("zoom-level-label");

let allStocks = [];
let availableDates = [];
let availableDateSet = new Set();
let activeStock = null;
let selectedSessionDays = 30;
let showMA = true;
let viewStart = 0;
let viewEnd = null;
let chartMetrics = null;
let lastMouseX = null;
let isDragging = false;
let dragStartX = 0;
let hoveredIndex = -1;
let renderedPoints = [];
let selectedDateStr = null;
let latestLoggedDateStr = null;
let earliestLoggedDateStr = null;
let liveStatusText = "UPDATED";
let marketOpen = false;
let marketLabel = "PSE CLOSED";
let syncSourceText = "Workbook";
let lastSyncedAtText = null;
let searchQuery = "";
let quickFilterMode = "all";
let pseUniverse = [];
let pendingRemoveSymbol = null;
let isRefreshing = false;
let toastTimer = null;
let calendarViewYear = new Date().getFullYear();
let calendarViewMonth = new Date().getMonth();
let isPopoverOpen = false;

const CHART_ICON_SVG = `<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 3v18h18"/><path d="m7 14 4-4 3 3 6-6"/></svg>`;
const INFO_ICON_SVG = `<svg width="15" height="15" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><path d="M12 2a10 10 0 1 0 10 10A10.011 10.011 0 0 0 12 2Zm0 4.75a1.25 1.25 0 1 1-1.25 1.25A1.25 1.25 0 0 1 12 6.75Zm1.5 11.25h-3a.75.75 0 0 1 0-1.5h.75v-4.25h-.5a.75.75 0 0 1 0-1.5h1.25a.75.75 0 0 1 .75.75v5h.75a.75.75 0 0 1 0 1.5Z"/></svg>`;
const REMOVE_ICON_SVG = `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>`;

function showToast(message, type = "info") {
  if (!toastEl) return;
  toastEl.textContent = message;
  toastEl.className = `toast ${type}`;
  if (toastTimer) clearTimeout(toastTimer);
  toastTimer = setTimeout(() => {
    toastEl.classList.add("hidden");
  }, 3000);
}

function formatPeso(val) {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "\u2014";
  const num = Number(val);
  const digits = num < 5 ? 3 : 2;
  return num.toLocaleString("en-US", {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  });
}

function escapeHtml(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function formatShortDate(isoStr) {
  if (!isoStr) return "\u2014";
  const d = new Date(`${isoStr}T00:00:00`);
  if (Number.isNaN(d.getTime())) return isoStr;
  return d.toLocaleDateString("en-US", {
    month: "short",
    day: "numeric",
    year: "numeric",
  });
}

function toIsoDate(y, mZeroBased, d) {
  return `${y}-${String(mZeroBased + 1).padStart(2, "0")}-${String(d).padStart(2, "0")}`;
}

function getEffectiveDate() {
  return selectedDateStr || latestLoggedDateStr;
}

function syncCalendarMonthToDate(isoStr) {
  const ref = isoStr ? new Date(`${isoStr}T00:00:00`) : new Date();
  if (!Number.isNaN(ref.getTime())) {
    calendarViewYear = ref.getFullYear();
    calendarViewMonth = ref.getMonth();
  }
}

function updateDateControls() {
  const effectiveIso = getEffectiveDate();
  datePickerLabel.textContent = formatShortDate(effectiveIso);

  const isArchive = Boolean(selectedDateStr && latestLoggedDateStr && selectedDateStr !== latestLoggedDateStr);
  dateArchiveDot.classList.toggle("hidden", !isArchive);
  resetLatestBtn.classList.toggle("hidden", !isArchive);

  if (availableDates.length <= 1 || !effectiveIso) {
    prevDateBtn.disabled = true;
    nextDateBtn.disabled = true;
  } else {
    const idx = availableDates.indexOf(effectiveIso);
    if (idx === -1) {
      prevDateBtn.disabled = availableDates.every((d) => d >= effectiveIso);
      nextDateBtn.disabled = availableDates.every((d) => d <= effectiveIso);
    } else {
      prevDateBtn.disabled = idx <= 0;
      nextDateBtn.disabled = idx >= availableDates.length - 1;
    }
  }

  calSessionCountEl.textContent = `${availableDates.length} session${availableDates.length === 1 ? "" : "s"} logged`;
  if (isPopoverOpen) {
    renderCalendarGrid();
  }
}

function renderCalendarGrid() {
  const monthDate = new Date(calendarViewYear, calendarViewMonth, 1);
  calMonthLabel.textContent = monthDate.toLocaleDateString("en-US", {
    month: "long",
    year: "numeric",
  });

  const firstDayOfWeek = (monthDate.getDay() + 6) % 7;
  const daysInMonth = new Date(calendarViewYear, calendarViewMonth + 1, 0).getDate();
  const prevMonthDays = new Date(calendarViewYear, calendarViewMonth, 0).getDate();
  const activeIso = getEffectiveDate();

  const cells = [];
  for (let i = 0; i < 42; i++) {
    let cellYear = calendarViewYear;
    let cellMonth = calendarViewMonth;
    let dayNum;
    let isOutside = false;

    if (i < firstDayOfWeek) {
      dayNum = prevMonthDays - firstDayOfWeek + i + 1;
      cellMonth -= 1;
      if (cellMonth < 0) {
        cellMonth = 11;
        cellYear -= 1;
      }
      isOutside = true;
    } else if (i >= firstDayOfWeek + daysInMonth) {
      dayNum = i - (firstDayOfWeek + daysInMonth) + 1;
      cellMonth += 1;
      if (cellMonth > 11) {
        cellMonth = 0;
        cellYear += 1;
      }
      isOutside = true;
    } else {
      dayNum = i - firstDayOfWeek + 1;
    }

    const iso = toIsoDate(cellYear, cellMonth, dayNum);
    const isAvailable = availableDateSet.has(iso);
    const isSelected = iso === activeIso;
    const isLatest = iso === latestLoggedDateStr;

    const classes = ["cal-cell"];
    if (isOutside) classes.push("outside");
    classes.push(isAvailable ? "available" : "unavailable");
    if (isSelected) classes.push("selected");
    if (isLatest) classes.push("is-latest");

    const title = isAvailable
      ? `View logged session: ${formatShortDate(iso)}`
      : "No market session logged on this date";

    cells.push(
      `<button type="button" class="${classes.join(" ")}" data-iso="${iso}" ${isAvailable ? "" : "disabled"} title="${title}">${dayNum}</button>`
    );
  }

  calGridEl.innerHTML = cells.join("");
  calGridEl.querySelectorAll(".cal-cell.available").forEach((btn) => {
    btn.addEventListener("click", () => {
      const picked = btn.getAttribute("data-iso");
      selectSessionDate(picked);
      closeDatePopover();
    });
  });
}

function selectSessionDate(isoStr) {
  if (!isoStr || isoStr === latestLoggedDateStr) {
    selectedDateStr = null;
  } else {
    selectedDateStr = isoStr;
  }
  syncCalendarMonthToDate(getEffectiveDate());
  updateDateControls();
  renderWatchlist();
}

function stepSessionDate(delta) {
  if (!availableDates.length) return;
  const effectiveIso = getEffectiveDate() || availableDates[availableDates.length - 1];
  let idx = availableDates.indexOf(effectiveIso);
  if (idx === -1) {
    idx = availableDates.findIndex((d) => d > effectiveIso);
    if (idx === -1) idx = availableDates.length - 1;
  }
  const nextIdx = Math.max(0, Math.min(availableDates.length - 1, idx + delta));
  selectSessionDate(availableDates[nextIdx]);
}

function openDatePopover() {
  syncCalendarMonthToDate(getEffectiveDate());
  isPopoverOpen = true;
  datePopover.classList.remove("hidden");
  datePickerBtn.classList.add("open");
  datePickerBtn.setAttribute("aria-expanded", "true");
  renderCalendarGrid();
}

function closeDatePopover() {
  isPopoverOpen = false;
  datePopover.classList.add("hidden");
  datePickerBtn.classList.remove("open");
  datePickerBtn.setAttribute("aria-expanded", "false");
}

function getStocksForSelectedDate() {
  if (!selectedDateStr) return allStocks;

  return allStocks.map((stock) => {
    const history = stock.history || [];
    if (!history.length) return stock;

    let matched = history.find((h) => h.date === selectedDateStr);
    if (!matched) {
      const priorDays = history.filter((h) => h.date <= selectedDateStr);
      matched = priorDays.length ? priorDays[priorDays.length - 1] : history[0];
    }

    return {
      ...stock,
      price: matched.close,
      change: matched.change,
      matchedDate: matched.date,
    };
  });
}

function getFilteredAndSortedStocks(baseStocks) {
  let list = [...baseStocks];
  const q = searchQuery.trim().toLowerCase();
  if (q) {
    list = list.filter(
      (s) =>
        (s.symbol || "").toLowerCase().includes(q) ||
        (s.name || "").toLowerCase().includes(q)
    );
  }
  if (quickFilterMode === "gainers") {
    list = list.filter((s) => Number(s.change || 0) > 0);
  } else if (quickFilterMode === "losers") {
    list = list.filter((s) => Number(s.change || 0) < 0);
  }

  const mode = sortSelect.value;
  if (mode === "gain") return list.sort((a, b) => (b.change ?? -Infinity) - (a.change ?? -Infinity));
  if (mode === "loss") return list.sort((a, b) => (a.change ?? Infinity) - (b.change ?? Infinity));
  if (mode === "price-desc") return list.sort((a, b) => (b.price ?? -Infinity) - (a.price ?? -Infinity));
  if (mode === "alpha") return list.sort((a, b) => a.name.localeCompare(b.name));
  return list;
}

function updateStatusBadge(hasError) {
  if (!badgeEl) return;
  badgeEl.classList.remove("archive", "error", "closed");
  if (hasError) {
    badgeEl.classList.add("error");
    badgeEl.textContent = liveStatusText || "ERROR";
  } else if (selectedDateStr && selectedDateStr !== latestLoggedDateStr) {
    badgeEl.classList.add("archive");
    badgeEl.textContent = `ARCHIVE \u00B7 ${selectedDateStr}`;
  } else {
    if (!marketOpen) badgeEl.classList.add("closed");
    badgeEl.textContent = marketLabel;
  }

  if (syncMetaLabelEl) {
    if (syncSourceText && lastSyncedAtText) {
      syncMetaLabelEl.textContent = `${syncSourceText} \u00B7 ${lastSyncedAtText}`;
    } else if (syncSourceText) {
      syncMetaLabelEl.textContent = syncSourceText;
    } else {
      syncMetaLabelEl.textContent = "";
    }
  }
}

function clearSearchAndFilters() {
  searchQuery = "";
  quickFilterMode = "all";
  searchInput.value = "";
  searchClearBtn.classList.add("hidden");
  filterPillsEl.querySelectorAll(".filter-pill").forEach((p) => {
    p.classList.toggle("active", p.getAttribute("data-filter") === "all");
  });
  renderWatchlist();
}

function renderWatchlist() {
  const sessionStocks = getStocksForSelectedDate();
  const filteredStocks = getFilteredAndSortedStocks(sessionStocks);
  const hasError = !errorBannerEl.classList.contains("hidden");
  updateStatusBadge(hasError);

  let upCount = 0;
  let flatCount = 0;
  let downCount = 0;
  sessionStocks.forEach((s) => {
    const c = Number(s.change || 0);
    if (c > 0) upCount++;
    else if (c < 0) downCount++;
    else flatCount++;
  });
  breadthUpEl.textContent = `\u25B2 ${upCount} Up`;
  breadthFlatEl.textContent = `\u2022 ${flatCount} Flat`;
  breadthDownEl.textContent = `\u25BC ${downCount} Down`;

  const syncPart =
    syncSourceText && lastSyncedAtText
      ? ` &bull; Synced <strong>${escapeHtml(lastSyncedAtText)}</strong> via <strong>${escapeHtml(syncSourceText)}</strong>`
      : "";
  footerCountEl.innerHTML = `Showing <strong>${filteredStocks.length}</strong> of ${sessionStocks.length} stocks${syncPart}`;

  if (!sessionStocks.length) {
    watchlistEl.innerHTML =
      '<div class="empty-watchlist-msg"><span>No watchlist entries found in test_data.xlsx. Click <strong>+ Add Stock</strong> to add PSE tickers.</span></div>';
    return;
  }

  if (!filteredStocks.length) {
    watchlistEl.innerHTML =
      '<div class="empty-watchlist-msg"><span>No stocks match your current search or filter.</span><button type="button" id="inline-clear-filters" class="clear-filters-btn">Clear filters</button></div>';
    const clearBtn = document.getElementById("inline-clear-filters");
    if (clearBtn) clearBtn.addEventListener("click", clearSearchAndFilters);
    return;
  }

  watchlistEl.innerHTML = filteredStocks
    .map((stock) => {
      const change = Number(stock.change || 0);
      const priceText = stock.price !== null && stock.price !== undefined ? `\u20B1${formatPeso(stock.price)}` : "\u2014";
      const chgClass = change > 0 ? "up" : change < 0 ? "down" : "flat";
      const sign = change > 0 ? "+" : "";
      const symEsc = escapeHtml(stock.symbol);
      const nameEsc = escapeHtml(stock.name);

      return `
        <div class="stock-row" data-symbol="${symEsc}" role="button" tabindex="0" title="View ${symEsc} price trend &amp; analytics">
          <div class="symbol-cell">${symEsc}</div>
          <div class="name-cell" title="${nameEsc}">${nameEsc}</div>
          <div class="price-cell">${priceText}</div>
          <div class="change-cell ${chgClass}">${sign}${change.toFixed(2)}%</div>
          <div class="actions-cell">
            <button type="button" class="action-btn chart-btn" data-symbol="${symEsc}" title="Open ${symEsc} interactive chart" aria-label="View ${symEsc} chart">
              ${CHART_ICON_SVG}
            </button>
            <button type="button" class="action-btn info-btn" data-symbol="${symEsc}" title="Open ${symEsc} historical data table" aria-label="View ${symEsc} history table">
              ${INFO_ICON_SVG}
            </button>
            <button type="button" class="action-btn remove-btn" data-symbol="${symEsc}" title="Remove ${symEsc} from watchlist" aria-label="Remove ${symEsc}">
              ${REMOVE_ICON_SVG}
            </button>
          </div>
        </div>
      `;
    })
    .join("");

  watchlistEl.querySelectorAll(".stock-row").forEach((row) => {
    const sym = row.getAttribute("data-symbol");
    row.addEventListener("click", () => openCompanyStats(sym, "chart"));
    row.addEventListener("keydown", (e) => {
      if (e.key === "Enter" || e.key === " ") {
        e.preventDefault();
        openCompanyStats(sym, "chart");
      }
    });
  });

  watchlistEl.querySelectorAll(".action-btn.chart-btn").forEach((btn) => {
    btn.addEventListener("click", (e) => {
      e.stopPropagation();
      openCompanyStats(btn.getAttribute("data-symbol"), "chart");
    });
  });

  watchlistEl.querySelectorAll(".action-btn.info-btn").forEach((btn) => {
    btn.addEventListener("click", (e) => {
      e.stopPropagation();
      openCompanyStats(btn.getAttribute("data-symbol"), "table");
    });
  });

  watchlistEl.querySelectorAll(".action-btn.remove-btn").forEach((btn) => {
    btn.addEventListener("click", (e) => {
      e.stopPropagation();
      openRemoveModal(btn.getAttribute("data-symbol"));
    });
  });
}

// --- REFRESH NOW ---
async function triggerManualRefresh() {
  if (isRefreshing) return;
  isRefreshing = true;
  refreshBtn.disabled = true;
  refreshBtn.classList.add("spinning");
  try {
    const resp = await fetch("/api/refresh", { method: "POST" });
    const result = await resp.json();
    if (result.payload) applyPayload(result.payload);
    if (result.ok) {
      showToast(result.message || "Market data refreshed", "success");
    } else {
      showToast(result.message || "Could not refresh market data", "error");
    }
  } catch (_) {
    showToast("Failed to reach local server for refresh", "error");
  } finally {
    isRefreshing = false;
    refreshBtn.disabled = false;
    refreshBtn.classList.remove("spinning");
  }
}

// --- ADD / REMOVE PSE STOCKS ---
function getWatchlistSymbolSet() {
  return new Set(allStocks.map((s) => String(s.symbol || "").toUpperCase()));
}

function renderModalResults() {
  const q = (modalSearchInput.value || "").trim().toLowerCase();
  const existingSet = getWatchlistSymbolSet();

  const matches = pseUniverse.filter(
    (item) =>
      !q ||
      item.symbol.toLowerCase().includes(q) ||
      (item.name || "").toLowerCase().includes(q)
  );

  const visible = matches.slice(0, 60);
  modalStatusEl.textContent = q
    ? `Showing ${visible.length} of ${matches.length} matching PSE symbols`
    : `${pseUniverse.length} PSE stocks available \u2022 Type a symbol or company name to search`;

  if (!visible.length) {
    modalResultsEl.innerHTML =
      '<div style="padding:36px 16px;text-align:center;color:#6e7687;font-size:12.5px;">No matching PSE tickers found.</div>';
    return;
  }

  modalResultsEl.innerHTML = visible
    .map((item) => {
      const symEsc = escapeHtml(item.symbol);
      const nameEsc = escapeHtml(item.name);
      const already = existingSet.has(item.symbol.toUpperCase());
      return `
        <div class="modal-stock-row">
          <div class="modal-sym">${symEsc}</div>
          <div class="modal-name" title="${nameEsc}">${nameEsc}</div>
          <div class="modal-price">\u20B1${formatPeso(item.price)}</div>
          <button type="button" class="modal-add-btn ${already ? "added" : ""}" data-symbol="${symEsc}" data-name="${nameEsc}" ${already ? "disabled" : ""}>
            ${already ? "Added \u2713" : "+ Add"}
          </button>
        </div>
      `;
    })
    .join("");

  modalResultsEl.querySelectorAll(".modal-add-btn:not(.added)").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const sym = btn.getAttribute("data-symbol");
      const name = btn.getAttribute("data-name");
      btn.disabled = true;
      btn.textContent = "...";
      try {
        const resp = await fetch("/api/watchlist/add", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ symbol: sym, name }),
        });
        const result = await resp.json();
        if (result.payload) applyPayload(result.payload);
        if (result.ok) {
          showToast(result.message || `Added ${sym}`, "success");
          renderModalResults();
        } else {
          showToast(result.message || `Could not add ${sym}`, "error");
          btn.disabled = false;
          btn.textContent = "+ Add";
        }
      } catch (_) {
        showToast(`Failed to add ${sym}`, "error");
        btn.disabled = false;
        btn.textContent = "+ Add";
      }
    });
  });
}

async function openAddModal() {
  closeDatePopover();
  addModalEl.classList.remove("hidden");
  modalSearchInput.value = "";
  modalSearchInput.focus();

  if (pseUniverse.length) {
    renderModalResults();
    return;
  }

  modalStatusEl.textContent = "Loading live PSE stock directory...";
  modalResultsEl.innerHTML =
    '<div style="padding:36px 16px;text-align:center;color:#6e7687;font-size:12.5px;">Fetching PSE symbols...</div>';

  try {
    const resp = await fetch("/api/pse-symbols", { cache: "no-store" });
    const data = await resp.json();
    if (data.ok && Array.isArray(data.symbols)) {
      pseUniverse = data.symbols;
      renderModalResults();
    } else {
      modalStatusEl.textContent = data.error || "Unable to load PSE symbols.";
      modalResultsEl.innerHTML =
        '<div style="padding:36px 16px;text-align:center;color:#fca5a5;font-size:12.5px;">Could not reach PSE feed. Check your connection and try again.</div>';
    }
  } catch (_) {
    modalStatusEl.textContent = "Failed to load PSE stock directory.";
    modalResultsEl.innerHTML =
      '<div style="padding:36px 16px;text-align:center;color:#fca5a5;font-size:12.5px;">Network error fetching PSE symbols.</div>';
  }
}

function closeAddModal() {
  addModalEl.classList.add("hidden");
}

function openRemoveModal(symbol) {
  const stock = allStocks.find((s) => s.symbol === symbol);
  pendingRemoveSymbol = symbol;
  removeModalTitleEl.textContent = `Remove ${symbol}?`;
  const companyName = stock ? stock.name : symbol;
  removeModalDescEl.textContent = `Remove ${symbol} (${companyName}) from your active watchlist? Its past rows in the Excel History tab will be kept intact.`;
  removeConfirmBtn.disabled = false;
  removeConfirmBtn.textContent = "Remove";
  removeModalEl.classList.remove("hidden");
}

function closeRemoveModal() {
  pendingRemoveSymbol = null;
  removeModalEl.classList.add("hidden");
}

async function confirmRemoveStock() {
  if (!pendingRemoveSymbol) return;
  const sym = pendingRemoveSymbol;
  removeConfirmBtn.disabled = true;
  removeConfirmBtn.textContent = "Removing...";
  try {
    const resp = await fetch("/api/watchlist/remove", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ symbol: sym }),
    });
    const result = await resp.json();
    if (result.payload) applyPayload(result.payload);
    if (result.ok) {
      closeRemoveModal();
      showToast(result.message || `Removed ${sym}`, "success");
    } else {
      showToast(result.message || `Could not remove ${sym}`, "error");
      removeConfirmBtn.disabled = false;
      removeConfirmBtn.textContent = "Remove";
    }
  } catch (_) {
    showToast(`Failed to remove ${sym}`, "error");
    removeConfirmBtn.disabled = false;
    removeConfirmBtn.textContent = "Remove";
  }
}

// --- DETAIL VIEW, TIMEFRAMES & CSV EXPORT ---
function getScopedHistory(stock) {
  const full = stock?.history || [];
  if (!full.length) return [];
  if (selectedSessionDays >= 9999) return full;
  return full.slice(-selectedSessionDays);
}

function syncTimeframeButtons() {
  [timeframePillsEl, tableTimeframePillsEl].forEach((container) => {
    if (!container) return;
    container.querySelectorAll(".tf-pill").forEach((pill) => {
      pill.classList.toggle("active", Number(pill.getAttribute("data-days")) === selectedSessionDays);
    });
  });
}

function resetChartView() {
  viewStart = 0;
  viewEnd = null;
  hoveredIndex = -1;
  tooltipEl.classList.add("hidden");
  zoomLevelLabel.textContent = "1.0\u00D7";
}

function setTimeframeDays(days) {
  selectedSessionDays = days || 30;
  syncTimeframeButtons();
  resetChartView();
  refreshDetailMetrics();
  if (chartPanel.classList.contains("active")) {
    drawChart();
  }
}

function csvEscape(val) {
  const s = String(val ?? "");
  if (/[",\r\n]/.test(s)) {
    return `"${s.replace(/"/g, '""')}"`;
  }
  return s;
}

function exportActiveStockCsv() {
  if (!activeStock) return;
  const history = getScopedHistory(activeStock);
  if (!history.length) {
    showToast(`No historical sessions available to export for ${activeStock.symbol}`, "error");
    return;
  }

  const closes = history.map((h) => Number(h.close));
  const avg = closes.reduce((acc, v) => acc + v, 0) / closes.length;
  const header = [
    "Date",
    "Symbol",
    "Company",
    "Closing Price (PHP)",
    "Daily Change (%)",
    "Vs Period Avg (%)",
  ];
  const lines = [header.map(csvEscape).join(",")];

  [...history].reverse().forEach((row) => {
    const diffAvg = avg ? ((row.close - avg) / avg) * 100 : 0;
    const decimals = Number(row.close) < 5 ? 3 : 2;
    lines.push(
      [
        row.date,
        activeStock.symbol,
        activeStock.name,
        Number(row.close).toFixed(decimals),
        Number(row.change || 0).toFixed(2),
        diffAvg.toFixed(2),
      ]
        .map(csvEscape)
        .join(",")
    );
  });

  const tfTag = selectedSessionDays >= 9999 ? "ALL" : `${selectedSessionDays}D`;
  const filename = `${activeStock.symbol}_history_${tfTag}.csv`;
  const blob = new Blob([lines.join("\r\n") + "\r\n"], { type: "text/csv;charset=utf-8;" });
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  document.body.removeChild(link);
  setTimeout(() => URL.revokeObjectURL(url), 1000);
  showToast(`Exported ${filename}`, "success");
}

function refreshDetailMetrics() {
  if (!activeStock) return;

  const history = getScopedHistory(activeStock);
  const closes = history.map((h) => Number(h.close));
  const hasHist = closes.length > 0;

  detailSymbolEl.textContent = activeStock.symbol;
  detailNameEl.textContent = activeStock.name;
  detailPriceEl.textContent =
    activeStock.price !== null && activeStock.price !== undefined
      ? `\u20B1${formatPeso(activeStock.price)}`
      : "\u2014";

  const chg = Number(activeStock.change || 0);
  detailChangeEl.textContent = `${chg > 0 ? "+" : ""}${chg.toFixed(2)}%`;
  detailChangeEl.className = `detail-change ${chg > 0 ? "up" : chg < 0 ? "down" : "flat"}`;

  if (exportCsvBtn) {
    exportCsvBtn.disabled = !hasHist;
  }

  if (hasHist) {
    const high = Math.max(...closes);
    const low = Math.min(...closes);
    const avg = closes.reduce((acc, v) => acc + v, 0) / closes.length;
    const firstClose = closes[0];
    const lastClose = closes[closes.length - 1];
    const periodReturn = firstClose ? ((lastClose - firstClose) / firstClose) * 100 : 0;

    kpiHighEl.textContent = `\u20B1${formatPeso(high)}`;
    kpiLowEl.textContent = `\u20B1${formatPeso(low)}`;
    kpiAvgEl.textContent = `\u20B1${formatPeso(avg)}`;
    kpiReturnEl.textContent = `${periodReturn >= 0 ? "+" : ""}${periodReturn.toFixed(2)}%`;
    kpiReturnEl.style.color = periodReturn > 0 ? "#4ade80" : periodReturn < 0 ? "#f87171" : "#94a3b8";

    historyTbodyEl.innerHTML = [...history]
      .reverse()
      .map((row) => {
        const diffAvg = avg ? ((row.close - avg) / avg) * 100 : 0;
        const chgColor = row.change > 0 ? "#4ade80" : row.change < 0 ? "#f87171" : "#94a3b8";
        const avgColor = diffAvg > 0 ? "#4ade80" : diffAvg < 0 ? "#f87171" : "#94a3b8";
        return `
          <tr>
            <td><strong>${escapeHtml(row.date)}</strong></td>
            <td class="right">\u20B1${formatPeso(row.close)}</td>
            <td class="right" style="color:${chgColor}; font-weight:600;">${row.change > 0 ? "+" : ""}${Number(row.change).toFixed(2)}%</td>
            <td class="right" style="color:${avgColor};">${diffAvg >= 0 ? "+" : ""}${diffAvg.toFixed(2)}%</td>
          </tr>
        `;
      })
      .join("");
  } else {
    kpiHighEl.textContent = "\u2014";
    kpiLowEl.textContent = "\u2014";
    kpiAvgEl.textContent = "\u2014";
    kpiReturnEl.textContent = "\u2014";
    kpiReturnEl.style.color = "#f3f4f6";
    historyTbodyEl.innerHTML = `<tr><td colspan="4" style="text-align:center;padding:34px;color:#6e7687;font-weight:600;">No historical entries logged for ${escapeHtml(activeStock.symbol)} yet.</td></tr>`;
  }

  if (tablePanel.classList.contains("active") && detailFooterHintEl) {
    detailFooterHintEl.textContent = `Showing ${history.length} logged session${history.length === 1 ? "" : "s"} for ${activeStock.symbol}`;
  }
}

function openCompanyStats(symbol, initialTab = "chart") {
  const stock = allStocks.find((s) => s.symbol === symbol);
  if (!stock) return;

  closeDatePopover();
  activeStock = stock;
  lastMouseX = null;
  resetChartView();
  syncTimeframeButtons();

  refreshDetailMetrics();
  document.body.classList.add("in-detail");
  watchlistView.classList.remove("active");
  detailView.classList.add("active");
  switchDetailTab(initialTab);
}

function switchDetailTab(tabName) {
  hoveredIndex = -1;
  tooltipEl.classList.add("hidden");
  if (tabName === "chart") {
    tabChartBtn.classList.add("active");
    tabChartBtn.setAttribute("aria-selected", "true");
    tabTableBtn.classList.remove("active");
    tabTableBtn.setAttribute("aria-selected", "false");
    chartPanel.classList.add("active");
    tablePanel.classList.remove("active");
    if (detailFooterHintEl) {
      detailFooterHintEl.textContent = "Scroll wheel to zoom \u2022 Drag horizontally to pan when zoomed";
    }
    requestAnimationFrame(drawChart);
  } else {
    tabTableBtn.classList.add("active");
    tabTableBtn.setAttribute("aria-selected", "true");
    tabChartBtn.classList.remove("active");
    tabChartBtn.setAttribute("aria-selected", "false");
    tablePanel.classList.add("active");
    chartPanel.classList.remove("active");
    if (detailFooterHintEl && activeStock) {
      const count = getScopedHistory(activeStock).length;
      detailFooterHintEl.textContent = `Showing ${count} logged session${count === 1 ? "" : "s"} for ${activeStock.symbol}`;
    }
  }
}

function drawRoundedRect(c, x, y, w, h, r) {
  const radius = Math.min(r, w / 2, h / 2);
  c.beginPath();
  c.moveTo(x + radius, y);
  c.lineTo(x + w - radius, y);
  c.quadraticCurveTo(x + w, y, x + w, y + radius);
  c.lineTo(x + w, y + h - radius);
  c.quadraticCurveTo(x + w, y + h, x + w - radius, y + h);
  c.lineTo(x + radius, y + h);
  c.quadraticCurveTo(x, y + h, x, y + h - radius);
  c.lineTo(x, y + radius);
  c.quadraticCurveTo(x, y, x + radius, y);
  c.closePath();
}

function formatAxisDate(isoStr, detailed) {
  if (!detailed) return isoStr.slice(5);
  const d = new Date(`${isoStr}T00:00:00`);
  if (Number.isNaN(d.getTime())) return isoStr.slice(5);
  return d.toLocaleDateString("en-US", { month: "short", day: "numeric" });
}

function getClampedWindow(fullLen) {
  const maxIdx = Math.max(0, fullLen - 1);
  if (maxIdx === 0) {
    viewStart = 0;
    viewEnd = 0;
    zoomLevelLabel.textContent = "1.0\u00D7";
    return { start: 0, end: 0, span: 1, maxIdx: 0, zoom: 1.0 };
  }

  if (viewEnd === null || viewEnd > maxIdx) {
    if (viewEnd === null) {
      viewStart = 0;
      viewEnd = maxIdx;
    } else {
      const prevSpan = Math.min(maxIdx, Math.max(1, viewEnd - viewStart));
      viewEnd = maxIdx;
      viewStart = Math.max(0, maxIdx - prevSpan);
    }
  }

  const minSpan = Math.min(maxIdx, 1.8);
  const span = Math.max(minSpan, Math.min(maxIdx, viewEnd - viewStart));
  const start = Math.max(0, Math.min(maxIdx - span, viewStart));
  const end = start + span;

  viewStart = start;
  viewEnd = end;

  const zoom = maxIdx / span;
  zoomLevelLabel.textContent = `${zoom.toFixed(1)}\u00D7`;
  return { start, end, span, maxIdx, zoom };
}

function drawChart() {
  if (!activeStock) return;
  const fullData = getScopedHistory(activeStock);

  const dpr = window.devicePixelRatio || 1;
  const rect = canvasWrap.getBoundingClientRect();
  const width = Math.max(320, rect.width || 840);
  const height = Math.max(220, rect.height || 340);

  if (canvas.width !== Math.round(width * dpr) || canvas.height !== Math.round(height * dpr)) {
    canvas.width = Math.round(width * dpr);
    canvas.height = Math.round(height * dpr);
  }

  ctx.save();
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, width, height);

  if (!fullData.length) {
    renderedPoints = [];
    chartMetrics = null;
    chartEmptyEl.textContent = `No historical entries logged for ${activeStock.symbol} in History yet.`;
    chartEmptyEl.classList.remove("hidden");
    ctx.restore();
    return;
  }

  chartEmptyEl.classList.add("hidden");

  const win = getClampedWindow(fullData.length);
  const firstVisIdx = Math.max(0, Math.floor(win.start));
  const lastVisIdx = Math.min(win.maxIdx, Math.ceil(win.end));

  // Precompute 5-day moving average across fullData
  const allMa = fullData.map((_, globalIdx) => {
    const sliceStart = Math.max(0, globalIdx - 4);
    const subset = fullData.slice(sliceStart, globalIdx + 1);
    return subset.reduce((sum, item) => sum + item.close, 0) / subset.length;
  });

  const padLeft = 18;
  const padRight = 68;
  const padTop = 22;
  const padBottom = 26;
  const gap = 22;
  const usableHeight = Math.max(150, height - padTop - padBottom - gap);
  const mainChartHeight = Math.round(usableHeight * 0.72);
  const subTop = padTop + mainChartHeight + gap;
  const subChartHeight = Math.max(46, usableHeight - mainChartHeight);
  const chartWidth = Math.max(100, width - padLeft - padRight);
  const plotRight = padLeft + chartWidth;
  const plotPadX = 16;
  const innerPlotWidth = Math.max(40, chartWidth - plotPadX * 2);

  chartMetrics = {
    padLeft,
    plotPadX,
    innerPlotWidth,
    plotRight,
    padTop,
    mainChartHeight,
    subTop,
    subChartHeight,
    maxIdx: win.maxIdx,
  };

  // Scale Y-axis dynamically to points visible in the zoomed window
  const visibleSlice = fullData.slice(firstVisIdx, lastVisIdx + 1);
  const visibleMaSlice = showMA ? allMa.slice(firstVisIdx, lastVisIdx + 1) : [];
  const ySamples = visibleSlice.map((d) => d.close).concat(visibleMaSlice);
  const rawMin = Math.min(...ySamples);
  const rawMax = Math.max(...ySamples);
  const ySpan = rawMax - rawMin;
  const pricePad = Math.max(ySpan * 0.18, rawMax * 0.01 || 0.02);
  const minP = rawMin - pricePad;
  const maxP = rawMax + pricePad;
  const priceRange = Math.max(1e-6, maxP - minP);

  const getX = (globalIdx) => {
    if (fullData.length <= 1) return padLeft + chartWidth / 2;
    return padLeft + plotPadX + ((globalIdx - win.start) / win.span) * innerPlotWidth;
  };
  const getY = (price) => padTop + (1 - (price - minP) / priceRange) * mainChartHeight;

  const pointSpacing = fullData.length <= 1 ? innerPlotWidth : innerPlotWidth / win.span;
  const isDetailedZoom = win.zoom >= 1.35 || pointSpacing >= 96;
  const showBarLabels = win.zoom >= 1.55 || pointSpacing >= 108;

  // Horizontal dashed gridlines + right-aligned Y-axis price scale
  ctx.font = "600 10.5px Segoe UI, sans-serif";
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";

  const yTicks = isDetailedZoom ? 5 : 4;
  for (let i = 0; i <= yTicks; i++) {
    const ratio = i / yTicks;
    const y = padTop + ratio * mainChartHeight;
    const priceVal = maxP - ratio * priceRange;

    ctx.save();
    ctx.strokeStyle = "rgba(255, 255, 255, 0.06)";
    ctx.lineWidth = 1;
    ctx.setLineDash([3, 4]);
    ctx.beginPath();
    ctx.moveTo(padLeft, y);
    ctx.lineTo(plotRight, y);
    ctx.stroke();
    ctx.restore();

    ctx.fillStyle = "#7c8494";
    ctx.fillText(`\u20B1${formatPeso(priceVal)}`, plotRight + 8, y);
  }

  // Vertical right axis rule
  ctx.strokeStyle = "rgba(255, 255, 255, 0.07)";
  ctx.lineWidth = 1;
  ctx.beginPath();
  ctx.moveTo(plotRight, padTop);
  ctx.lineTo(plotRight, padTop + mainChartHeight);
  ctx.stroke();

  // Period-open horizontal reference baseline
  const openPrice = visibleSlice[0].close;
  const openY = getY(openPrice);
  ctx.save();
  ctx.strokeStyle = "rgba(148, 163, 184, 0.22)";
  ctx.lineWidth = 1;
  ctx.setLineDash([4, 4]);
  ctx.beginPath();
  ctx.moveTo(padLeft, openY);
  ctx.lineTo(plotRight, openY);
  ctx.stroke();
  ctx.restore();

  // Clip main plot area so zoomed segments slide smoothly at edges
  const drawStartIdx = Math.max(0, firstVisIdx - 1);
  const drawEndIdx = Math.min(win.maxIdx, lastVisIdx + 1);

  ctx.save();
  ctx.beginPath();
  ctx.rect(padLeft, padTop - 16, chartWidth, mainChartHeight + 20);
  ctx.clip();

  // Subtle vertical date gridlines when zoomed in enough
  if (pointSpacing >= 55) {
    ctx.save();
    ctx.strokeStyle = "rgba(255, 255, 255, 0.035)";
    ctx.lineWidth = 1;
    for (let idx = firstVisIdx; idx <= lastVisIdx; idx++) {
      const gx = getX(idx);
      ctx.beginPath();
      ctx.moveTo(gx, padTop);
      ctx.lineTo(gx, padTop + mainChartHeight);
      ctx.stroke();
    }
    ctx.restore();
  }

  if (fullData.length >= 2) {
    const areaGrad = ctx.createLinearGradient(0, padTop, 0, padTop + mainChartHeight);
    areaGrad.addColorStop(0, "rgba(59, 130, 246, 0.28)");
    areaGrad.addColorStop(0.75, "rgba(59, 130, 246, 0.05)");
    areaGrad.addColorStop(1, "rgba(59, 130, 246, 0.0)");

    ctx.beginPath();
    for (let idx = drawStartIdx; idx <= drawEndIdx; idx++) {
      const x = getX(idx);
      const y = getY(fullData[idx].close);
      if (idx === drawStartIdx) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    }
    ctx.lineTo(getX(drawEndIdx), padTop + mainChartHeight);
    ctx.lineTo(getX(drawStartIdx), padTop + mainChartHeight);
    ctx.closePath();
    ctx.fillStyle = areaGrad;
    ctx.fill();

    if (showMA) {
      ctx.save();
      ctx.beginPath();
      ctx.strokeStyle = "rgba(245, 158, 11, 0.85)";
      ctx.lineWidth = 1.5;
      ctx.setLineDash([4, 3]);
      for (let idx = drawStartIdx; idx <= drawEndIdx; idx++) {
        const x = getX(idx);
        const y = getY(allMa[idx]);
        if (idx === drawStartIdx) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      }
      ctx.stroke();
      ctx.restore();
    }
  }

  // Primary blue price line
  ctx.save();
  ctx.beginPath();
  ctx.strokeStyle = "#3b82f6";
  ctx.lineWidth = 2.4;
  ctx.lineJoin = "round";
  ctx.lineCap = "round";
  ctx.shadowColor = "rgba(59, 130, 246, 0.45)";
  ctx.shadowBlur = 8;

  for (let idx = drawStartIdx; idx <= drawEndIdx; idx++) {
    const x = getX(idx);
    const y = getY(fullData[idx].close);
    if (idx === drawStartIdx) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  }
  if (fullData.length >= 2) ctx.stroke();
  ctx.restore();

  // Build renderedPoints for visible points inside the plot bounds
  renderedPoints = [];
  for (let idx = firstVisIdx; idx <= lastVisIdx; idx++) {
    const x = getX(idx);
    const y = getY(fullData[idx].close);
    if (x >= padLeft - 4 && x <= plotRight + 4) {
      renderedPoints.push({ x, y, globalIdx: idx, data: fullData[idx], ma: allMa[idx] });
    }
  }

  // Draw dots & inline detailed price labels when zoomed in
  const showAllDots = renderedPoints.length <= 45;
  renderedPoints.forEach((pt) => {
    const isHovered = pt.globalIdx === hoveredIndex;
    if (!showAllDots && !isHovered && pt.globalIdx !== win.maxIdx) return;

    if (isHovered) {
      ctx.beginPath();
      ctx.arc(pt.x, pt.y, 9, 0, Math.PI * 2);
      ctx.fillStyle = "rgba(59, 130, 246, 0.25)";
      ctx.fill();
    }

    ctx.beginPath();
    ctx.arc(pt.x, pt.y, isHovered ? 4.8 : fullData.length === 1 ? 5 : isDetailedZoom ? 3.5 : 2.8, 0, Math.PI * 2);
    ctx.fillStyle = isHovered ? "#ffffff" : "#60a5fa";
    ctx.fill();
    ctx.lineWidth = isHovered ? 2.2 : 1.4;
    ctx.strokeStyle = isHovered ? "#3b82f6" : "#14161a";
    ctx.stroke();

    // Detailed inline close price labels when zoomed in
    if (isDetailedZoom && !isHovered && pt.x > padLeft + 24 && pt.x < plotRight - 24) {
      ctx.save();
      ctx.font = "600 10px Segoe UI, sans-serif";
      ctx.fillStyle = "rgba(226, 232, 240, 0.85)";
      ctx.textAlign = "center";
      const placeBelow = pt.y < padTop + 20;
      ctx.textBaseline = placeBelow ? "top" : "bottom";
      ctx.fillText(`\u20B1${formatPeso(pt.data.close)}`, pt.x, placeBelow ? pt.y + 8 : pt.y - 8);
      ctx.restore();
    }
  });

  ctx.restore(); // end main plot clip

  // Pinned latest close badge on right Y-axis (shows rightmost visible point or latest close)
  const rightMostPt = renderedPoints[renderedPoints.length - 1];
  if (rightMostPt) {
    const pillY = Math.max(padTop + 9, Math.min(padTop + mainChartHeight - 9, rightMostPt.y));
    const pillW = padRight - 6;
    const pillH = 18;
    ctx.save();
    drawRoundedRect(ctx, plotRight + 4, pillY - pillH / 2, pillW, pillH, 4);
    ctx.fillStyle = "#2563eb";
    ctx.fill();
    ctx.fillStyle = "#ffffff";
    ctx.font = "700 10px Segoe UI, sans-serif";
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillText(`\u20B1${formatPeso(rightMostPt.data.close)}`, plotRight + 8, pillY + 0.5);
    ctx.restore();
  }

  // Divider between main price chart and % change sub-chart
  ctx.strokeStyle = "rgba(255, 255, 255, 0.07)";
  ctx.lineWidth = 1;
  ctx.beginPath();
  ctx.moveTo(padLeft, subTop - gap / 2);
  ctx.lineTo(plotRight, subTop - gap / 2);
  ctx.stroke();

  const subMid = subTop + subChartHeight / 2;
  const maxAbsChg = Math.max(1.5, ...visibleSlice.map((d) => Math.abs(d.change)));

  ctx.strokeStyle = "rgba(255, 255, 255, 0.1)";
  ctx.lineWidth = 1;
  ctx.beginPath();
  ctx.moveTo(padLeft, subMid);
  ctx.lineTo(plotRight, subMid);
  ctx.stroke();

  ctx.fillStyle = "#6e7687";
  ctx.font = "700 9px Segoe UI, sans-serif";
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  ctx.fillText("% CHG", plotRight + 8, subMid);

  // Clip % CHG sub-chart bars neatly inside [padLeft, plotRight]
  ctx.save();
  ctx.beginPath();
  ctx.rect(padLeft, subTop - 10, chartWidth, subChartHeight + 16);
  ctx.clip();

  const barW = Math.min(26, Math.max(4, pointSpacing * 0.42));
  const maxBarH = subChartHeight / 2 - (showBarLabels ? 11 : 2);
  renderedPoints.forEach((pt) => {
    const x = pt.x - barW / 2;
    const rawH = (Math.abs(pt.data.change) / maxAbsChg) * Math.max(4, maxBarH);
    const barH = Math.max(2, rawH);
    const isHovered = pt.globalIdx === hoveredIndex;
    const c = pt.data.change;
    if (c > 0) {
      ctx.fillStyle = isHovered ? "#4ade80" : "rgba(34, 197, 94, 0.75)";
      drawRoundedRect(ctx, x, subMid - barH, barW, barH, 2.5);
      ctx.fill();
    } else if (c < 0) {
      ctx.fillStyle = isHovered ? "#f87171" : "rgba(239, 68, 68, 0.75)";
      drawRoundedRect(ctx, x, subMid, barW, barH, 2.5);
      ctx.fill();
    } else {
      ctx.fillStyle = isHovered ? "#cbd5e1" : "rgba(148, 163, 184, 0.45)";
      ctx.fillRect(x, subMid - 1, barW, 2);
    }

    if (showBarLabels && pt.x > padLeft + 20 && pt.x < plotRight - 20) {
      ctx.save();
      ctx.font = "600 9px Segoe UI, sans-serif";
      ctx.textAlign = "center";
      ctx.fillStyle = c > 0 ? "#86efac" : c < 0 ? "#fca5a5" : "#94a3b8";
      const lbl = `${c > 0 ? "+" : ""}${c.toFixed(1)}%`;
      if (c >= 0) {
        ctx.textBaseline = "bottom";
        ctx.fillText(lbl, pt.x, subMid - barH - 2);
      } else {
        ctx.textBaseline = "top";
        ctx.fillText(lbl, pt.x, subMid + barH + 2);
      }
      ctx.restore();
    }
  });
  ctx.restore(); // end sub-chart clip

  // X-Axis Date Labels (readable "Dec 1" format when zoomed or spaced well)
  ctx.fillStyle = "#7c8494";
  ctx.font = "600 10px Segoe UI, sans-serif";
  ctx.textAlign = "center";
  ctx.textBaseline = "top";
  const detailedDates = pointSpacing >= 66;
  const minLabelGap = detailedDates ? 56 : 48;
  let prevLabelX = -Infinity;
  renderedPoints.forEach((pt) => {
    if (pt.x < padLeft + 14 || pt.x > plotRight - 14) return;
    if (pt.x - prevLabelX < minLabelGap) return;
    ctx.fillText(formatAxisDate(pt.data.date, detailedDates), pt.x, subTop + subChartHeight + 6);
    prevLabelX = pt.x;
  });

  // Zoomed pan scrollbar indicator
  if (win.zoom > 1.01 && win.maxIdx > 0) {
    const trackY = height - 4;
    const thumbRatio = win.span / win.maxIdx;
    const thumbW = Math.max(32, chartWidth * thumbRatio);
    const posRatio = win.start / Math.max(1e-6, win.maxIdx - win.span);
    const thumbX = padLeft + posRatio * (chartWidth - thumbW);

    ctx.fillStyle = "#1f2430";
    ctx.fillRect(padLeft, trackY, chartWidth, 3);
    ctx.fillStyle = "#3b82f6";
    ctx.fillRect(thumbX, trackY, thumbW, 3);
  }

  // Hover crosshair + right-axis hover price badge
  const hp = renderedPoints.find((p) => p.globalIdx === hoveredIndex);
  if (hp) {
    ctx.save();
    ctx.setLineDash([3, 3]);
    ctx.strokeStyle = "rgba(148, 163, 184, 0.38)";
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(hp.x, padTop);
    ctx.lineTo(hp.x, subTop + subChartHeight);
    ctx.stroke();
    ctx.beginPath();
    ctx.moveTo(padLeft, hp.y);
    ctx.lineTo(plotRight, hp.y);
    ctx.stroke();
    ctx.restore();

    const hoverPillY = Math.max(padTop + 9, Math.min(padTop + mainChartHeight - 9, hp.y));
    const hoverPillW = padRight - 6;
    const hoverPillH = 18;
    ctx.save();
    drawRoundedRect(ctx, plotRight + 4, hoverPillY - hoverPillH / 2, hoverPillW, hoverPillH, 4);
    ctx.fillStyle = "#2b3242";
    ctx.fill();
    ctx.strokeStyle = "#4b5568";
    ctx.lineWidth = 1;
    ctx.stroke();
    ctx.fillStyle = "#f3f4f6";
    ctx.font = "700 10px Segoe UI, sans-serif";
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillText(`\u20B1${formatPeso(hp.data.close)}`, plotRight + 8, hoverPillY + 0.5);
    ctx.restore();
  }

  ctx.restore();
}

function updateHoverAtX(mouseX) {
  if (!renderedPoints.length) {
    hoveredIndex = -1;
    tooltipEl.classList.add("hidden");
    return;
  }

  let closestPt = null;
  let minDist = Infinity;
  renderedPoints.forEach((pt) => {
    const d = Math.abs(pt.x - mouseX);
    if (d < minDist) {
      minDist = d;
      closestPt = pt;
    }
  });

  const snapThreshold = Math.max(54, chartMetrics ? (chartMetrics.innerPlotWidth / Math.max(2, renderedPoints.length)) * 0.65 : 54);
  if (closestPt && minDist < snapThreshold) {
    hoveredIndex = closestPt.globalIdx;
    const c = closestPt.data.change;
    const chgColor = c > 0 ? "#4ade80" : c < 0 ? "#f87171" : "#94a3b8";
    const maHtml = showMA
      ? `<div class="tt-row"><span class="tt-key">5D MA</span><strong style="color:#fbbf24;">\u20B1${formatPeso(closestPt.ma)}</strong></div>`
      : "";

    tooltipEl.innerHTML = `
      <div class="tt-date">${escapeHtml(formatShortDate(closestPt.data.date))}</div>
      <div class="tt-row"><span class="tt-key">Close</span><strong>\u20B1${formatPeso(closestPt.data.close)}</strong></div>
      <div class="tt-row"><span class="tt-key">Change</span><strong style="color:${chgColor};">${c > 0 ? "+" : ""}${c.toFixed(2)}%</strong></div>
      ${maHtml}
    `;
    tooltipEl.classList.remove("hidden");

    const wrapRect = canvasWrap.getBoundingClientRect();
    const ttW = tooltipEl.offsetWidth || 152;
    const ttH = tooltipEl.offsetHeight || 76;
    const preferRight = closestPt.x + 16 + ttW < wrapRect.width - 74;
    const rawLeft = preferRight ? closestPt.x + 16 : closestPt.x - ttW - 16;
    const leftPos = Math.max(10, Math.min(wrapRect.width - ttW - 10, rawLeft));
    const topPos = Math.max(10, Math.min(wrapRect.height - ttH - 10, closestPt.y - ttH / 2));
    tooltipEl.style.left = `${leftPos}px`;
    tooltipEl.style.top = `${topPos}px`;
  } else {
    hoveredIndex = -1;
    tooltipEl.classList.add("hidden");
  }
}

function zoomChartAtRatio(scaleFactor, anchorRatio) {
  if (!activeStock) return;
  const fullData = getScopedHistory(activeStock);
  if (fullData.length < 2) return;

  const win = getClampedWindow(fullData.length);
  const ratio = Math.max(0, Math.min(1, anchorRatio));
  const anchorDataIdx = win.start + ratio * win.span;
  const minSpan = Math.min(win.maxIdx, 1.8);
  const newSpan = Math.max(minSpan, Math.min(win.maxIdx, win.span * scaleFactor));

  let newStart = anchorDataIdx - ratio * newSpan;
  let newEnd = newStart + newSpan;

  if (newStart < 0) {
    newStart = 0;
    newEnd = Math.min(win.maxIdx, newSpan);
  }
  if (newEnd > win.maxIdx) {
    newEnd = win.maxIdx;
    newStart = Math.max(0, win.maxIdx - newSpan);
  }

  viewStart = newStart;
  viewEnd = newEnd;
  drawChart();
  if (lastMouseX !== null) {
    updateHoverAtX(lastMouseX);
    drawChart();
  }
}

function panChartByFraction(direction) {
  if (!activeStock) return;
  const fullData = getScopedHistory(activeStock);
  if (fullData.length < 2) return;

  let win = getClampedWindow(fullData.length);
  if (win.zoom <= 1.01) {
    // Zoom in gently around center first so left/right buttons can pan smoothly
    zoomChartAtRatio(0.55, 0.5);
    win = getClampedWindow(fullData.length);
  }
  const shift = direction * win.span * 0.25;
  let newStart = win.start + shift;
  let newEnd = win.end + shift;
  if (newStart < 0) {
    newStart = 0;
    newEnd = win.span;
  } else if (newEnd > win.maxIdx) {
    newEnd = win.maxIdx;
    newStart = Math.max(0, win.maxIdx - win.span);
  }
  viewStart = newStart;
  viewEnd = newEnd;
  drawChart();
}

canvas.addEventListener("mousemove", (e) => {
  const rect = canvas.getBoundingClientRect();
  const mouseX = e.clientX - rect.left;
  lastMouseX = mouseX;

  if (isDragging && chartMetrics && activeStock) {
    const fullData = getScopedHistory(activeStock);
    if (fullData.length >= 2) {
      const win = getClampedWindow(fullData.length);
      if (win.zoom > 1.01) {
        const deltaX = e.clientX - dragStartX;
        const deltaIdx = -(deltaX / chartMetrics.innerPlotWidth) * win.span;
        let newStart = win.start + deltaIdx;
        let newEnd = win.end + deltaIdx;
        if (newStart < 0) {
          newStart = 0;
          newEnd = win.span;
        } else if (newEnd > win.maxIdx) {
          newEnd = win.maxIdx;
          newStart = Math.max(0, win.maxIdx - win.span);
        }
        viewStart = newStart;
        viewEnd = newEnd;
        dragStartX = e.clientX;
        drawChart();
      }
    }
    return;
  }

  updateHoverAtX(mouseX);
  drawChart();
});

canvas.addEventListener("mouseleave", () => {
  lastMouseX = null;
  hoveredIndex = -1;
  isDragging = false;
  canvasWrap.classList.remove("dragging");
  tooltipEl.classList.add("hidden");
  drawChart();
});

canvas.addEventListener("mousedown", (e) => {
  if (!activeStock) return;
  const fullData = getScopedHistory(activeStock);
  const win = getClampedWindow(fullData.length);
  if (win.zoom > 1.01) {
    isDragging = true;
    dragStartX = e.clientX;
    canvasWrap.classList.add("dragging");
  }
});

window.addEventListener("mouseup", () => {
  isDragging = false;
  canvasWrap.classList.remove("dragging");
});

canvas.addEventListener(
  "wheel",
  (e) => {
    e.preventDefault();
    const delta = e.deltaY !== 0 ? e.deltaY : e.deltaX;
    if (delta === 0) return;

    const rect = canvas.getBoundingClientRect();
    const mouseX = e.clientX - rect.left;
    lastMouseX = mouseX;

    let anchorRatio = 0.5;
    if (chartMetrics && chartMetrics.innerPlotWidth > 0) {
      anchorRatio = (mouseX - (chartMetrics.padLeft + chartMetrics.plotPadX)) / chartMetrics.innerPlotWidth;
    }

    const scaleFactor = delta < 0 ? 1 / 1.24 : 1.24;
    zoomChartAtRatio(scaleFactor, anchorRatio);
  },
  { passive: false }
);

if (panLeftBtn) panLeftBtn.addEventListener("click", () => panChartByFraction(-1));
if (panRightBtn) panRightBtn.addEventListener("click", () => panChartByFraction(1));

zoomInBtn.addEventListener("click", () => zoomChartAtRatio(1 / 1.35, 0.5));
zoomOutBtn.addEventListener("click", () => zoomChartAtRatio(1.35, 0.5));

zoomResetBtn.addEventListener("click", () => {
  resetChartView();
  drawChart();
});

[timeframePillsEl, tableTimeframePillsEl].forEach((container) => {
  if (!container) return;
  container.querySelectorAll(".tf-pill").forEach((pill) => {
    pill.addEventListener("click", () => {
      setTimeframeDays(Number(pill.getAttribute("data-days")) || 30);
    });
  });
});

if (toggleMaBtn) {
  toggleMaBtn.addEventListener("click", () => {
    showMA = !showMA;
    toggleMaBtn.classList.toggle("active", showMA);
    drawChart();
  });
}

if (exportCsvBtn) {
  exportCsvBtn.addEventListener("click", exportActiveStockCsv);
}

tabChartBtn.addEventListener("click", () => switchDetailTab("chart"));
tabTableBtn.addEventListener("click", () => switchDetailTab("table"));

backToListBtn.addEventListener("click", () => {
  hoveredIndex = -1;
  tooltipEl.classList.add("hidden");
  document.body.classList.remove("in-detail");
  detailView.classList.remove("active");
  watchlistView.classList.add("active");
});

sortSelect.addEventListener("change", renderWatchlist);
refreshBtn.addEventListener("click", triggerManualRefresh);

// Search & filter events
searchInput.addEventListener("input", () => {
  searchQuery = searchInput.value;
  searchClearBtn.classList.toggle("hidden", !searchQuery);
  renderWatchlist();
});

searchClearBtn.addEventListener("click", () => {
  searchQuery = "";
  searchInput.value = "";
  searchClearBtn.classList.add("hidden");
  searchInput.focus();
  renderWatchlist();
});

filterPillsEl.querySelectorAll(".filter-pill").forEach((pill) => {
  pill.addEventListener("click", () => {
    quickFilterMode = pill.getAttribute("data-filter") || "all";
    filterPillsEl.querySelectorAll(".filter-pill").forEach((p) => {
      p.classList.toggle("active", p === pill);
    });
    renderWatchlist();
  });
});

// Add / remove modal events
addStockBtn.addEventListener("click", openAddModal);
addModalCloseBtn.addEventListener("click", closeAddModal);
addModalEl.addEventListener("click", (e) => {
  if (e.target === addModalEl) closeAddModal();
});
modalSearchInput.addEventListener("input", renderModalResults);

removeModalCloseBtn.addEventListener("click", closeRemoveModal);
removeCancelBtn.addEventListener("click", closeRemoveModal);
removeConfirmBtn.addEventListener("click", confirmRemoveStock);
removeModalEl.addEventListener("click", (e) => {
  if (e.target === removeModalEl) closeRemoveModal();
});

// Custom dark date picker events
prevDateBtn.addEventListener("click", () => stepSessionDate(-1));
nextDateBtn.addEventListener("click", () => stepSessionDate(1));

datePickerBtn.addEventListener("click", (e) => {
  e.stopPropagation();
  if (isPopoverOpen) closeDatePopover();
  else openDatePopover();
});

calPrevMonthBtn.addEventListener("click", (e) => {
  e.stopPropagation();
  calendarViewMonth -= 1;
  if (calendarViewMonth < 0) {
    calendarViewMonth = 11;
    calendarViewYear -= 1;
  }
  renderCalendarGrid();
});

calNextMonthBtn.addEventListener("click", (e) => {
  e.stopPropagation();
  calendarViewMonth += 1;
  if (calendarViewMonth > 11) {
    calendarViewMonth = 0;
    calendarViewYear += 1;
  }
  renderCalendarGrid();
});

resetLatestBtn.addEventListener("click", () => {
  selectSessionDate(null);
  closeDatePopover();
});

calLatestBtn.addEventListener("click", () => {
  selectSessionDate(null);
  closeDatePopover();
});

document.addEventListener("click", (e) => {
  if (isPopoverOpen && !dateNavWrap.contains(e.target)) {
    closeDatePopover();
  }
});

document.addEventListener("keydown", (e) => {
  if (e.key === "Escape") {
    if (!addModalEl.classList.contains("hidden")) closeAddModal();
    else if (!removeModalEl.classList.contains("hidden")) closeRemoveModal();
    else if (isPopoverOpen) closeDatePopover();
  }
});

function closePopup() {
  fetch("/api/shutdown", { method: "POST", keepalive: true }).catch(() => {});
  setTimeout(() => window.close(), 120);
}

closeXBtn.addEventListener("click", closePopup);
gotItBtn.addEventListener("click", closePopup);
detailCloseBtn.addEventListener("click", closePopup);

function applyPayload(payload) {
  if (!payload) return;

  if (payload.error) {
    errorBannerEl.textContent = payload.error;
    errorBannerEl.classList.remove("hidden");
  } else {
    errorBannerEl.classList.add("hidden");
  }

  allStocks = Array.isArray(payload.stocks) ? payload.stocks : [];
  latestLoggedDateStr = payload.latestDate || null;
  earliestLoggedDateStr = payload.earliestDate || null;
  marketOpen = Boolean(payload.marketOpen);
  if (payload.marketLabel) marketLabel = payload.marketLabel;
  if (payload.syncSource) syncSourceText = payload.syncSource;
  if (payload.lastSyncedAt) lastSyncedAtText = payload.lastSyncedAt;

  if (Array.isArray(payload.availableDates) && payload.availableDates.length) {
    availableDates = [...payload.availableDates].sort();
  } else {
    const inferred = new Set();
    allStocks.forEach((s) => (s.history || []).forEach((h) => inferred.add(h.date)));
    if (latestLoggedDateStr) inferred.add(latestLoggedDateStr);
    availableDates = Array.from(inferred).sort();
  }
  availableDateSet = new Set(availableDates);

  if (payload.status) liveStatusText = payload.status;

  if (!isPopoverOpen) {
    syncCalendarMonthToDate(getEffectiveDate());
  }

  updateDateControls();
  renderWatchlist();

  if (activeStock && detailView.classList.contains("active")) {
    const updated = allStocks.find((s) => s.symbol === activeStock.symbol);
    if (updated) {
      activeStock = updated;
      refreshDetailMetrics();
      if (chartPanel.classList.contains("active")) drawChart();
    } else {
      document.body.classList.remove("in-detail");
      detailView.classList.remove("active");
      watchlistView.classList.add("active");
      activeStock = null;
    }
  }
}

async function pollExcelUpdates() {
  try {
    const resp = await fetch("/api/stocks", { cache: "no-store" });
    if (resp.ok) {
      const fresh = await resp.json();
      applyPayload(fresh);
    }
  } catch (_) {}
}

if (typeof ResizeObserver !== "undefined") {
  new ResizeObserver(() => {
    if (detailView.classList.contains("active") && chartPanel.classList.contains("active")) {
      drawChart();
    }
  }).observe(canvasWrap);
}

applyPayload(window.__INITIAL_STOCKS__);
setInterval(pollExcelUpdates, 15000);
"""

HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PSE Market Updates — Watchlist</title>
  <style>__CSS__</style>
</head>
<body>
  <div class="popup-shell">
    <!-- Top Bar -->
    <header class="top-bar">
      <div class="brand">
        <div class="brand-icon" aria-hidden="true">
          <span></span>
          <span></span>
          <span></span>
        </div>
        <span class="brand-title">PSE Market Updates</span>
        <span id="status-badge" class="status-pill">__STATUS_BADGE__</span>
        <span id="sync-meta-label" class="sync-meta-chip"></span>
      </div>

      <div class="top-right">
        <button id="refresh-btn" type="button" class="refresh-btn" title="Refresh live PSE quotes now">
          <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M21 12a9 9 0 1 1-2.64-6.36"/><polyline points="21 3 21 9 15 9"/></svg>
          <span>Refresh</span>
        </button>

        <!-- Custom Dark Session Date Picker -->
        <div id="date-nav-wrap" class="date-nav-wrap">
          <div class="date-stepper-group">
            <button id="prev-date-btn" type="button" class="date-step-btn" title="Previous logged session" aria-label="Previous logged session">
              <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><polyline points="15 18 9 12 15 6"/></svg>
            </button>
            <button id="date-picker-btn" type="button" class="date-trigger-btn" aria-haspopup="dialog" aria-expanded="false" title="Browse logged market sessions">
              <svg class="cal-ic" width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="4" width="18" height="18" rx="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/></svg>
              <span id="date-picker-label">&mdash;</span>
              <span id="date-archive-tag" class="archive-dot hidden" title="Viewing historical snapshot"></span>
              <svg class="chev-ic" width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><polyline points="6 9 12 15 18 9"/></svg>
            </button>
            <button id="next-date-btn" type="button" class="date-step-btn" title="Next logged session" aria-label="Next logged session">
              <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><polyline points="9 18 15 12 9 6"/></svg>
            </button>
          </div>

          <button id="reset-latest-btn" type="button" class="latest-jump-btn hidden" title="Return to latest logged session">Latest</button>

          <!-- Floating Calendar Popover -->
          <div id="date-popover" class="date-popover hidden" role="dialog" aria-label="Select logged market session">
            <div class="cal-header">
              <button id="cal-prev-month" type="button" class="cal-nav-btn" aria-label="Previous month">
                <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><polyline points="15 18 9 12 15 6"/></svg>
              </button>
              <span id="cal-month-label" class="cal-month-title">&mdash;</span>
              <button id="cal-next-month" type="button" class="cal-nav-btn" aria-label="Next month">
                <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><polyline points="9 18 15 12 9 6"/></svg>
              </button>
            </div>
            <div class="cal-weekdays">
              <span>MO</span><span>TU</span><span>WE</span><span>TH</span><span>FR</span><span>SA</span><span>SU</span>
            </div>
            <div id="cal-grid" class="cal-grid"></div>
            <div class="cal-footer">
              <span id="cal-session-count">0 sessions logged</span>
              <button id="cal-latest-btn" type="button" class="cal-latest-link">Jump to Latest</button>
            </div>
          </div>
        </div>

        <button id="close-x" type="button" class="icon-close" title="Close window" aria-label="Close">&times;</button>
      </div>
    </header>

    <div id="error-banner" class="error-banner hidden"></div>

    <!-- VIEW 1: WATCHLIST -->
    <main id="watchlist-view" class="content-area active">
      <div class="watchlist-header-row">
        <div class="watchlist-title-group">
          <h1 class="section-title">Watchlist</h1>
          <div class="breadth-strip" aria-label="Market breadth">
            <span id="breadth-up" class="breadth-item up">&Delta; 0 Up</span>
            <span class="breadth-sep">&middot;</span>
            <span id="breadth-flat" class="breadth-item flat">&bull; 0 Flat</span>
            <span class="breadth-sep">&middot;</span>
            <span id="breadth-down" class="breadth-item down">&nabla; 0 Down</span>
          </div>
        </div>

        <button id="add-stock-btn" type="button" class="add-stock-btn" title="Add a PSE stock to your watchlist">
          <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><line x1="12" y1="5" x2="12" y2="19"/><line x1="5" y1="12" x2="19" y2="12"/></svg>
          <span>Add Stock</span>
        </button>
      </div>

      <div class="filter-toolbar">
        <div class="filter-left">
          <div class="search-box">
            <svg class="search-ic" width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/></svg>
            <input id="search-input" type="text" class="search-input" placeholder="Search symbol or company..." autocomplete="off" />
            <button id="search-clear-btn" type="button" class="search-clear-btn hidden" aria-label="Clear search">&times;</button>
          </div>

          <div id="filter-pills" class="filter-pills" role="group" aria-label="Quick filter">
            <button type="button" class="filter-pill active" data-filter="all">All</button>
            <button type="button" class="filter-pill" data-filter="gainers">Gainers</button>
            <button type="button" class="filter-pill" data-filter="losers">Losers</button>
          </div>
        </div>

        <label class="sort-control" for="sort-select">
          <span>Sort</span>
          <select id="sort-select">
            <option value="default">Default Order</option>
            <option value="gain">Highest Gain (%)</option>
            <option value="loss">Biggest Drop (%)</option>
            <option value="price-desc">Highest Price (&#8369;)</option>
            <option value="alpha">Company Name (A&ndash;Z)</option>
          </select>
        </label>
      </div>

      <section class="table-card">
        <div class="table-header-row">
          <span>Symbol</span>
          <span>Name</span>
          <span class="right">Price</span>
          <span class="right">% Change</span>
          <span class="right">Actions</span>
        </div>
        <div id="watchlist" class="watchlist-box" aria-live="polite"></div>
      </section>

      <footer class="bottom-bar">
        <span id="footer-count" class="footer-hint">Click any row or chart icon to inspect analytics</span>
        <button id="got-it-btn" type="button" class="primary-btn">Done</button>
      </footer>
    </main>

    <!-- VIEW 2: EQUITY TREND ANALYTICS -->
    <section id="detail-view" class="content-area">
      <div class="detail-top-row">
        <div class="detail-left">
          <button id="back-to-list-btn" type="button" class="back-btn">&larr; Watchlist</button>
          <div class="detail-identity">
            <span id="detail-symbol" class="detail-symbol">PSE</span>
            <span id="detail-name" class="detail-name">Company</span>
          </div>
        </div>

        <div class="detail-right">
          <div class="detail-quote-inline">
            <span id="detail-price" class="detail-price">&#8369;0.00</span>
            <span id="detail-change" class="detail-change flat">0.00%</span>
          </div>
          <div class="view-tabs" role="tablist">
            <button id="tab-chart" type="button" class="tab-btn active" role="tab" aria-selected="true">Chart</button>
            <button id="tab-table" type="button" class="tab-btn" role="tab" aria-selected="false">Table</button>
          </div>
        </div>
      </div>

      <!-- Compact 4-Card KPI Strip -->
      <div class="kpi-grid">
        <div class="kpi-card">
          <span class="kpi-label">PERIOD HIGH</span>
          <strong id="kpi-high" class="kpi-val">&mdash;</strong>
        </div>
        <div class="kpi-card">
          <span class="kpi-label">PERIOD LOW</span>
          <strong id="kpi-low" class="kpi-val">&mdash;</strong>
        </div>
        <div class="kpi-card">
          <span class="kpi-label">AVERAGE</span>
          <strong id="kpi-avg" class="kpi-val">&mdash;</strong>
        </div>
        <div class="kpi-card">
          <span class="kpi-label">PERIOD RETURN</span>
          <strong id="kpi-return" class="kpi-val">&mdash;</strong>
        </div>
      </div>

      <!-- TAB 1: Upgraded Dark Interactive Chart -->
      <div id="chart-panel" class="detail-panel active">
        <div class="chart-toolbar">
          <div class="chart-toolbar-left">
            <div id="timeframe-pills" class="timeframe-pills" role="group" aria-label="Chart timeframe">
              <button type="button" class="tf-pill" data-days="7">7D</button>
              <button type="button" class="tf-pill" data-days="14">14D</button>
              <button type="button" class="tf-pill active" data-days="30">30D</button>
              <button type="button" class="tf-pill" data-days="60">60D</button>
              <button type="button" class="tf-pill" data-days="9999">ALL</button>
            </div>
            <div class="chart-legend">
              <span class="legend-item"><i class="dot price"></i> Close (&#8369;)</span>
              <button id="toggle-ma-btn" type="button" class="legend-toggle active" title="Toggle 5-day moving average">
                <i class="dot ma"></i> 5D MA
              </button>
              <span class="legend-item"><i class="dot bar"></i> % Chg</span>
            </div>
          </div>

          <div class="zoom-controls">
            <button id="pan-left-btn" type="button" class="zoom-btn" title="Pan Left">&larr;</button>
            <button id="pan-right-btn" type="button" class="zoom-btn" title="Pan Right">&rarr;</button>
            <button id="zoom-out-btn" type="button" class="zoom-btn" title="Zoom Out">&minus;</button>
            <span id="zoom-level-label" class="zoom-label">1.0&times;</span>
            <button id="zoom-in-btn" type="button" class="zoom-btn" title="Zoom In">+</button>
            <button id="zoom-reset-btn" type="button" class="zoom-btn" title="Reset Zoom">Reset</button>
          </div>
        </div>

        <div class="canvas-wrapper">
          <canvas id="trend-canvas"></canvas>
          <div id="chart-empty-state" class="empty-state hidden"></div>
          <div id="chart-tooltip" class="chart-tooltip hidden"></div>
        </div>
      </div>

      <!-- TAB 2: Dark Historical Data Table + CSV Export -->
      <div id="table-panel" class="detail-panel">
        <div class="table-toolbar">
          <div id="table-timeframe-pills" class="timeframe-pills" role="group" aria-label="Table timeframe">
            <button type="button" class="tf-pill" data-days="7">7D</button>
            <button type="button" class="tf-pill" data-days="14">14D</button>
            <button type="button" class="tf-pill active" data-days="30">30D</button>
            <button type="button" class="tf-pill" data-days="60">60D</button>
            <button type="button" class="tf-pill" data-days="9999">ALL</button>
          </div>

          <button id="export-csv-btn" type="button" class="export-csv-btn" title="Download visible historical sessions as CSV">
            <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>
            <span>Export CSV</span>
          </button>
        </div>

        <div class="history-table-wrap">
          <table class="history-table">
            <thead>
              <tr>
                <th>DATE</th>
                <th class="right">CLOSING PRICE</th>
                <th class="right">DAILY CHANGE</th>
                <th class="right">VS PERIOD AVG</th>
              </tr>
            </thead>
            <tbody id="history-tbody"></tbody>
          </table>
        </div>
      </div>

      <footer class="bottom-bar">
        <span id="detail-footer-hint" class="footer-hint">Scroll wheel to zoom &bull; Drag horizontally to pan when zoomed</span>
        <button id="detail-close-btn" type="button" class="primary-btn">Done</button>
      </footer>
    </section>

    <!-- MODAL: ADD PSE STOCK -->
    <div id="add-modal" class="modal-backdrop hidden" role="dialog" aria-modal="true" aria-labelledby="add-modal-title">
      <div class="modal-card">
        <div class="modal-header">
          <h2 id="add-modal-title" class="modal-title">Add PSE Stock to Watchlist</h2>
          <button id="add-modal-close" type="button" class="icon-close" aria-label="Close modal">&times;</button>
        </div>
        <div class="modal-body">
          <div class="modal-search-wrap">
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/></svg>
            <input id="modal-search-input" type="text" class="modal-search-input" placeholder="Search ticker or company (e.g. SM, BDO, JFC, ALI)..." autocomplete="off" />
          </div>
          <div id="modal-status" class="modal-status">Loading PSE directory...</div>
          <div id="modal-results" class="modal-results"></div>
        </div>
      </div>
    </div>

    <!-- MODAL: CONFIRM REMOVE STOCK -->
    <div id="remove-modal" class="modal-backdrop hidden" role="dialog" aria-modal="true" aria-labelledby="remove-modal-title">
      <div class="modal-card compact">
        <div class="modal-header">
          <h2 id="remove-modal-title" class="modal-title">Remove Stock?</h2>
          <button id="remove-modal-close" type="button" class="icon-close" aria-label="Close modal">&times;</button>
        </div>
        <div class="modal-body">
          <p id="remove-modal-desc" class="modal-desc"></p>
        </div>
        <div class="modal-footer">
          <button id="remove-cancel-btn" type="button" class="btn-secondary">Cancel</button>
          <button id="remove-confirm-btn" type="button" class="btn-danger">Remove</button>
        </div>
      </div>
    </div>

    <div id="toast" class="toast hidden" role="status" aria-live="polite"></div>
  </div>

  <script>
    window.__INITIAL_STOCKS__ = __INITIAL_PAYLOAD__;
  </script>
  <script>__JS__</script>
</body>
</html>
"""


def render_page_html() -> bytes:
    payload = load_workbook_payload()
    safe_json = json.dumps(payload).replace("</", "<\\/")
    html = (
        HTML_TEMPLATE.replace("__CSS__", CSS_CODE)
        .replace("__JS__", JS_CODE)
        .replace("__INITIAL_PAYLOAD__", safe_json)
        .replace("__STATUS_BADGE__", payload.get("marketLabel", "PSE CLOSED"))
    )
    return html.encode("utf-8")


class WatchlistHandler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: bytes, content_type: str):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, code: int, obj: dict):
        self._send(code, json.dumps(obj).encode("utf-8"), "application/json; charset=utf-8")

    def _read_json_body(self) -> dict:
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = 0
        if length <= 0:
            return {}
        raw = self.rfile.read(min(length, 65536))
        try:
            parsed = json.loads(raw.decode("utf-8"))
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/health":
            self._send_json(200, {"status": "ok"})
        elif path == "/api/stocks":
            self._send_json(200, load_workbook_payload())
        elif path == "/api/pse-symbols":
            if market_updater is None or not hasattr(market_updater, "fetch_pse_universe"):
                self._send_json(503, {"ok": False, "symbols": [], "error": "PSE directory unavailable."})
                return
            symbols, source = market_updater.fetch_pse_universe(force=False)
            current = load_workbook_payload()
            watchlist = [s["symbol"] for s in current.get("stocks", [])]
            if symbols:
                self._send_json(
                    200,
                    {"ok": True, "source": source, "symbols": symbols, "watchlist": watchlist, "error": None},
                )
            else:
                self._send_json(
                    503,
                    {
                        "ok": False,
                        "source": None,
                        "symbols": [],
                        "watchlist": watchlist,
                        "error": "Could not load PSE symbols from local or public Phisix API.",
                    },
                )
        elif path in ("/", "/index.html"):
            self._send(200, render_page_html(), "text/html; charset=utf-8")
        else:
            self._send(404, b"Not Found", "text/plain; charset=utf-8")

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/api/shutdown":
            self._send_json(200, {"closing": True})
            threading.Timer(0.1, lambda: os._exit(0)).start()
        elif path == "/api/refresh":
            ok, msg = sync_market_data(backfill=False, wait=True)
            payload = load_workbook_payload(force=True)
            self._send_json(200 if ok else 503, {"ok": ok, "message": msg, "payload": payload})
        elif path == "/api/watchlist/add":
            body = self._read_json_body()
            symbol = str(body.get("symbol", "")).strip().upper()
            name = str(body.get("name", "")).strip()
            if market_updater is None or not hasattr(market_updater, "add_stock_to_workbook"):
                self._send_json(503, {"ok": False, "message": "Updater unavailable."})
                return
            if not _SYNC_LOCK.acquire(timeout=15):
                self._send_json(409, {"ok": False, "message": "Sync busy. Try again in a moment."})
                return
            try:
                ok, msg = market_updater.add_stock_to_workbook(FILE_PATH, symbol, name)
            finally:
                _SYNC_LOCK.release()
            payload = load_workbook_payload(force=True)
            self._send_json(200 if ok else 400, {"ok": ok, "message": msg, "payload": payload})
        elif path == "/api/watchlist/remove":
            body = self._read_json_body()
            symbol = str(body.get("symbol", "")).strip().upper()
            if market_updater is None or not hasattr(market_updater, "remove_stock_from_workbook"):
                self._send_json(503, {"ok": False, "message": "Updater unavailable."})
                return
            if not _SYNC_LOCK.acquire(timeout=15):
                self._send_json(409, {"ok": False, "message": "Sync busy. Try again in a moment."})
                return
            try:
                ok, msg = market_updater.remove_stock_from_workbook(FILE_PATH, symbol)
            finally:
                _SYNC_LOCK.release()
            payload = load_workbook_payload(force=True)
            self._send_json(200 if ok else 400, {"ok": ok, "message": msg, "payload": payload})
        else:
            self._send(404, b"Not Found", "text/plain; charset=utf-8")

    def log_message(self, format, *args):
        return


def run_server(host: str = "127.0.0.1", port: int = 8501, skip_initial_sync: bool = False):
    if not skip_initial_sync:
        sync_market_data(backfill=True, wait=True)

    stop_event = threading.Event()
    sync_thread = threading.Thread(
        target=_background_sync_loop,
        args=(stop_event,),
        daemon=True,
    )
    sync_thread.start()

    server = ThreadingHTTPServer((host, port), WatchlistHandler)
    print(f"PSE Market Updates running at http://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_event.set()
        server.server_close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="PSE Stock Updates Local UI Server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8501)
    parser.add_argument(
        "--skip-initial-sync",
        action="store_true",
        help="Skip initial workbook sync on startup (e.g. when launcher.py already ran it).",
    )
    args = parser.parse_args()
    run_server(host=args.host, port=args.port, skip_initial_sync=args.skip_initial_sync)
