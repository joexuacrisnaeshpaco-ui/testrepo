import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import openpyxl
import requests

# Automatically finds the exact folder where updater.py is located
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
FILE_PATH = os.path.join(BASE_DIR, "test_data.xlsx")

LOCAL_API_URL = "http://localhost:8080/stocks.json"
PUBLIC_PHISIX_URLS = [
    "https://phisix-api3.appspot.com/stocks.json",
    "https://phisix-api4.appspot.com/stocks.json",
    "https://phisix-api.appspot.com/stocks.json",
]
PUBLIC_PHISIX_HISTORY_BASE = "https://phisix-api3.appspot.com/stocks"
LOCAL_PHISIX_HISTORY_BASE = "http://localhost:8080/stocks"
PSE_FRAMES_URL = "https://frames.pse.com.ph/security/{symbol}"
MAX_BACKFILL_WEEKDAYS = 30
UNIVERSE_CACHE_TTL_SECONDS = 600
PHT_TZ = timezone(timedelta(hours=8))

_META_LOCK = threading.Lock()
LAST_SYNC_META = {"source": None, "syncedAt": None, "error": None}

_UNIVERSE_LOCK = threading.Lock()
_UNIVERSE_CACHE = {"ts": 0.0, "symbols": [], "source": None}


def _now_pht() -> datetime:
    return datetime.now(PHT_TZ)


def _record_sync_meta(source=None, error=None):
    with _META_LOCK:
        if source is not None:
            LAST_SYNC_META["source"] = source
        if error is None:
            LAST_SYNC_META["syncedAt"] = _now_pht().strftime("%H:%M")
        LAST_SYNC_META["error"] = error


def get_last_sync_meta() -> dict:
    """Returns a copy of the latest sync source, timestamp (HH:MM PHT), and error."""
    with _META_LOCK:
        return dict(LAST_SYNC_META)


def format_cell_date(val) -> str:
    """Normalizes Excel date cells (datetime or string) into YYYY-MM-DD."""
    if hasattr(val, "strftime"):
        return val.strftime("%Y-%m-%d")
    return str(val).strip()[:10]


def _parse_phisix_stocks(data: dict) -> dict:
    """Extracts {symbol: {name, price, change}} from a Phisix JSON payload."""
    stocks_list = data.get("stocks") or data.get("stock") or []
    price_map = {}
    for stock in stocks_list:
        symbol = stock.get("symbol")
        price_obj = stock.get("price") or {}
        price = price_obj.get("amount") if isinstance(price_obj, dict) else None
        percent_change = stock.get("percentChange")
        if percent_change is None:
            percent_change = stock.get("percent_change")
        name = stock.get("name")

        if symbol and price is not None:
            sym_clean = str(symbol).strip()
            price_map[sym_clean] = {
                "name": str(name).strip() if name else sym_clean,
                "price": float(price),
                "change": float(percent_change) if percent_change is not None else 0.0,
            }
    return price_map


def _fetch_pse_direct_quote(symbol: str):
    """Fallback: fetches live quote directly from PSE's public security page."""
    url = PSE_FRAMES_URL.format(symbol=symbol.lower())
    try:
        response = requests.get(
            url,
            timeout=5,
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                "Cache-Control": "no-cache",
            },
        )
        if response.status_code == 200:
            html = response.text
            price_match = re.search(
                r'(?:Last\s*Traded\s*Price|last-price|quote-price)[^>]*>\s*([0-9,]+\.\d+)',
                html,
                re.IGNORECASE,
            )
            chg_match = re.search(r'([+-]?\d+\.\d+)\s*%', html)
            if price_match:
                price = float(price_match.group(1).replace(",", ""))
                change = float(chg_match.group(1)) if chg_match else 0.0
                return symbol, {"name": symbol, "price": price, "change": change}
    except Exception:
        pass
    return symbol, None


def fetch_live_quotes(tickers=None):
    """Fetches latest quotes from local Java Phisix, falling back to public Phisix API or PSE."""
    # 1. Try local Java Phisix microservice first
    try:
        response = requests.get(LOCAL_API_URL, timeout=2)
        if response.status_code == 200:
            price_map = _parse_phisix_stocks(response.json())
            if price_map:
                print("Connected to local Java Phisix microservice (localhost:8080).")
                _cache_universe_from_map(price_map, "Local Phisix")
                return price_map, LOCAL_PHISIX_HISTORY_BASE, "Local Phisix"
        else:
            print(f"Local server returned status {response.status_code}; trying public Phisix API...")
    except requests.exceptions.RequestException:
        print("Local Java Phisix server not reachable on localhost:8080; trying public Phisix API...")

    # 2. Fallback to public Phisix API mirrors
    for url in PUBLIC_PHISIX_URLS:
        try:
            response = requests.get(url, timeout=8)
            if response.status_code == 200:
                price_map = _parse_phisix_stocks(response.json())
                if price_map:
                    print(f"Connected to public Phisix API ({url}).")
                    _cache_universe_from_map(price_map, "Public Phisix")
                    return price_map, PUBLIC_PHISIX_HISTORY_BASE, "Public Phisix"
        except requests.exceptions.RequestException:
            continue

    # 3. Last-resort fallback: scrape PSE frames directly for watchlist tickers
    if tickers:
        print("Public Phisix API unavailable; fetching quotes directly from PSE...")
        with ThreadPoolExecutor(max_workers=min(13, max(1, len(tickers)))) as executor:
            results = list(executor.map(_fetch_pse_direct_quote, tickers))
        pse_map = {sym: quote for sym, quote in results if quote is not None}
        if pse_map:
            print(f"Fetched {len(pse_map)} live quotes directly from PSE.")
            return pse_map, PUBLIC_PHISIX_HISTORY_BASE, "PSE Direct"

    print("CRITICAL ERROR: Could not fetch stock prices from local or remote PSE sources.")
    return None, None, None


def fetch_all_local_prices(tickers=None):
    """Backwards-compatible wrapper returning (price_map, history_base)."""
    price_map, history_base, _ = fetch_live_quotes(tickers=tickers)
    return price_map, history_base


def _cache_universe_from_map(price_map: dict, source_label: str):
    items = [
        {
            "symbol": sym,
            "name": info.get("name") or sym,
            "price": info["price"],
            "change": info["change"],
        }
        for sym, info in sorted(price_map.items(), key=lambda kv: kv[0])
    ]
    with _UNIVERSE_LOCK:
        _UNIVERSE_CACHE["ts"] = time.time()
        _UNIVERSE_CACHE["symbols"] = items
        _UNIVERSE_CACHE["source"] = source_label


def fetch_pse_universe(force: bool = False):
    """Returns (sorted list of all PSE stocks from Phisix, source_label), cached for 10 min."""
    now = time.time()
    with _UNIVERSE_LOCK:
        if (
            not force
            and _UNIVERSE_CACHE["symbols"]
            and (now - _UNIVERSE_CACHE["ts"]) < UNIVERSE_CACHE_TTL_SECONDS
        ):
            return list(_UNIVERSE_CACHE["symbols"]), _UNIVERSE_CACHE["source"]

    price_map, _, source_label = fetch_live_quotes(tickers=None)
    if not price_map:
        with _UNIVERSE_LOCK:
            if _UNIVERSE_CACHE["symbols"]:
                return list(_UNIVERSE_CACHE["symbols"]), _UNIVERSE_CACHE["source"]
        return [], None

    with _UNIVERSE_LOCK:
        return list(_UNIVERSE_CACHE["symbols"]), source_label


def _fetch_historical_close(history_base: str, ticker: str, date_str: str):
    """Fetches a single ticker's closing price for YYYY-MM-DD from Phisix."""
    url = f"{history_base}/{ticker}.{date_str}.json"
    try:
        response = requests.get(url, timeout=6)
        if response.status_code == 200:
            data = response.json()
            stocks_list = data.get("stocks") or data.get("stock") or []
            if stocks_list:
                item = stocks_list[0]
                price_obj = item.get("price") or {}
                price = price_obj.get("amount") if isinstance(price_obj, dict) else None
                pct = item.get("percentChange")
                if pct is None:
                    pct = item.get("percent_change")
                if price is not None:
                    return ticker, float(price), (float(pct) if pct is not None else None)
    except Exception:
        pass
    return ticker, None, None


def _ensure_history_sheet(workbook):
    if "History" not in workbook.sheetnames:
        history_sheet = workbook.create_sheet("History")
        history_sheet.append(
            ["Date", "Company Name", "Ticker Symbol", "Last Traded price", "Percent Change"]
        )
        return history_sheet
    return workbook["History"]


def _index_history(history_sheet):
    logged_row_index = {}
    last_close_by_ticker = {}
    logged_dates = []
    for row in range(2, history_sheet.max_row + 1):
        hist_date = history_sheet.cell(row=row, column=1).value
        hist_ticker = history_sheet.cell(row=row, column=3).value
        hist_price = history_sheet.cell(row=row, column=4).value
        if hist_date and hist_ticker:
            d_str = format_cell_date(hist_date)
            t_str = str(hist_ticker).strip()
            logged_row_index[(d_str, t_str)] = row
            logged_dates.append(d_str)
            if hist_price is not None:
                try:
                    last_close_by_ticker[t_str] = float(hist_price)
                except (TypeError, ValueError):
                    pass
    return logged_row_index, last_close_by_ticker, logged_dates


def _backfill_missing_history(
    history_sheet,
    watchlist: list,
    logged_row_index: dict,
    last_close_by_ticker: dict,
    latest_logged_date_str: str,
    today_dt: datetime,
    history_base: str,
) -> int:
    """Backfills missed weekday trading sessions between latest_logged_date_str and today."""
    if not latest_logged_date_str or not history_base:
        return 0

    try:
        start_date = datetime.strptime(latest_logged_date_str, "%Y-%m-%d").date()
    except ValueError:
        return 0

    end_date = today_dt.date()
    if start_date >= end_date:
        return 0

    missing_dates = []
    cursor = start_date + timedelta(days=1)
    while cursor < end_date:
        if cursor.weekday() < 5:  # Mon-Fri
            missing_dates.append(cursor.strftime("%Y-%m-%d"))
        cursor += timedelta(days=1)

    if not missing_dates:
        return 0

    if len(missing_dates) > MAX_BACKFILL_WEEKDAYS:
        missing_dates = missing_dates[-MAX_BACKFILL_WEEKDAYS:]

    print(f"Backfilling {len(missing_dates)} missed session day(s): {missing_dates[0]} .. {missing_dates[-1]}")
    added = 0

    for date_str in missing_dates:
        tickers_needed = [
            (company_str, ticker_str)
            for _, company_str, ticker_str in watchlist
            if (date_str, ticker_str) not in logged_row_index
        ]
        if not tickers_needed:
            continue

        with ThreadPoolExecutor(max_workers=min(13, len(tickers_needed))) as executor:
            futures = [
                executor.submit(_fetch_historical_close, history_base, ticker_str, date_str)
                for _, ticker_str in tickers_needed
            ]
            day_results = {}
            for fut in futures:
                sym, price, pct = fut.result()
                if price is not None:
                    day_results[sym] = (price, pct)

        for company_str, ticker_str in tickers_needed:
            if ticker_str not in day_results:
                continue
            price, pct = day_results[ticker_str]
            prev_price = last_close_by_ticker.get(ticker_str)
            if pct is None:
                if prev_price and prev_price > 0:
                    pct = round(((price - prev_price) / prev_price) * 100.0, 2)
                else:
                    pct = 0.0

            history_sheet.append([date_str, company_str, ticker_str, price, pct])
            logged_row_index[(date_str, ticker_str)] = history_sheet.max_row
            last_close_by_ticker[ticker_str] = price
            added += 1

    if added:
        print(f"Backfilled {added} historical row(s) into History.")
    return added


def add_stock_to_workbook(
    file_path: str = FILE_PATH,
    symbol: str = "",
    company_name: str = "",
    backfill_days: int = 14,
) -> tuple[bool, str]:
    """Adds a PSE stock to RawData right after the last populated row and backfills recent History."""
    ticker_str = str(symbol or "").strip().upper()
    if not ticker_str or not re.match(r"^[A-Z0-9._-]+$", ticker_str):
        return False, "Please provide a valid PSE ticker symbol."

    try:
        workbook = openpyxl.load_workbook(file_path)
        raw_sheet = workbook["RawData"] if "RawData" in workbook.sheetnames else workbook.active

        # Scan existing RawData rows so we reject duplicates and avoid blank-row gaps
        last_populated_row = 1
        for row in range(2, raw_sheet.max_row + 1):
            val = raw_sheet.cell(row=row, column=3).value
            if val is not None and str(val).strip():
                existing = str(val).strip().upper()
                if existing == ticker_str:
                    return False, f"{ticker_str} is already on your watchlist."
                last_populated_row = row

        live_data, history_base, source_label = fetch_live_quotes(tickers=[ticker_str])
        if not live_data or ticker_str not in live_data:
            return False, f"Could not find live PSE quote for {ticker_str}."

        quote = live_data[ticker_str]
        price = quote["price"]
        pct_change = quote["change"]
        company_str = str(company_name or "").strip() or quote.get("name") or ticker_str

        now_dt = _now_pht()
        today_str = now_dt.strftime("%Y-%m-%d")

        target_row = last_populated_row + 1
        raw_sheet.cell(row=target_row, column=1, value=today_str)
        raw_sheet.cell(row=target_row, column=2, value=company_str)
        raw_sheet.cell(row=target_row, column=3, value=ticker_str)
        raw_sheet.cell(row=target_row, column=4, value=price)
        raw_sheet.cell(row=target_row, column=5, value=pct_change)

        history_sheet = _ensure_history_sheet(workbook)
        logged_row_index, last_close_by_ticker, _ = _index_history(history_sheet)

        # Collect past weekday dates strictly before today for backfill
        backfill_added = 0
        if history_base and backfill_days > 0:
            recent_weekdays = []
            cursor = now_dt.date() - timedelta(days=1)
            while len(recent_weekdays) < backfill_days:
                if cursor.weekday() < 5:
                    recent_weekdays.append(cursor.strftime("%Y-%m-%d"))
                cursor -= timedelta(days=1)
            recent_weekdays.reverse()

            dates_to_fetch = [
                d for d in recent_weekdays if (d, ticker_str) not in logged_row_index
            ]
            if dates_to_fetch:
                with ThreadPoolExecutor(max_workers=min(10, len(dates_to_fetch))) as executor:
                    futures = {
                        d: executor.submit(_fetch_historical_close, history_base, ticker_str, d)
                        for d in dates_to_fetch
                    }
                    fetched = {}
                    for d, fut in futures.items():
                        _, h_price, h_pct = fut.result()
                        if h_price is not None:
                            fetched[d] = (h_price, h_pct)

                prev_price = last_close_by_ticker.get(ticker_str)
                for d in dates_to_fetch:
                    if d not in fetched:
                        continue
                    h_price, h_pct = fetched[d]
                    if h_pct is None:
                        if prev_price and prev_price > 0:
                            h_pct = round(((h_price - prev_price) / prev_price) * 100.0, 2)
                        else:
                            h_pct = 0.0
                    history_sheet.append([d, company_str, ticker_str, h_price, h_pct])
                    logged_row_index[(d, ticker_str)] = history_sheet.max_row
                    prev_price = h_price
                    backfill_added += 1

        # Log or update today's row in History
        existing_today = logged_row_index.get((today_str, ticker_str))
        if existing_today is None:
            history_sheet.append([today_str, company_str, ticker_str, price, pct_change])
            backfill_added += 1
        else:
            history_sheet.cell(row=existing_today, column=4, value=price)
            history_sheet.cell(row=existing_today, column=5, value=pct_change)

        workbook.save(file_path)
        _record_sync_meta(source=source_label, error=None)
        return True, f"Added {ticker_str} ({company_str}) with {backfill_added} session(s)."

    except PermissionError:
        msg = "Workbook is open in Excel. Close test_data.xlsx and try again."
        _record_sync_meta(error=msg)
        return False, msg
    except Exception as exc:
        msg = f"Failed to add {ticker_str}: {exc}"
        _record_sync_meta(error=msg)
        return False, msg


def remove_stock_from_workbook(file_path: str = FILE_PATH, symbol: str = "") -> tuple[bool, str]:
    """Removes a ticker from RawData while keeping its past rows intact in History."""
    ticker_str = str(symbol or "").strip().upper()
    if not ticker_str:
        return False, "Missing ticker symbol to remove."

    try:
        workbook = openpyxl.load_workbook(file_path)
        raw_sheet = workbook["RawData"] if "RawData" in workbook.sheetnames else workbook.active

        target_row = None
        for row in range(2, raw_sheet.max_row + 1):
            val = raw_sheet.cell(row=row, column=3).value
            if val is not None and str(val).strip().upper() == ticker_str:
                target_row = row
                break

        if target_row is None:
            return False, f"{ticker_str} was not found on your watchlist."

        raw_sheet.delete_rows(target_row, 1)
        workbook.save(file_path)
        return True, f"Removed {ticker_str} from watchlist (History preserved)."

    except PermissionError:
        msg = "Workbook is open in Excel. Close test_data.xlsx and try again."
        _record_sync_meta(error=msg)
        return False, msg
    except Exception as exc:
        msg = f"Failed to remove {ticker_str}: {exc}"
        _record_sync_meta(error=msg)
        return False, msg


def update_workbook(file_path: str = FILE_PATH, backfill: bool = True) -> bool:
    """Pulls latest quotes from local/public PSE sources and updates RawData and History in Excel."""
    try:
        workbook = openpyxl.load_workbook(file_path)
        raw_sheet = workbook["RawData"] if "RawData" in workbook.sheetnames else workbook.active

        # Read watchlist from RawData first so we know which tickers to fetch if fallback is needed
        watchlist = []
        for row in range(2, raw_sheet.max_row + 1):
            company_name = raw_sheet.cell(row=row, column=2).value
            cell_value = raw_sheet.cell(row=row, column=3).value
            if cell_value:
                ticker_str = str(cell_value).strip()
                company_str = str(company_name).strip() if company_name else ticker_str
                watchlist.append((row, company_str, ticker_str))

        tickers = [ticker_str for _, _, ticker_str in watchlist]
        print("Fetching latest PSE market quotes...")
        live_data, history_base, source_label = fetch_live_quotes(tickers=tickers)

        if not live_data:
            _record_sync_meta(error="Could not reach local or public PSE market feeds.")
            return False

        history_sheet = _ensure_history_sheet(workbook)

        print("Workbook loaded. Updating RawData and checking History...\n")
        now_dt = _now_pht()
        today_str = now_dt.strftime("%Y-%m-%d")

        logged_row_index, last_close_by_ticker, logged_dates = _index_history(history_sheet)

        # Backfill any missed weekdays since the last logged date in History
        if backfill and logged_dates:
            latest_logged_date_str = max(logged_dates)
            _backfill_missing_history(
                history_sheet=history_sheet,
                watchlist=watchlist,
                logged_row_index=logged_row_index,
                last_close_by_ticker=last_close_by_ticker,
                latest_logged_date_str=latest_logged_date_str,
                today_dt=now_dt,
                history_base=history_base,
            )

        # Process the watchlist for today's live snapshot
        for row, company_str, ticker_str in watchlist:
            if ticker_str in live_data:
                stock_info = live_data[ticker_str]
                price = stock_info["price"]
                pct_change = stock_info["change"]

                # ACTION A: Always overwrite the daily snapshot in RawData
                raw_sheet.cell(row=row, column=1, value=today_str)
                raw_sheet.cell(row=row, column=4, value=price)
                raw_sheet.cell(row=row, column=5, value=pct_change)

                # ACTION B: Append to History if not logged today, or update today's row in place
                existing_row = logged_row_index.get((today_str, ticker_str))
                if existing_row is None:
                    history_sheet.append([today_str, company_str, ticker_str, price, pct_change])
                    logged_row_index[(today_str, ticker_str)] = history_sheet.max_row
                    print(f"Logged {ticker_str}: {price:.2f} PHP (New Trading Day)")
                else:
                    history_sheet.cell(row=existing_row, column=4, value=price)
                    history_sheet.cell(row=existing_row, column=5, value=pct_change)
                    print(f"Updated {ticker_str}: {price:.2f} PHP (Refreshed {today_str})")
            else:
                print(f"Skipped {ticker_str}: Not found in market feed.")

        workbook.save(file_path)
        _record_sync_meta(source=source_label, error=None)
        print("\nWorkbook updated and saved successfully!")
        return True

    except PermissionError:
        msg = f"Warning: '{file_path}' is open in Excel. Close it and try again."
        print(msg)
        _record_sync_meta(error="Workbook is open in Excel. Close test_data.xlsx and try again.")
        return False
    except Exception as e:
        print(f"An unexpected error occurred in Excel processing: {e}")
        _record_sync_meta(error=f"Excel sync failed: {e}")
        return False


if __name__ == "__main__":
    update_workbook()
