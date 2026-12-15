import os
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urljoin

import pandas as pd
from bs4 import BeautifulSoup
from curl_cffi import requests as cffi_requests

HOME_URL = "https://market.sec.or.th/public/idisc/th/r59"
BASE_URL = "https://market.sec.or.th/public/idisc/th/Viewmore/r59-2"
OUTPUT_FILE = "data/sec_r59.csv"

TEXT_COLS = [
    "company", "symbol", "executive", "relationship",
    "security_type", "transaction_date", "method",
    "remark_text", "remark_url",
]
NUM_COLS = ["volume", "price", "value"]


def get_session() -> cffi_requests.Session:
    session = cffi_requests.Session(impersonate="chrome")
    session.headers.update({
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "th-TH,th;q=0.9,en-US;q=0.8,en;q=0.7",
        "Referer": HOME_URL,
        "Upgrade-Insecure-Requests": "1",
    })
    # แวะหน้าหลักเพื่อรับ Cookie ก่อน
    try:
        warm = session.get(HOME_URL, timeout=30)
        print(f"Warm-up {HOME_URL} -> HTTP {warm.status_code}")
    except Exception as e:
        print(f"Warm-up warning: {e}")
    return session


def extract_symbol(company_name: str) -> str:
    match = re.search(r"\(([^()]+)\)\s*$", company_name)
    return match.group(1).strip() if match else ""


def parse_number(value: str):
    cleaned = value.replace(",", "").strip()
    try:
        return float(cleaned)
    except ValueError:
        return None


def parse_thai_date(date_str: str) -> str:
    try:
        d, m, y = date_str.strip().split("/")
        year_ce = int(y) - 543 if int(y) > 2400 else int(y)
        return f"{year_ce:04d}-{int(m):02d}-{int(d):02d}"
    except Exception:
        return date_str.strip()


def generate_date_chunks(start_date: date, end_date: date, chunk_days: int = 60):
    curr = start_date
    while curr <= end_date:
        chunk_end = min(curr + timedelta(days=chunk_days - 1), end_date)
        yield curr.strftime("%Y%m%d"), chunk_end.strftime("%Y%m%d")
        curr = chunk_end + timedelta(days=1)


def fetch_chunk(session: cffi_requests.Session, date_from: str, date_to: str, date_type: str = "1") -> list[dict]:
    params = {
        "DateType": date_type,
        "DateFrom": date_from,
        "DateTo": date_to,
    }
    resp = session.get(BASE_URL, params=params, timeout=45)

    if resp.status_code != 200:
        server_hdr = resp.headers.get("server", "unknown")
        snippet = " ".join(resp.text[:300].split())
        raise RuntimeError(
            f"HTTP {resp.status_code} (server={server_hdr}) | body={snippet}"
        )

    soup = BeautifulSoup(resp.text, "lxml")
    records = []

    for table in soup.find_all("table"):
        for tr in table.find_all("tr"):
            tds = tr.find_all("td")
            if len(tds) < 9:
                continue

            cols = [" ".join(td.get_text().split()) for td in tds[:9]]
            link_tag = tds[8].find("a", href=True)
            remark_url = urljoin(BASE_URL, link_tag["href"]) if link_tag else ""

            vol = parse_number(cols[5])
            price = parse_number(cols[6])
            val = round(vol * price, 2) if (vol is not None and price is not None) else None

            records.append({
                "company": cols[0],
                "symbol": extract_symbol(cols[0]),
                "executive": cols[1],
                "relationship": cols[2],
                "security_type": cols[3],
                "transaction_date": parse_thai_date(cols[4]),
                "volume": vol,
                "price": price,
                "value": val,
                "method": cols[7],
                "remark_text": cols[8],
                "remark_url": remark_url,
            })

    return records


def normalize_df(df: pd.DataFrame) -> pd.DataFrame:
    for col in TEXT_COLS:
        if col not in df.columns:
            df[col] = ""
        df[col] = df[col].fillna("").astype(str).str.strip()

    for col in NUM_COLS:
        if col not in df.columns:
            df[col] = None
        df[col] = pd.to_numeric(df[col], errors="coerce")

    return df[TEXT_COLS + NUM_COLS]


def main():
    bkk_tz = timezone(timedelta(hours=7))
    today = datetime.now(bkk_tz).date()

    lookback_days = int(os.getenv("LOOKBACK_DAYS", "1000"))
    incremental_days = int(os.getenv("INCREMENTAL_DAYS", "14"))
    chunk_days = int(os.getenv("CHUNK_DAYS", "60"))
    date_type = os.getenv("DATE_TYPE", "1")
    force_full = os.getenv("FORCE_FULL_REFRESH", "false").lower() == "true"
    keep_rolling_window = os.getenv("KEEP_ROLLING_WINDOW", "false").lower() == "true"

    file_exists = os.path.exists(OUTPUT_FILE)

    if not file_exists or force_full:
        start_date = today - timedelta(days=lookback_days)
        mode = f"FULL BACKFILL ({lookback_days} days)"
    else:
        start_date = today - timedelta(days=incremental_days)
        mode = f"INCREMENTAL ({incremental_days} days)"

    chunks = list(generate_date_chunks(start_date, today, chunk_days))
    print(f"Mode: {mode} | DateType={date_type} | {start_date} -> {today} ({len(chunks)} chunks)")

    session = get_session()
    all_records = []
    consecutive_errors = 0

    for idx, (c_from, c_to) in enumerate(chunks, start=1):
        try:
            rows = fetch_chunk(session, c_from, c_to, date_type)
            all_records.extend(rows)
            consecutive_errors = 0
            print(f"[{idx}/{len(chunks)}] {c_from} -> {c_to}: {len(rows)} rows")
        except Exception as e:
            consecutive_errors += 1
            print(f"[{idx}/{len(chunks)}] ERROR {c_from} -> {c_to}: {e}")
            if consecutive_errors >= 2:
                print("Aborting early due to repeated HTTP errors.")
                sys.exit(1)

        if idx < len(chunks):
            time.sleep(1.5)

    df_new = normalize_df(pd.DataFrame(all_records)) if all_records else pd.DataFrame(columns=TEXT_COLS + NUM_COLS)
    print(f"Total newly fetched rows: {len(df_new)}")

    if df_new.empty and not file_exists:
        print("No data fetched on initial run. Failing job.")
        sys.exit(1)

    if file_exists and not force_full:
        df_old = normalize_df(pd.read_csv(OUTPUT_FILE, encoding="utf-8-sig", dtype=str))
        df_all = pd.concat([df_old, df_new], ignore_index=True)
    else:
        df_all = df_new

    df_all = df_all.drop_duplicates(
        subset=[
            "company", "executive", "relationship", "security_type",
            "transaction_date", "volume", "price", "method", "remark_url",
        ],
        keep="last",
    )

    if keep_rolling_window:
        cutoff_date = (today - timedelta(days=lookback_days)).strftime("%Y-%m-%d")
        df_all = df_all[df_all["transaction_date"] >= cutoff_date]

    df_all = df_all.sort_values(
        by=["transaction_date", "symbol", "executive"],
        ascending=[False, True, True],
    ).reset_index(drop=True)

    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)
    df_all.to_csv(OUTPUT_FILE, index=False, encoding="utf-8-sig")
    print(f"Saved {len(df_all)} total rows to {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
