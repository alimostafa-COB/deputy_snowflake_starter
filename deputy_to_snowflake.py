#!/usr/bin/env python3
"""
Deputy -> Snowflake ETL (REPORT version, append-only)
- OAuth2: authorize & code exchange via https://once.deputy.com (Redirect: http://127.0.0.1:9091)
- Refresh: via your own instance https://<subdomain>.<region>.deputy.com/oauth/access_token
- Pulls Timesheets incrementally by Modified >= <watermark>
- Flattens JSON to match TIMESHEETS_REPORT
- Loads rows (append-only) into Snowflake using write_pandas
- Persists a watermark in .state/timesheet_watermark.json

USAGE
-----
1) pip install -r requirements.txt
2) Fill .env (Deputy + Snowflake)
3) First run to authorize & get refresh token:
     python deputy_to_snowflake.py --since 2025-01-01
   Copy printed refresh token into .env (DEPUTY_REFRESH_TOKEN=...)
4) Next runs can omit --since (uses saved watermark)
"""

import os
import sys
import json
import time
import urllib.parse
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
import threading
import webbrowser

import requests
import pandas as pd
from dotenv import load_dotenv

import snowflake.connector as sf
from snowflake.connector.pandas_tools import write_pandas

# ---------------------------
# Config & helpers
# ---------------------------
load_dotenv()

DEPUTY_SUBDOMAIN      = os.getenv("DEPUTY_SUBDOMAIN", "").strip()
DEPUTY_REGION         = os.getenv("DEPUTY_REGION", "deputy.com").strip()
DEPUTY_CLIENT_ID      = os.getenv("DEPUTY_CLIENT_ID", "").strip()
DEPUTY_CLIENT_SECRET  = os.getenv("DEPUTY_CLIENT_SECRET", "").strip()
DEPUTY_REDIRECT_URI   = os.getenv("DEPUTY_REDIRECT_URI", "http://localhost:9091").strip()
DEPUTY_REFRESH_TOKEN  = os.getenv("DEPUTY_REFRESH_TOKEN", "").strip()

SNOWFLAKE_ACCOUNT     = os.getenv("SNOWFLAKE_ACCOUNT", "").strip()
SNOWFLAKE_USER        = os.getenv("SNOWFLAKE_USER", "").strip()
SNOWFLAKE_PASSWORD    = os.getenv("SNOWFLAKE_PASSWORD", "").strip()
SNOWFLAKE_ROLE        = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN").strip()
SNOWFLAKE_WAREHOUSE   = os.getenv("SNOWFLAKE_WAREHOUSE", "WH_ETL").strip()
SNOWFLAKE_DATABASE    = os.getenv("SNOWFLAKE_DATABASE", "DEPUTY_DB").strip()
SNOWFLAKE_SCHEMA      = os.getenv("SNOWFLAKE_SCHEMA", "RAW").strip()
SNOWFLAKE_TABLE_TIMESHEETS = os.getenv("SNOWFLAKE_TABLE_TIMESHEETS", "TIMESHEETS_REPORT").strip()

required = {
    "DEPUTY_SUBDOMAIN": DEPUTY_SUBDOMAIN,
    "DEPUTY_CLIENT_ID": DEPUTY_CLIENT_ID,
    "DEPUTY_CLIENT_SECRET": DEPUTY_CLIENT_SECRET,
    "DEPUTY_REDIRECT_URI": DEPUTY_REDIRECT_URI,
    "SNOWFLAKE_ACCOUNT": SNOWFLAKE_ACCOUNT,
    "SNOWFLAKE_USER": SNOWFLAKE_USER,
    "SNOWFLAKE_PASSWORD": SNOWFLAKE_PASSWORD,
}
missing = [k for k, v in required.items() if not v]
if missing:
    raise RuntimeError(f"Missing in .env: {', '.join(missing)}")

DEPUTY_HOST = f"https://{DEPUTY_SUBDOMAIN}.{DEPUTY_REGION}"
API_BASE    = f"{DEPUTY_HOST}/api/v1"

#OAuth endpoints per Deputy docs:
AUTH_URL            = "https://once.deputy.com/my/oauth/login"          # open browser here
TOKEN_URL_CODE_EXCH = "https://once.deputy.com/my/oauth/access_token"   # exchange code → tokens
TOKEN_URL_REFRESH   = f"{DEPUTY_HOST}/oauth/access_token"               # refresh on your instance

STATE_DIR = ".state"
os.makedirs(STATE_DIR, exist_ok=True)
WATERMARK_FILE = os.path.join(STATE_DIR, "timesheet_watermark.json")

print("Deputy host  ->", DEPUTY_HOST)
print("Snowflake tbl->", f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{SNOWFLAKE_TABLE_TIMESHEETS}")

# ---------------------------
# OAuth helpers
# ---------------------------
def oauth_authorize_flow():
    """
    Starts a lightweight local HTTP server to capture ?code= from OAuth redirect.
    Opens the browser for consent automatically; returns authorization code.
    """
    auth_code_container = {"code": None}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            if "code" in qs:
                auth_code_container["code"] = qs["code"][0]
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(b"<h1>Deputy Auth received. You can close this window.</h1>")
            else:
                self.send_response(400)
                self.end_headers()

        def log_message(self, *args, **kwargs):
            return  # silence default logging

    # Extract port from redirect URI
    parsed = urllib.parse.urlparse(DEPUTY_REDIRECT_URI)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 9091
    server = HTTPServer((host, port), Handler)

    def run_server():
        server.handle_request()  # single request, then stop

    t = threading.Thread(target=run_server, daemon=True)
    t.start()

    # Scope per Deputy docs for long-lived refresh token
    params = {
        "client_id": DEPUTY_CLIENT_ID,
        "redirect_uri": DEPUTY_REDIRECT_URI,
        "response_type": "code",
        "scope": "longlife_refresh_token",
    }
    url = f"{AUTH_URL}?{urllib.parse.urlencode(params)}"
    print(f"Opening browser for Deputy consent:\n{url}\n")
    webbrowser.open(url)

    # Wait for code
    for _ in range(600):
        if auth_code_container["code"]:
            break
        time.sleep(1)

    server.server_close()

    if not auth_code_container["code"]:
        raise RuntimeError(
            "Did not receive authorization code in time. "
            "Make sure OAuth client's Redirect URI exactly matches .env."
        )
    return auth_code_container["code"]



def exchange_code_for_tokens(code: str):
    data = {
        "client_id": DEPUTY_CLIENT_ID,
        "client_secret": DEPUTY_CLIENT_SECRET,
        "redirect_uri": DEPUTY_REDIRECT_URI,
        "grant_type": "authorization_code",
        "code": code,
        "scope": "longlife_refresh_token",
    }
    r = requests.post(TOKEN_URL_CODE_EXCH, data=data, timeout=30)  # Once
    r.raise_for_status()
    return r.json()


def refresh_access_token(refresh_token: str):
    data = {
        "client_id": DEPUTY_CLIENT_ID,
        "client_secret": DEPUTY_CLIENT_SECRET,
        "redirect_uri": DEPUTY_REDIRECT_URI,
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
        "scope": "longlife_refresh_token",
    }
    r = requests.post(TOKEN_URL_REFRESH, data=data, timeout=30)  # your instance
    r.raise_for_status()
    return r.json()


def get_access_token():
    global DEPUTY_REFRESH_TOKEN
    if DEPUTY_REFRESH_TOKEN:
        try:
            tokens = refresh_access_token(DEPUTY_REFRESH_TOKEN)
            DEPUTY_REFRESH_TOKEN = tokens.get("refresh_token", DEPUTY_REFRESH_TOKEN)
            return tokens["access_token"]
        except Exception as e:
            print("Refresh token failed, falling back to full auth:", e)

    if not (DEPUTY_CLIENT_ID and DEPUTY_CLIENT_SECRET):
        raise RuntimeError("Missing CLIENT_ID/CLIENT_SECRET for OAuth flow.")

    code = oauth_authorize_flow()
    tokens = exchange_code_for_tokens(code)
    DEPUTY_REFRESH_TOKEN = tokens.get("refresh_token", "")

    if DEPUTY_REFRESH_TOKEN:
        print("\n== SAVE THIS REFRESH TOKEN IN YOUR .env ==")
        print("DEPUTY_REFRESH_TOKEN=", DEPUTY_REFRESH_TOKEN, "\n")
    return tokens["access_token"]

# ---------------------------
# Deputy API calls
# ---------------------------
def deputy_request(method, path, token, json_body=None):
    url = f"{API_BASE}/{path.lstrip('/')}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    r = requests.request(method, url, headers=headers, json=json_body, timeout=60)
    if r.status_code == 401:
        raise RuntimeError("Unauthorized (401). Check token/permissions.")
    r.raise_for_status()
    return r.json()

def search_timesheets(token, modified_gte_iso=None, limit=500, offset=0):
    """
    Uses /search/Timesheet to fetch timesheets updated since a datetime (UTC ISO).
    """
    body = {"query": {}}
    if modified_gte_iso:
        # field name differs across tenants; Modified or ModifiedAt are common
        body["query"]["Modified"] = {"gte": modified_gte_iso}

    body["limit"]  = limit
    body["offset"] = offset
    return deputy_request("POST", "/search/Timesheet", token, json_body=body)

# ---------------------------
# Flatten helpers
# ---------------------------
def flatten_timesheet_row(row: dict) -> dict:
    employee = row.get("Employee")
    loc  = row.get("Location") or row.get("OperationalUnit") or {}
    area = row.get("Area") or row.get("OperationalUnit") or {}

    start = row.get("StartTime") or row.get("StartDateTimeUTC") or row.get("StartUtc")
    end   = row.get("EndTime")   or row.get("EndDateTimeUTC")   or row.get("EndUtc")

    ts_date, start_time, end_time, total_hours = None, None, None, None
    try:
        if start:
            sdt = pd.to_datetime(start, utc=True)
            ts_date = sdt.date()
            start_time = sdt.time()
    except Exception:
        pass
    try:
        if end:
            edt = pd.to_datetime(end, utc=True)
            end_time = edt.time()
    except Exception:
        pass
    try:
        total_seconds = (
            row.get("TotalTime") or row.get("TotalTimeInSeconds") or row.get("TotalTimeSeconds")
        )
        if total_seconds is not None:
            total_hours = round(float(total_seconds) / 3600.0, 2)
    except Exception:
        pass

    created  = row.get("Created")  or row.get("CreatedAt")  or row.get("CreatedUtc")
    modified = row.get("Modified") or row.get("ModifiedAt") or row.get("ModifiedUtc")

    return {
        # columns of TIMESHEETS_REPORT
        "PAYROLL_ID":   row.get("PayrollId") or row.get("PayrollID") or row.get("Payroll"),
        "DISPLAY_NAME": (employee or {}).get("DisplayName") if isinstance(employee, dict) else None,
        "TIMESHEET_DATE": ts_date,
        "START_TIME": start_time,
        "END_TIME": end_time,
        "TOTAL_HOURS": total_hours,
        "AREA_NAME": (area or {}).get("Name") if isinstance(area, dict) else None,
        "LOCATION_NAME": (loc or {}).get("Name") if isinstance(loc, dict) else None,
        "DISCARDED": row.get("Discarded"),
        "IS_LEAVE": row.get("IsLeave") or row.get("Is Leave"),
        "TIME_APPROVED": row.get("TimeApproved") or row.get("ApprovedAt"),
        "FIRST_NAME": (employee or {}).get("FirstName") if isinstance(employee, dict) else None,
        "LAST_NAME":  (employee or {}).get("LastName")  if isinstance(employee, dict) else None,
        "EMAIL":      (employee or {}).get("Email")      if isinstance(employee, dict) else None,
        "SOURCE_RAW": row,

        # internal — used for watermark (not necessarily in table)
        "START_UTC": start,
        "END_UTC": end,
        "CREATED_UTC": created,
        "MODIFIED_UTC": modified,
    }

def rows_to_dataframe(rows):
    flat = [flatten_timesheet_row(r) for r in rows]
    df = pd.DataFrame(flat)
    for col in ["START_UTC", "END_UTC", "CREATED_UTC", "MODIFIED_UTC"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce", utc=True)
    return df

# ---------------------------
# Snowflake helpers
# ---------------------------
def get_sf_connection():
    return sf.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        role=SNOWFLAKE_ROLE,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
    )

def ensure_table(conn):
    # You already created the target table.
    return

def upsert_timesheets(conn, df: pd.DataFrame):
    """
    Append-only load into TIMESHEETS_REPORT.
    Will reindex DataFrame columns to match the target table exactly.
    """
    if df.empty:
        print("No rows to load.")
        return 0

    target = f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{SNOWFLAKE_TABLE_TIMESHEETS}"
    with conn.cursor() as cur:
        cur.execute(f"DESC TABLE {target}")
        table_cols = [r[0] for r in cur.fetchall()]

    df = df.reindex(columns=table_cols, fill_value=pd.NA)

    success, nchunks, nrows, _ = write_pandas(
        conn,
        df,
        table_name=SNOWFLAKE_TABLE_TIMESHEETS,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
        quote_identifiers=False,
    )
    print(f"Inserted {nrows} rows into {target} (success={success}, chunks={nchunks})")
    return nrows

# ---------------------------
# Watermark helpers
# ---------------------------
def load_watermark():
    if not os.path.exists(WATERMARK_FILE):
        return None
    try:
        with open(WATERMARK_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data.get("modified_gte_iso")
    except Exception:
        return None

def save_watermark(modified_gte_iso: str):
    with open(WATERMARK_FILE, "w", encoding="utf-8") as f:
        json.dump({"modified_gte_iso": modified_gte_iso}, f, ensure_ascii=False, indent=2)

# ---------------------------
# Main ETL
# ---------------------------
def run_etl(modified_since_iso: str | None):
    token = get_access_token()
    print("Obtained access token.")

    all_rows = []
    limit = 500
    offset = 0
    while True:
        payload = search_timesheets(token, modified_gte_iso=modified_since_iso, limit=limit, offset=offset)
        rows = payload if isinstance(payload, list) else payload.get("data") or payload.get("Results") or []
        all_rows.extend(rows)
        print(f"Fetched batch offset={offset}, got {len(rows)} rows")
        if len(rows) < limit:
            break
        offset += limit

    print(f"Total timesheets fetched: {len(all_rows)}")
    df = rows_to_dataframe(all_rows)

    if df.empty:
        print("No new/updated timesheets.")
        return 0

    conn = get_sf_connection()
    try:
        ensure_table(conn)
        n = upsert_timesheets(conn, df)
    finally:
        conn.close()

    if "MODIFIED_UTC" in df.columns and not df["MODIFIED_UTC"].isna().all():
        new_wm = df["MODIFIED_UTC"].max().astimezone(timezone.utc).isoformat()
        save_watermark(new_wm)
        print("Saved new watermark:", new_wm)

    return n

if __name__ == "__main__":
    since_arg = None
    if "--since" in sys.argv:
        try:
            idx = sys.argv.index("--since")
            since_arg = sys.argv[idx + 1]
        except Exception:
            print("Usage: python deputy_to_snowflake.py --since 2024-01-01T00:00:00Z")
            sys.exit(1)

    if not since_arg:
        since_arg = load_watermark()
        if not since_arg:
            since_arg = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
            print("No watermark found; defaulting to last 30 days:", since_arg)

    inserted = run_etl(since_arg)
    print(f"Done. Inserted {inserted} rows into Snowflake.")
