#!/usr/bin/env python3
"""
Swiggy QR (SFTP) -> SquadStack campaign 5352 lead sync.

Same flow as swiggy_lead_sync.py (reservation): read CSVs from SFTP, skip
leads already pushed, push the rest in parallel, archive every lead in the
private repo, post to Slack. Separate file so the two never affect each other.

Modes (env MODE):
  check  read SFTP and report columns / counts only. Pushes nothing.
  live   push new leads.

PUBLIC LOGS: never log names, phone numbers, lead ids or row values here.
"""

import csv
import hashlib
import io
import json
import logging
import os
import re
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import paramiko
import requests

IST = ZoneInfo("Asia/Kolkata")

# ---------------------------------------------------------------- CONFIG ---
SFTP_HOST = "s-1c7faf60c90c42689.server.transfer.ap-south-1.amazonaws.com"
SFTP_USERNAME = "sftp-squadstack"
SFTP_KEY_PATH = os.environ.get("SFTP_PRIVATE_KEY_PATH", "swiggy_qr_sftp_key.pem")
SFTP_REMOTE_PATH = "/analytics.public.dm_agent_calling_test"

# .../api/v1/integrations/<REF>/lead-upserted - <REF> comes from the
# integrations team once campaign 5352 has an inbound integration.
API_ENDPOINT = os.environ.get("QR_API_ENDPOINT", "").strip()
API_TOKEN = os.environ.get("SQUADSTACK_QR_API_TOKEN", "").strip()
SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "").strip()

MODE = os.environ.get("MODE", "check").strip().lower()
RUN_SLOT = os.environ.get("RUN_SLOT", "").strip().lower()  # first | followup | retry | ""
PUSH_WORKERS = 8
FLUSH_EVERY = 100
# Files older than this are ignored, so go-live (or a long outage) never
# dials people about an old restaurant visit.
MAX_FILE_AGE_HOURS = 24

WORK_DIR = Path("./swiggy_qr_sync_data")
ARCHIVE_DIR = Path("./qr_leads_archive")
FAILED_FILE = ARCHIVE_DIR / "failed_leads.csv"
SUMMARY_FILE = ARCHIVE_DIR / "daily_counts.csv"
HOUR_STATE_FILE = ARCHIVE_DIR / "hour_state.json"

# Campaign field -> accepted CSV column names (case, spaces and underscores
# are ignored). If Swiggy uses another name, add it here.
COLUMNS = {
    "phone_number": ["PHONE", "PHONE_NUMBER", "MOBILE", "MOBILE_NUMBER", "CUSTOMER_PHONE"],
    "name": ["NAME", "USER_NAME", "CUSTOMER_NAME", "LEAD_NAME"],
    "restaurant_visited": ["RESTAURANT_VISITED", "RESTAURANT_NAME", "RESTAURANT"],
    "booking_date": ["BOOKING_DATE", "DINING_DATE", "VISIT_DATE", "SCAN_DATE"],
    "booking_time": ["BOOKING_TIME", "DINING_TIME", "VISIT_TIME", "SCAN_TIME"],
    "offer_missed": ["OFFER_MISSED", "OFFER_APPLICABLE", "OFFER_NAME", "OFFER"],
    "savings_missed": ["SAVINGS_MISSED", "TOTAL_SAVINGS_MISSED", "TOTAL_SAVINGS", "SAVINGS"],
    "dinecash_missed": ["DINECASH_MISSED", "DINECASH_EARNINGS", "DINECASH_EARNINGS_POSSIBLE", "DINECASH"],
    "nearby_restaurants": ["NEARBY_RESTAURANTS", "NEARBY_RESTAURANT"],
}
DATETIME_COLUMNS = ["BOOKING_DATETIME", "DINING_DATETIME", "VISIT_DATETIME", "SCAN_DATETIME",
                    "DATE_TIME_OF_DINING", "SCAN_TIMESTAMP"]
ID_COLUMNS = ["LEAD_ID", "SCAN_ID", "BOOKING_ORDER_ID", "ORDER_ID"]

# Mandatory on campaign 5352. The API only queues a lead (HTTP 202), so one
# with a blank mandatory field could vanish silently - it is held back and
# reported instead.
MANDATORY = ["phone_number", "restaurant_visited", "booking_date", "booking_time", "offer_missed",
             "savings_missed", "dinecash_missed", "nearby_restaurants"]
PAYLOAD_COLUMNS = ["lead_id", "phone_number", "contact_name", "lead_name", "restaurant_visited",
                   "booking_date", "booking_time", "nearby_restaurants", "savings_missed",
                   "dinecash_missed", "offer_missed"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
                    stream=sys.stdout)
logging.getLogger("paramiko").setLevel(logging.WARNING)
log = logging.getLogger("swiggy_qr_lead_sync")


def now_ist() -> datetime:
    return datetime.now(IST)


# ------------------------------------------------------------------ SFTP ---
def load_private_key():
    """RSA or ECDSA only. Ed25519 keys are not allowed by company policy."""
    for key_class in (paramiko.ECDSAKey, paramiko.RSAKey):
        try:
            return key_class.from_private_key_file(SFTP_KEY_PATH)
        except paramiko.PasswordRequiredException:
            raise
        except (paramiko.SSHException, ValueError):
            continue
    raise RuntimeError("SFTP_QR_PRIVATE_KEY is not a usable ECDSA or RSA key "
                       "(Ed25519 keys are not allowed - generate a new ECDSA key).")


def fetch_files() -> tuple:
    """Returns ([(filename, mtime_ist, rows)], number of files ignored as too old)."""
    key = load_private_key()
    transport = paramiko.Transport((SFTP_HOST, 22))
    try:
        transport.connect(username=SFTP_USERNAME, pkey=key)
        log.info("SFTP connected, key exchange: %s",
                 getattr(getattr(transport, "kex_engine", None), "name", "unknown"))
        sftp = paramiko.SFTPClient.from_transport(transport)
        entries = [e for e in sftp.listdir_attr(SFTP_REMOTE_PATH) if e.filename.lower().endswith(".csv")]
        entries = [e for e in entries if e.filename.startswith("part-")] or entries
        if not entries:
            raise FileNotFoundError(f"No CSV file in {SFTP_REMOTE_PATH}")

        cutoff = time.time() - MAX_FILE_AGE_HOURS * 3600
        files, too_old = [], 0
        for entry in sorted(entries, key=lambda e: e.filename):
            if (entry.st_mtime or 0) < cutoff:
                too_old += 1
                if MODE != "check":
                    continue
            with sftp.open(f"{SFTP_REMOTE_PATH}/{entry.filename}", "r") as fh:
                text = fh.read().decode("utf-8-sig")
            rows = list(csv.DictReader(io.StringIO(text)))
            files.append((entry.filename, datetime.fromtimestamp(entry.st_mtime or 0, IST), rows))
        return files, too_old
    finally:
        transport.close()


# --------------------------------------------------------------- MAPPING ---
def canon(column) -> str:
    return re.sub(r"[^A-Z0-9]", "", (column or "").upper())


def find_column(headers, names):
    by_canon = {canon(h): h for h in headers if h}
    return next((by_canon[canon(n)] for n in names if canon(n) in by_canon), None)


def map_columns(headers) -> dict:
    # No header row = the "headers" are a customer's data: never log them.
    if any(re.search(r"\d{10}", h or "") for h in headers):
        raise RuntimeError("The CSV has no header row (first row is customer data). Ask Swiggy to add one.")
    mapping = {field: find_column(headers, names) for field, names in COLUMNS.items()}
    mapping["datetime"] = find_column(headers, DATETIME_COLUMNS)
    mapping["id"] = find_column(headers, ID_COLUMNS)
    return mapping


def unmapped_fields(mapping) -> list:
    return [f for f in MANDATORY if not mapping[f]
            and not (f in ("booking_date", "booking_time") and mapping["datetime"])]


def extract_first_name(full_name: str) -> str:
    words = (full_name or "").split()
    titles = {"mr", "dr", "ms", "mrs", "miss"}
    if len(words) > 1 and words[0].lower().rstrip(".") in titles:
        return words[1]
    return words[0] if words else ""


def build_payload(row: dict, mapping: dict) -> dict:
    def get(field):
        column = mapping.get(field)
        return (row.get(column) or "").strip() if column else ""

    date, clock = get("booking_date"), get("booking_time")
    parts = re.split(r"[ T]", get("datetime"), maxsplit=1)
    date = date or parts[0]
    clock = clock or (parts[1].split(".")[0] if len(parts) > 1 else "")

    first_name = extract_first_name(get("name"))
    payload = {f: get(f) for f in ("phone_number", "restaurant_visited", "nearby_restaurants",
                                   "savings_missed", "dinecash_missed", "offer_missed")}
    payload.update(booking_date=date, booking_time=clock, contact_name=first_name, lead_name=first_name)
    # No id column in the file: build a stable one, so re-reading the same
    # row never creates a second lead.
    payload["lead_id"] = get("id") or "QR-" + hashlib.sha256("|".join(
        [payload["phone_number"], payload["restaurant_visited"].lower(), date, clock]).encode()).hexdigest()[:24]
    return payload


# --------------------------------------------------------------- ARCHIVE ---
def append_rows(path: Path, columns: list, rows: list):
    if not rows:
        return
    is_new = not path.exists()
    with open(path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        if is_new:
            writer.writeheader()
        writer.writerows(rows)


def load_archive_ids() -> tuple:
    """(ids already pushed, ids that failed and were never pushed)"""
    pushed, failed = set(), set()
    for path in ARCHIVE_DIR.glob("????-??-??.csv"):
        with open(path, newline="") as f:
            for row in csv.DictReader(f):
                (pushed if row["status"] == "pushed" else failed).add(row["lead_id"])
    return pushed, failed - pushed


def update_daily_counts(pushed: int, failed: int) -> int:
    """Adds this run to today's totals and returns today's pushed total."""
    today, rows = now_ist().strftime("%Y-%m-%d"), {}
    if SUMMARY_FILE.exists():
        with open(SUMMARY_FILE, newline="") as f:
            rows = {r["date"]: r for r in csv.DictReader(f)}
    row = rows.setdefault(today, {"date": today, "pushed": 0, "failed": 0})
    row["pushed"], row["failed"] = int(row["pushed"]) + pushed, int(row["failed"]) + failed
    with open(SUMMARY_FILE, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["date", "pushed", "failed"])
        writer.writeheader()
        writer.writerows(rows[d] for d in sorted(rows))
    return row["pushed"]


def load_hour_state() -> dict:
    """:45, :50 and :55 runs of one hour share a batch (same rule as reservation)."""
    batch = (now_ist() - timedelta(minutes=30)).strftime("%Y-%m-%d %H")
    try:
        state = json.loads(HOUR_STATE_FILE.read_text())
    except (OSError, ValueError):
        state = {}
    if state.get("batch") != batch:
        state = {"batch": batch, "new_leads": 0, "quiet_notified": False, "retry_ids": []}
    return state


# ------------------------------------------------------------------ PUSH ---
def is_transient(error: str) -> bool:
    return error.startswith(("Request error", "HTTP 5", "HTTP 429"))


def push_lead(payload: dict, session: requests.Session) -> str:
    """Returns '' on success, else the error."""
    try:
        for attempt in range(3):
            resp = session.post(API_ENDPOINT, json=payload, timeout=15,
                                headers={"Authorization": f"Bearer {API_TOKEN}"})
            if resp.status_code != 429:
                break
            time.sleep(2 * (attempt + 1))
        if resp.status_code in (200, 201, 202):
            return ""
        return f"HTTP {resp.status_code}: {resp.text[:300]}"
    except requests.RequestException as e:
        return f"Request error: {type(e).__name__}"


def push_all(payloads: list, workers: int, on_result):
    local = threading.local()

    def work(payload):
        if not hasattr(local, "session"):
            local.session = requests.Session()
        return push_lead(payload, local.session)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(work, p): p for p in payloads}
        for future in as_completed(futures):
            on_result(futures[future], future.result())


def push_and_archive(payloads: list, workers: int, already_failed: set) -> tuple:
    """Pushes, retries temporary errors once in this run, archives.
    Returns (pushed ids, {id: error})."""
    day_file = ARCHIVE_DIR / f"{now_ist():%Y-%m-%d}.csv"
    pushed, errors, buffer = [], {}, []

    def flush():
        append_rows(day_file, ["status"] + PAYLOAD_COLUMNS, buffer)
        buffer.clear()

    def record(payload, error):
        if error:
            errors[payload["lead_id"]] = error
            return
        errors.pop(payload["lead_id"], None)
        pushed.append(payload["lead_id"])
        buffer.append({"status": "pushed", **payload})
        if len(buffer) >= FLUSH_EVERY:
            flush()

    try:
        push_all(payloads, workers, record)
        again = [p for p in payloads if is_transient(errors.get(p["lead_id"], ""))]
        if again:
            log.info("Retrying %s lead(s) after a temporary error, in 20s", len(again))
            time.sleep(20)
            push_all(again, 2, record)
    finally:
        flush()
        archive_failures([p for p in payloads if p["lead_id"] in errors], errors, already_failed)
    return pushed, errors


def archive_failures(payloads: list, errors: dict, already_failed: set):
    """Each failed lead is written once, not once per run."""
    new = [p for p in payloads if p["lead_id"] not in already_failed]
    today = now_ist().strftime("%Y-%m-%d")
    append_rows(ARCHIVE_DIR / f"{today}.csv", ["status"] + PAYLOAD_COLUMNS,
                [{"status": "failed", **p} for p in new])
    append_rows(FAILED_FILE, ["date", "error"] + PAYLOAD_COLUMNS,
                [{"date": today, "error": errors[p["lead_id"]], **p} for p in new])


# ----------------------------------------------------------------- SLACK ---
def slack(text: str):
    # No Pause/Stop buttons here: those control the reservation sync only.
    if not SLACK_WEBHOOK_URL:
        log.warning("SLACK_WEBHOOK_URL not set - message skipped")
        return
    try:
        requests.post(SLACK_WEBHOOK_URL, json={"text": text}, timeout=10).raise_for_status()
    except requests.RequestException as e:
        log.error("Slack message failed: %s", type(e).__name__)


# ------------------------------------------------------------------ RUNS ---
def run_check():
    files, too_old = fetch_files()
    log.info("CHECK ONLY - nothing is pushed. %s CSV file(s), %s older than %sh (ignored in live runs).",
             len(files), too_old, MAX_FILE_AGE_HOURS)
    problems = False
    for name, mtime, rows in files:
        headers = [h for h in (rows[0].keys() if rows else []) if h]
        mapping = map_columns(headers)
        log.info("File %s | modified %s IST | %s row(s)", name, f"{mtime:%Y-%m-%d %H:%M}", len(rows))
        log.info("  Columns: %s", headers)
        if not rows:
            continue
        for field, column in mapping.items():
            log.info("  %-20s <- %s", field, column or "NOT FOUND")
        payloads = [build_payload(r, mapping) for r in rows]
        log.info("  Unique leads: %s", len({p["lead_id"] for p in payloads}))
        for field in MANDATORY:
            blank = sum(not p[field] for p in payloads)
            if blank:
                problems = True
                log.warning("  %s is blank on %s of %s row(s) - mandatory, those leads would be held back",
                            field, blank, len(rows))
    log.info("Result: %s", "FIX THE WARNINGS ABOVE BEFORE GOING LIVE" if problems else "ready")


def run_retry(state: dict):
    """:55 run - only this hour's leads that hit a temporary error."""
    wanted = set(state["retry_ids"])
    done, _ = load_archive_ids()
    if not wanted - done or not FAILED_FILE.exists():
        log.info("Retry run: nothing to retry")
        return
    with open(FAILED_FILE, newline="") as f:
        rows = {r["lead_id"]: {c: r[c] for c in PAYLOAD_COLUMNS} for r in csv.DictReader(f)
                if r["lead_id"] in wanted - done}
    pushed, errors = push_and_archive(list(rows.values()), 2, wanted)
    update_daily_counts(len(pushed), 0)
    log.info("Retry run: recovered=%s still_failing=%s", len(pushed), len(errors))


def run_sync(state: dict):
    scheduled = RUN_SLOT in ("first", "followup")
    files, too_old = fetch_files()
    if too_old:
        log.info("Ignored %s file(s) older than %sh", too_old, MAX_FILE_AGE_HOURS)

    done, failed_before = load_archive_ids()
    to_push, held, held_errors, seen, dupes = [], [], {}, set(), 0
    for name, _, rows in files:
        if not rows:
            continue
        mapping = map_columns(rows[0].keys())
        missing = unmapped_fields(mapping)
        if missing:
            raise RuntimeError(f"No column found for {', '.join(missing)}. "
                               f"Columns in the file: {', '.join(h for h in rows[0] if h)}")
        for row in rows:
            payload = build_payload(row, mapping)
            lead_id = payload["lead_id"]
            if lead_id in done or lead_id in seen:
                dupes += 1
                continue
            seen.add(lead_id)
            blank = [f for f in MANDATORY if not payload[f]]
            if blank:
                held.append(payload)
                held_errors[lead_id] = "Not sent, blank mandatory field: " + ", ".join(blank)
            else:
                to_push.append(payload)

    new = [i for i in seen if i not in failed_before]
    stamp = f"{now_ist():%Y-%m-%d %I:%M %p} IST"
    if new or not scheduled:
        slack(f":arrows_counterclockwise: *Swiggy QR lead sync started* ({stamp})\n*{len(new)}* new lead(s) found.")

    archive_failures(held, held_errors, failed_before)
    log.info("Pushing %s lead(s), holding back %s, %s already pushed", len(to_push), len(held), dupes)
    pushed, errors = push_and_archive(to_push, PUSH_WORKERS, failed_before) if to_push else ([], {})
    errors.update(held_errors)
    new_failed = [i for i in errors if i not in failed_before]
    total_today = update_daily_counts(len(pushed), len(new_failed))
    for reason, count in Counter(e.split(":")[0] if e.startswith("HTTP") else e for e in errors.values()).items():
        log.warning("%s lead(s) failed - %s", count, reason)

    state["new_leads"] += len(new)
    state["retry_ids"] = sorted((set(state["retry_ids"]) | {i for i, e in errors.items()
                                 if i in new_failed and is_transient(e)}) - set(pushed))
    if new or pushed or not scheduled:
        lines = [f"{':warning:' if new_failed else ':white_check_mark:'} *Swiggy QR lead sync run complete* ({stamp})",
                 f"Pushed: *{len(pushed)}*  |  Failed: *{len(new_failed)}*  |  Skipped (dupes): {dupes}",
                 f"Today's total pushed: {total_today}"]
        held_new = sum(i in held_errors for i in new_failed)
        if held_new:
            lines.append(f":x: {held_new} of the failed lead(s) were not sent: a mandatory field was blank.")
        if new_failed:
            lines.append("Details: qr_leads_archive/failed_leads.csv, branch qr-leads of the private repo.")
        slack("\n".join(lines))
    elif RUN_SLOT == "followup" and not state["new_leads"] and not state["quiet_notified"]:
        state["quiet_notified"] = True
        slack(f":zzz: *Swiggy QR lead sync: no new leads this hour* ({stamp})\n"
              f"Today's total pushed: {total_today}")
    log.info("Run complete: pushed=%s failed=%s dupes=%s", len(pushed), len(new_failed), dupes)


def main():
    if MODE == "check":
        return run_check()
    if MODE != "live":
        raise RuntimeError(f"MODE must be check or live, got {MODE!r}")
    if not API_TOKEN or not re.fullmatch(r"https://[\w.-]+\.squadstack\.(ai|com)/\S+/lead-upserted", API_ENDPOINT):
        raise RuntimeError("Set the QR_API_ENDPOINT variable (https://.../lead-upserted) "
                           "and the SQUADSTACK_QR_API_TOKEN secret first.")
    ARCHIVE_DIR.mkdir(exist_ok=True)
    state = load_hour_state()
    try:
        run_retry(state) if RUN_SLOT == "retry" else run_sync(state)
    finally:
        HOUR_STATE_FILE.write_text(json.dumps(state, indent=2))


if __name__ == "__main__":
    WORK_DIR.mkdir(exist_ok=True)
    try:
        main()
    except Exception as e:
        log.exception("QR sync run crashed")
        if MODE != "check":
            slack(f":red_circle: *Swiggy QR lead sync CRASHED* ({now_ist():%Y-%m-%d %I:%M %p} IST)\n"
                  f"Error: `{type(e).__name__}: {e}`")
            (WORK_DIR / "crash_reported").touch()
        sys.exit(1)
