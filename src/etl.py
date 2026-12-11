import os
import re
import sys
import time
import logging
from datetime import date
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Tuple, Optional, Any

import requests
import pandas as pd
from requests.auth import HTTPBasicAuth

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)


def env_or_default(key: str, default: str) -> str:
    v = os.getenv(key)
    return v.strip() if v and v.strip() else default


# ---------------------- Config ----------------------
SAP_BASE_URL    = env_or_default("SAP_BASE_URL", "https://my438923.businessbydesign.cloud.sap").rstrip("/")
SAP_ODATA_PATH  = env_or_default("SAP_ODATA_PATH", "/sap/byd/odata/ana_businessanalytics_analytics.svc").strip("/")

# Codes query: returns the distinct project IDs to loop over
SAP_CODES_QUERY = env_or_default("SAP_CODES_QUERY", "RPZF595F0F3D4FC6D5380A2C7QueryResults").strip("/")
CODES_FILTER_FIELD = env_or_default("CODES_FILTER_FIELD", "CPROJECT")

# Main query: uses each project ID in its mandatory filter
SAP_MAIN_QUERY  = env_or_default("SAP_MAIN_QUERY",  "RPFINCACU02_Q0001QueryResults").strip("/")
MAIN_FILTER_FIELD = env_or_default("MAIN_FILTER_FIELD", "PARA_PROJECT")
MAIN_SETOFBKS = env_or_default("MAIN_SETOFBKS", "6000")

# --- Company / organization ---
# Dec 2026: Finance made the company filter mandatory on SAP reports when the
# subsidiary was added. The report UI fills in a default company, but OData
# does NOT, so a query without PARA_COMPANY returns an empty result (no error).
# Always pass the company explicitly.
#
# Comma-separated list, e.g. "C100" (IWT only) or "C100,C200" (both orgs).
# Every output row gets a COMPANY column with the company it was pulled for,
# so Power BI can tell the orgs apart.
SAP_COMPANIES = [c.strip() for c in env_or_default("SAP_COMPANIES", "C100").split(",") if c.strip()]
CODES_COMPANY_FIELD = env_or_default("CODES_COMPANY_FIELD", "PARA_COMPANY")
MAIN_COMPANY_FIELD  = env_or_default("MAIN_COMPANY_FIELD",  "PARA_COMPANY")

# --- Accounting Period range ---
# Overrides the report's "Current Fiscal Period" default. ByD uses PYYYY
# format (e.g. 82025 = period 8 of 2025) and only accepts an enumerated
# list of `eq` values for PARA_ACCYEARPER, not ge/le ranges. We expand
# the configured window into one eq clause per period and OR them.
# Starts at SAP go-live (Feb 2025). The end year defaults to the current
# year, so it rolls forward on its own each January.
PERIOD_FROM_YEAR   = int(env_or_default("PERIOD_FROM_YEAR",   "2025"))
PERIOD_FROM_PERIOD = int(env_or_default("PERIOD_FROM_PERIOD", "2"))
PERIOD_TO_YEAR     = int(env_or_default("PERIOD_TO_YEAR",     str(date.today().year)))
PERIOD_TO_PERIOD   = int(env_or_default("PERIOD_TO_PERIOD",   "12"))
PERIODS_PER_YEAR   = int(env_or_default("PERIODS_PER_YEAR",   "12"))
USE_PERIOD_FILTER  = env_or_default("USE_PERIOD_FILTER", "1").lower() not in ("0", "false", "no", "")

# --- Concurrency ---
# Number of parallel requests to ByD. 8 is a safe default; bump to 16 if
# stable, lower if you start seeing 503s or "too many requests".
MAX_WORKERS = int(env_or_default("MAX_WORKERS", "8"))

# Retries for transient ByD errors (timeouts, 429, 5xx) before giving up.
MAX_RETRIES = int(env_or_default("MAX_RETRIES", "3"))
RETRY_STATUS = {429, 500, 502, 503, 504}

OUTPUT_CSV = env_or_default("OUTPUT_CSV", "data/subcontractor-cost.csv")

SAP_USERNAME = os.getenv("SAP_USERNAME")
SAP_PASSWORD = os.getenv("SAP_PASSWORD")

REQUEST_PAUSE = float(env_or_default("REQUEST_PAUSE", "0.0"))

# Shared session -- requests.Session is thread-safe for .get() calls and
# enables HTTP keep-alive across the worker pool. Bump pool size so
# concurrent threads don't queue on the adapter.
SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json"})
_adapter = requests.adapters.HTTPAdapter(
    pool_connections=max(16, MAX_WORKERS * 2),
    pool_maxsize=max(16, MAX_WORKERS * 2),
)
SESSION.mount("https://", _adapter)
SESSION.mount("http://", _adapter)

# Fields to pull from the main query. Not renamed in the CSV.
MAIN_SELECT_FIELDS = [
    "T1ACCDOITUIDsCREDITOR_BP",
    "CGLACCT",
    "TGLACCT",
    "CPROJECT",
    "TPROJECT",
    "KCAMTCOMP",
    "CACCPSTDAT",
]

# ByD returns Edm.DateTime as "/Date(<ms-since-epoch>)/"; convert to real
# datetimes in the output CSV.
_BYD_DATE_RE = re.compile(r"/Date\((-?\d+)")
DATE_COLUMNS = ["CACCPSTDAT", "CACCTRANDT", "CCREATDT"]


def _build_period_list() -> List[int]:
    """
    Enumerate every accounting period in the configured window using
    ByD's PYYYY format (e.g. 82025 = period 8 of 2025).
    """
    periods: List[int] = []
    for year in range(PERIOD_FROM_YEAR, PERIOD_TO_YEAR + 1):
        start = PERIOD_FROM_PERIOD if year == PERIOD_FROM_YEAR else 1
        end = PERIOD_TO_PERIOD if year == PERIOD_TO_YEAR else PERIODS_PER_YEAR
        for p in range(start, end + 1):
            periods.append(int(f"{p}{year}"))
    return periods


PERIOD_LIST: List[int] = _build_period_list() if USE_PERIOD_FILTER else []


# ---------------------- URL helpers ----------------------
def _auth() -> Optional[HTTPBasicAuth]:
    if SAP_USERNAME and SAP_PASSWORD:
        return HTTPBasicAuth(SAP_USERNAME, SAP_PASSWORD)
    return None


def _root_url() -> str:
    return f"{SAP_BASE_URL.rstrip('/')}/{SAP_ODATA_PATH.strip('/')}".rstrip("/")


def _entity_url(entity: str) -> str:
    return f"{_root_url()}/{entity.strip('/')}".rstrip("/")


def _q(value: str) -> str:
    """Escape a value for use inside an OData string literal."""
    return value.replace("'", "''")


def _get_raw(url: str, params: Dict[str, str]) -> requests.Response:
    """GET with a few retries on timeouts, 429s and 5xx errors."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = SESSION.get(url, params=params, auth=_auth(), timeout=90)
        except requests.RequestException as e:
            if attempt == MAX_RETRIES:
                raise
            logging.warning("Request error (attempt %d/%d): %s", attempt, MAX_RETRIES, e)
        else:
            if resp.status_code not in RETRY_STATUS or attempt == MAX_RETRIES:
                return resp
            logging.warning("HTTP %s (attempt %d/%d), retrying...", resp.status_code, attempt, MAX_RETRIES)
        time.sleep(2 ** attempt)
    raise RuntimeError("unreachable")


def _get_json_or_raise(url: str, params: Dict[str, str]) -> Dict:
    resp = _get_raw(url, params)
    if not resp.ok:
        logging.error("HTTP %s for %s params=%s\nBody: %s",
                      resp.status_code, url, params, resp.text[:2000])
        resp.raise_for_status()
    return resp.json()


def _extract_results_and_next(data: Dict) -> Tuple[List[Dict], Optional[str]]:
    if "d" in data:
        d = data["d"]
        return d.get("results", []), d.get("__next")
    return data.get("value", []), data.get("@odata.nextLink") or data.get("odata.nextLink")


def _get_all_pages(url: str, params: Dict[str, str]) -> List[Dict]:
    """Fetch a query and follow any server-side paging links."""
    data = _get_json_or_raise(url, params)
    rows, next_link = _extract_results_and_next(data)
    all_rows = list(rows)
    while next_link:
        data = _get_json_or_raise(next_link, {})
        rows, next_link = _extract_results_and_next(data)
        all_rows.extend(rows)
    return all_rows


# ---------------------- Core ETL ----------------------
def fetch_distinct_projects(company: str) -> List[str]:
    """Fetch distinct project IDs for one company from the codes query."""
    url = _entity_url(SAP_CODES_QUERY)
    params = {
        "$select": CODES_FILTER_FIELD,
        "$filter": f"{CODES_COMPANY_FIELD} eq '{_q(company)}'",
        "$top": "1000000",
        "$format": "json",
    }
    results = _get_all_pages(url, params)
    vals = [r.get(CODES_FILTER_FIELD) for r in results if r.get(CODES_FILTER_FIELD)]
    distinct = sorted(set(vals))
    logging.info("Company %s: fetched %d distinct %s values", company, len(distinct), CODES_FILTER_FIELD)
    return distinct


def _build_filter(company: str, project_value: str) -> str:
    """
    Build the $filter clause. Constrains Set of Books, Company, Project, and
    (if enabled) Accounting Period/Year via an enumerated list of values
    that overrides the report's "Current Fiscal Period" default.
    """
    clauses = [
        f"PARA_SETOFBKS eq '{_q(MAIN_SETOFBKS)}'",
        f"{MAIN_COMPANY_FIELD} eq '{_q(company)}'",
        f"{MAIN_FILTER_FIELD} eq '{_q(project_value)}'",
    ]

    if USE_PERIOD_FILTER and PERIOD_LIST:
        period_clause = " or ".join(f"PARA_ACCYEARPER eq {p}" for p in PERIOD_LIST)
        clauses.append(f"({period_clause})")

    return " and ".join(clauses)


def fetch_rows_for_project(company: str, project_value: str, top_per_page: int = 1000000) -> List[Dict]:
    """
    Pull rows from the main query for one company + project, and tag each
    row with the company it was pulled for.
    """
    base_url = _entity_url(SAP_MAIN_QUERY)
    params = {
        "$select": ",".join(MAIN_SELECT_FIELDS),
        "$top": str(top_per_page),
        "$format": "json",
        "$filter": _build_filter(company, project_value),
    }
    rows = _get_all_pages(base_url, params)
    for r in rows:
        r["COMPANY"] = company
    return rows


def _parse_byd_date(v: Any) -> Any:
    """
    Convert ByD's '/Date(ms)/' wire format (or a bare epoch int) into a
    pandas Timestamp. Pass anything else through untouched.
    """
    if v is None or v == "":
        return v
    if isinstance(v, str):
        m = _BYD_DATE_RE.search(v)
        if m:
            try:
                return pd.to_datetime(int(m.group(1)), unit="ms")
            except Exception:
                return v
        return v
    if isinstance(v, (int, float)):
        try:
            ms = int(v)
            return pd.to_datetime(ms, unit="ms")
        except Exception:
            return v
    return v


def _stringify_unhashables(x: Any) -> Any:
    if isinstance(x, (dict, list, set)):
        return str(x)
    return x


def run_etl() -> pd.DataFrame:
    """
    Raises RuntimeError instead of returning partial or empty data, so a bad
    run fails loudly in GitHub Actions and the last good CSV is left alone.
    """
    pairs: List[Tuple[str, str]] = []
    for company in SAP_COMPANIES:
        pairs.extend((company, p) for p in fetch_distinct_projects(company))

    total = len(pairs)
    if total == 0:
        raise RuntimeError(
            f"Codes query returned no projects for companies {SAP_COMPANIES}. "
            "Check the company filter and whether the SAP report setup changed."
        )

    all_records: List[Dict] = []
    failures: List[Tuple[str, str]] = []
    done = 0
    start = time.time()

    logging.info("Fetching %d company/project pairs with %d parallel workers...", total, MAX_WORKERS)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_pair = {
            executor.submit(fetch_rows_for_project, c, p): (c, p) for c, p in pairs
        }
        for future in as_completed(future_to_pair):
            c, p = future_to_pair[future]
            done += 1
            try:
                rows = future.result()
                all_records.extend(rows)
                logging.info("(%d/%d) %s / %s -> %d rows", done, total, c, p, len(rows))
            except Exception as e:
                failures.append((c, p))
                logging.exception("(%d/%d) Failed for %s / %s=%s: %s", done, total, c, MAIN_FILTER_FIELD, p, e)

    elapsed = time.time() - start
    logging.info("Fetched %d pairs in %.1f sec (%.2f sec/pair avg)",
                 total, elapsed, elapsed / max(total, 1))

    if failures:
        raise RuntimeError(f"{len(failures)} of {total} project pulls failed: {failures[:10]}")

    if not all_records:
        raise RuntimeError(
            f"All {total} project queries returned 0 rows. "
            "Check the company filter, period filter, and SAP report setup."
        )

    df = pd.DataFrame.from_records(all_records)

    first = [c for c in MAIN_SELECT_FIELDS if c in df.columns]
    rest = [c for c in df.columns if c not in first]
    df = df[first + rest]

    for col in DATE_COLUMNS:
        if col in df.columns:
            df[col] = df[col].map(_parse_byd_date)

    df = df.map(_stringify_unhashables).drop_duplicates()
    return df


def main():
    logging.info("Starting SAP OData ETL...")
    logging.info("Root URL: %s", _root_url())
    logging.info("Companies: %s (codes field=%s, main field=%s)",
                 ", ".join(SAP_COMPANIES), CODES_COMPANY_FIELD, MAIN_COMPANY_FIELD)
    logging.info("Codes entity: %s (field=%s)", SAP_CODES_QUERY, CODES_FILTER_FIELD)
    logging.info("Main entity:  %s (filter=%s, set of books=%s)", SAP_MAIN_QUERY, MAIN_FILTER_FIELD, MAIN_SETOFBKS)
    if USE_PERIOD_FILTER and PERIOD_LIST:
        logging.info("Accounting Period range: %d/%d .. %d/%d (%d periods enumerated)",
                     PERIOD_FROM_PERIOD, PERIOD_FROM_YEAR,
                     PERIOD_TO_PERIOD, PERIOD_TO_YEAR, len(PERIOD_LIST))
    else:
        logging.info("Accounting Period filter: disabled")
    logging.info("Parallel workers: %d", MAX_WORKERS)
    logging.info("Output CSV: %s", OUTPUT_CSV)

    try:
        df = run_etl()
    except RuntimeError as e:
        logging.error("ETL failed, leaving %s unchanged: %s", OUTPUT_CSV, e)
        sys.exit(1)

    out_path = OUTPUT_CSV
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    df.to_csv(out_path, index=False, encoding="utf-8")
    logging.info("Wrote %d rows to %s", len(df), out_path)


if __name__ == "__main__":
    main()
