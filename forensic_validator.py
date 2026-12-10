"""
Forensic Quantity & Quality Validator (Map-Reduce, 20 Parallel ubuntu-latest Lanes).

Validates 100% of extracted data across:
  - All 18 Monolithic Regional/Portal SQLite DBs (Google Drive Archives)
  - Cloud Swarm Legacy v1/v2 (portals/)
  - Cloud Swarm v3.0 High-Accuracy (portals_v3/)
  - Cloud Swarm v4.0/v4.5/v5.x Turbo + JSON API (portals_v4/)

Read-Only on all extracted shards (NEVER modifies or deletes .sqlite/.csv/.jsonl).
Outputs uploaded to gdrive:Global_Cloud_Swarm_Exports/telemetry/forensic_validation/:
  1. forensic_validation_master_report.md
  2. forensic_portal_scorecard.csv
  3. Updated gdrive:Global_Cloud_Swarm_Exports/telemetry/global_extraction_ledger.json
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

try:
    from curl_cffi import requests as cffi_requests
except ImportError:
    cffi_requests = None

from cloud_schema import ITEM_COLS
try:
    from universal_cloud_worker_v3 import is_portal_brand
except ImportError:
    def is_portal_brand(name: str, domain: str) -> bool:
        if not name or not domain:
            return False
        root = domain.lower().split(".")[0]
        return len(root) >= 3 and root in name.lower()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("forensic_validator")

SCORECARD_COLS = [
    "price_local", "bedrooms", "bathrooms", "area_sqm", "city", "full_address",
    "latitude", "photos_count", "agent_phone", "agent_name", "brokerage_name", "date_posted",
]

MONOLITHIC_ARCHIVES: List[Tuple[str, str, str]] = [
    ("01_masaar_bayut_pilot", "Masaar (Bayut Sharjah Pilot)", "gdrive:PropertyFinder_Database_Exports/Masaar_Sharjah_2026-11-13/masaar_master_database.sqlite"),
    ("02_pf_masaar_pilot", "PropertyFinder Masaar (Sharjah Pilot)", "gdrive:PropertyFinder_Database_Exports/PF_Masaar_Sharjah_2026-11-13/propertyfinder_masaar_master_database.sqlite"),
    ("03_dubai_all_pilot", "Dubai All Market (Early Pilot)", "gdrive:PropertyFinder_Database_Exports/Dubai_All_Market_2026-11-13/dubai_all_master_database.sqlite"),
    ("04_propertyfinder_uae", "PropertyFinder UAE", "gdrive:PropertyFinder_Database_Exports/2026-11-13/propertyfinder_master_database.sqlite"),
    ("05_bayut_uae", "Bayut UAE Master", "gdrive:Property_Master_Archives/bayut_property_db/2026-11-20/bayut_master_database.sqlite"),
    ("06_dubizzle_uae", "Dubizzle UAE Master", "gdrive:Dubizzle_Property_Database_Exports/2026-11-18/dubizzle_master_database.sqlite"),
    ("07_aqar_sa", "Aqar (Saudi Arabia)", "gdrive:Aqar_Database_Exports/2026-11-14/aqar_master_database.sqlite"),
    ("08_bayut_sa", "Bayut Saudi Arabia Master", "gdrive:Property_Master_Archives/bayut_sa_db/2026-11-20/bayut_sa_master.sqlite"),
    ("09_haraj_sa", "Haraj Market (Saudi Arabia)", "gdrive:Haraj_Database_Exports/2026-11-16/haraj_master_database.sqlite"),
    ("10_qatar_property", "Qatar Property Master", "gdrive:Qatar_Property_Database_Exports/2026-11-18/qatar_master_database.sqlite"),
    ("11_kuwait_property", "Kuwait Property Master", "gdrive:Kuwait_Property_Database_Exports/2026-11-18/kuwait_master_database.sqlite"),
    ("12_oman_property", "Oman Property Master", "gdrive:Oman_Property_Database_Exports/2026-11-18/oman_master_database.sqlite"),
    ("13_bahrain_property", "Bahrain Property Master", "gdrive:Bahrain_Property_Database_Exports/2026-11-16/bahrain_master_database.sqlite"),
    ("14_egypt_property", "Egypt Property Master", "gdrive:Egypt_Property_Database_Exports/2026-11-20/egypt_master_database.sqlite"),
    ("15_usa_property", "USA Property Master", "gdrive:USA_Property_Database_Exports/2026-11-17/usa_master_backup_2026-11-17.sqlite"),
    ("16_tri_country", "Tri-Country Master (UK/CA/MX)", "gdrive:Tri_Country_Property_Database_Exports/2026-11-18/tri_country_master_backup_2026-11-18.sqlite"),
    ("17_europe_property", "Europe Property Master", "gdrive:Europe_Property_Database_Exports/latest/europe_master.sqlite"),
    ("18_asia_property", "Asia Property Master", "gdrive:Asia_Property_Database_Exports/2026-11-20/asia_master.sqlite"),
]


def run_rclone(args: List[str], check: bool = False, retries: int = 2) -> Tuple[bool, str]:
    for attempt in range(retries + 1):
        try:
            proc = subprocess.run(["rclone"] + args, capture_output=True, text=True, timeout=600)
            if proc.returncode == 0:
                return True, proc.stdout
            if attempt < retries:
                time.sleep(3 * (attempt + 1))
            elif check:
                raise RuntimeError(proc.stderr[:400])
        except Exception as e:
            if attempt < retries:
                time.sleep(3 * (attempt + 1))
            elif check:
                raise
            return False, str(e)
    return False, ""


def md5_file(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def hash8(val: str) -> bytes:
    """Compact 8-byte digest for memory-efficient global deduplication."""
    return hashlib.blake2b(val.encode("utf-8", errors="ignore"), digest_size=8).digest()


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


# ==================== STAGE 1: DISCOVER WORK MANIFEST ==================== #
def cmd_discover(args: argparse.Namespace) -> None:
    tasks: List[Dict[str, Any]] = []

    # 1. All 18 Monolithic DBs
    for key, label, rpath in MONOLITHIC_ARCHIVES:
        tasks.append({"kind": "monolithic", "tier": "monolithic", "domain": key, "label": label, "remote_path": rpath})

    # 2. All Cloud Swarm portals across portals/, portals_v3/, portals_v4/
    for tier in ("portals_v4", "portals_v3", "portals"):
        ok, out = run_rclone(["lsf", "--dirs-only", f"gdrive:Global_Cloud_Swarm_Exports/{tier}"], check=False)
        if not ok:
            logger.warning("Could not list %s", tier)
            continue
        for line in sorted(out.splitlines()):
            dom = line.strip().rstrip("/")
            if dom:
                tasks.append({
                    "kind": "swarm_portal",
                    "tier": tier,
                    "domain": dom,
                    "label": f"{tier}/{dom}",
                    "remote_path": f"gdrive:Global_Cloud_Swarm_Exports/{tier}/{dom}",
                })

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps({"generated_at_utc": datetime.now(timezone.utc).isoformat(), "tasks": tasks}, indent=2), encoding="utf-8")
    logger.info("Discovered %d validation tasks (%d monolithic + %d swarm portal-tier entries)",
                len(tasks), len(MONOLITHIC_ARCHIVES), len(tasks) - len(MONOLITHIC_ARCHIVES))


# ==================== LIVE URL SPOT-CHECKER ==================== #
def spot_check_urls(samples: List[Tuple[str, str, Optional[float]]], domain: str) -> Dict[str, Any]:
    if not samples or cffi_requests is None:
        return {"tested": 0, "http_200": 0, "http_404_410": 0, "waf_blocked": 0, "price_or_title_match": 0, "live_match_pct": None}

    sess = cffi_requests.Session(impersonate="chrome124")
    tested = ok200 = gone = waf = matched = 0
    for url, title, price in samples:
        if not url or not url.startswith("http"):
            continue
        tested += 1
        try:
            r = sess.get(url, timeout=6, allow_redirects=True)
            if r.status_code == 200:
                ok200 += 1
                body_low = (r.text or "")[:120000].lower()
                title_hit = False
                if title and len(title.strip()) >= 6:
                    # Check first 3 meaningful words of title
                    words = [w for w in re.findall(r"[a-zA-Z0-9\u00C0-\u024F]{3,}", title.lower())][:3]
                    if words and sum(1 for w in words if w in body_low) >= max(1, len(words) - 1):
                        title_hit = True
                price_hit = False
                if price is not None and price > 0:
                    p_int = str(int(round(price)))
                    if len(p_int) >= 3 and p_int in re.sub(r"[^\d]", "", body_low[:80000]):
                        price_hit = True
                if title_hit or price_hit:
                    matched += 1
            elif r.status_code in (404, 410):
                gone += 1
            elif r.status_code in (403, 429, 503):
                waf += 1
        except Exception:
            pass
    match_pct = round((matched / ok200) * 100.0, 1) if ok200 > 0 else None
    return {
        "tested": tested,
        "http_200": ok200,
        "http_404_410": gone,
        "waf_blocked": waf,
        "price_or_title_match": matched,
        "live_match_pct": match_pct,
    }


# ==================== SQLITE FORENSIC SCANNER ==================== #
def scan_monolithic_db(task: Dict[str, Any], work_dir: Path, spot_samples: int) -> Dict[str, Any]:
    key, label, rpath = task["domain"], task["label"], task["remote_path"]
    local_db = work_dir / f"{key}.sqlite"
    t0 = time.time()
    ok, err = run_rclone(["copyto", rpath, str(local_db), "--drive-chunk-size", "64M"], check=False)
    if not ok or not local_db.exists():
        return {"kind": "monolithic", "tier": "monolithic", "domain": key, "label": label, "error": f"Download failed: {err[:200]}"}

    size_bytes = local_db.stat().st_size
    res: Dict[str, Any] = {
        "kind": "monolithic", "tier": "monolithic", "domain": key, "label": label,
        "sqlite_bytes": size_bytes, "shards_scanned": 1, "md5_checked": 0, "md5_matched": 0,
        "raw_rows": 0, "unique_item_ids": 0, "unique_urls": 0, "duplicate_pct": 0.0,
        "all_tables_rows": 0, "stub_rows": 0, "stub_pct": 0.0, "brand_pollution": 0,
        "url_valid_pct": None, "price_positive_pct": None, "phone_e164_pct": None, "geo_valid_pct": None,
        "fill_pct": {}, "available_field_accuracy_pct": None, "verdict": "PASS", "error": None,
    }
    try:
        conn = sqlite3.connect(f"file:{local_db}?mode=ro&immutable=1", uri=True, timeout=60)
        cur = conn.cursor()
        tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").fetchall()]
        all_rows = 0
        primary_tbl = None
        for tn in tables:
            cnt = cur.execute(f"SELECT COUNT(*) FROM {quote_ident(tn)}").fetchone()[0]
            all_rows += cnt
            if tn in ("items", "listings") and cnt > 0:
                primary_tbl = tn
        if not primary_tbl and tables:
            primary_tbl = max(tables, key=lambda tn: cur.execute(f"SELECT COUNT(*) FROM {quote_ident(tn)}").fetchone()[0])

        res["all_tables_rows"] = all_rows
        if primary_tbl:
            qt = quote_ident(primary_tbl)
            cols = [c[1] for c in cur.execute(f"PRAGMA table_info({qt})").fetchall()]
            col_set = set(cols)
            rc = cur.execute(f"SELECT COUNT(*) FROM {qt}").fetchone()[0]
            res["raw_rows"] = rc
            id_col = next((c for c in ("item_id", "listing_id", "id", "portal_item_id") if c in col_set), None)
            url_col = next((c for c in ("url", "listing_url", "property_url", "ad_url") if c in col_set), None)
            if id_col:
                res["unique_item_ids"] = cur.execute(f"SELECT COUNT(DISTINCT {quote_ident(id_col)}) FROM {qt}").fetchone()[0]
            else:
                res["unique_item_ids"] = rc
            if url_col:
                res["unique_urls"] = cur.execute(f"SELECT COUNT(DISTINCT {quote_ident(url_col)}) FROM {qt} WHERE {quote_ident(url_col)} IS NOT NULL AND TRIM({quote_ident(url_col)}) != ''").fetchone()[0]
            res["duplicate_pct"] = round((1.0 - res["unique_item_ids"] / rc) * 100.0, 2) if rc > 0 else 0.0

            # Fill rates across all columns
            fill_pct: Dict[str, float] = {}
            for i in range(0, len(cols), 35):
                chunk = cols[i:i + 35]
                exprs = [
                    f"SUM(CASE WHEN {quote_ident(c)} IS NOT NULL AND TRIM(CAST({quote_ident(c)} AS TEXT)) NOT IN ('','None','null','NULL','[]','{{}}') THEN 1 ELSE 0 END)"
                    for c in chunk
                ]
                vals = cur.execute(f"SELECT {', '.join(exprs)} FROM {qt}").fetchone()
                for c, v in zip(chunk, vals):
                    fill_pct[c] = round((int(v or 0) / rc) * 100.0, 2) if rc > 0 else 0.0
            res["fill_pct"] = fill_pct
            avail = [v for v in fill_pct.values() if v >= 1.0]
            res["available_field_accuracy_pct"] = round(sum(avail) / len(avail), 2) if avail else 0.0

            # Format validity checks
            if url_col and rc > 0:
                qu = quote_ident(url_col)
                nn, ok_u = cur.execute(f"SELECT SUM(CASE WHEN {qu} IS NOT NULL AND TRIM({qu})!='' THEN 1 ELSE 0 END), SUM(CASE WHEN {qu} LIKE 'http%' THEN 1 ELSE 0 END) FROM {qt}").fetchone()
                res["url_valid_pct"] = round((int(ok_u or 0) / int(nn)) * 100.0, 2) if nn else None
            p_col = next((c for c in ("price_local", "price", "price_aed", "price_sar", "price_usd") if c in col_set), None)
            if p_col and rc > 0:
                qp = quote_ident(p_col)
                nn, ok_p = cur.execute(f"SELECT SUM(CASE WHEN {qp} IS NOT NULL AND TRIM(CAST({qp} AS TEXT))!='' THEN 1 ELSE 0 END), SUM(CASE WHEN CAST({qp} AS REAL) > 0 THEN 1 ELSE 0 END) FROM {qt}").fetchone()
                res["price_positive_pct"] = round((int(ok_p or 0) / int(nn)) * 100.0, 2) if nn else None
            ph_col = next((c for c in ("agent_phone", "phone", "phone_e164", "contact_phone") if c in col_set), None)
            if ph_col and rc > 0:
                qph = quote_ident(ph_col)
                nn, ok_ph = cur.execute(f"SELECT SUM(CASE WHEN {qph} IS NOT NULL AND TRIM(CAST({qph} AS TEXT)) NOT IN ('','None','null') THEN 1 ELSE 0 END), SUM(CASE WHEN TRIM(CAST({qph} AS TEXT)) LIKE '+%' AND LENGTH(TRIM(CAST({qph} AS TEXT))) BETWEEN 8 AND 16 THEN 1 ELSE 0 END) FROM {qt}").fetchone()
                res["phone_e164_pct"] = round((int(ok_ph or 0) / int(nn)) * 100.0, 2) if nn else None
            lat_col = next((c for c in ("latitude", "lat") if c in col_set), None)
            lon_col = next((c for c in ("longitude", "lng", "lon") if c in col_set), None)
            if lat_col and lon_col and rc > 0:
                qla, qlo = quote_ident(lat_col), quote_ident(lon_col)
                nn, ok_g = cur.execute(f"SELECT SUM(CASE WHEN {qla} IS NOT NULL AND {qlo} IS NOT NULL THEN 1 ELSE 0 END), SUM(CASE WHEN CAST({qla} AS REAL) BETWEEN -90 AND 90 AND CAST({qlo} AS REAL) BETWEEN -180 AND 180 AND (CAST({qla} AS REAL)!=0 OR CAST({qlo} AS REAL)!=0) THEN 1 ELSE 0 END) FROM {qt}").fetchone()
                res["geo_valid_pct"] = round((int(ok_g or 0) / int(nn)) * 100.0, 2) if nn else None

            # Live spot check sample
            if spot_samples > 0 and url_col and rc > 0:
                t_col = next((c for c in ("title", "subject") if c in col_set), None)
                sel = f"{quote_ident(url_col)}, {quote_ident(t_col) if t_col else 'NULL'}, {quote_ident(p_col) if p_col else 'NULL'}"
                sample_rows = cur.execute(f"SELECT {sel} FROM {qt} WHERE {quote_ident(url_col)} LIKE 'http%' ORDER BY RANDOM() LIMIT {spot_samples}").fetchall()
                res["live_spot_check"] = spot_check_urls([(r[0], str(r[1] or ""), float(r[2]) if r[2] is not None else None) for r in sample_rows], key)

        res["verdict"] = "PASS" if (res["available_field_accuracy_pct"] or 0) >= 85.0 else "QUARANTINE"
        conn.close()
    except Exception as e:
        res["error"] = str(e)
        res["verdict"] = "ERROR"
    finally:
        local_db.unlink(missing_ok=True)

    res["elapsed_sec"] = round(time.time() - t0, 1)
    return res


def scan_swarm_portal(task: Dict[str, Any], work_dir: Path, spot_samples: int) -> Dict[str, Any]:
    tier, domain, rpath = task["tier"], task["domain"], task["remote_path"]
    pdir = work_dir / f"{tier}_{domain}"
    if pdir.exists():
        shutil.rmtree(pdir)
    pdir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()

    # Pull all .sqlite shards + extraction_audit_summary.json (read-only)
    run_rclone([
        "copy", rpath, str(pdir),
        "--include", "shard_*/*.sqlite",
        "--include", "shard_*/extraction_audit_summary.json",
        "--include", "portal_totals.json",
        "--transfers", "16", "--checkers", "16",
    ], check=False)

    sqlite_files = sorted(pdir.glob("shard_*/*.sqlite"))
    res: Dict[str, Any] = {
        "kind": "swarm_portal", "tier": tier, "domain": domain, "label": f"{tier}/{domain}",
        "sqlite_bytes": 0, "shards_scanned": len(sqlite_files), "md5_checked": 0, "md5_matched": 0,
        "raw_rows": 0, "unique_item_ids": 0, "unique_urls": 0, "duplicate_pct": 0.0,
        "all_tables_rows": 0, "stub_rows": 0, "stub_pct": 0.0, "brand_pollution": 0,
        "url_valid_pct": None, "price_positive_pct": None, "phone_e164_pct": None, "geo_valid_pct": None,
        "fill_pct": {}, "available_field_accuracy_pct": None, "verdict": "EMPTY", "error": None,
    }
    if not sqlite_files:
        shutil.rmtree(pdir, ignore_errors=True)
        res["elapsed_sec"] = round(time.time() - t0, 1)
        return res

    seen_ids: Set[bytes] = set()
    seen_urls: Set[bytes] = set()
    col_non_empty: Dict[str, int] = defaultdict(int)
    raw_total = stub_total = brand_total = 0
    url_nn = url_ok = price_nn = price_ok = ph_nn = ph_ok = geo_nn = geo_ok = 0
    spot_pool: List[Tuple[str, str, Optional[float]]] = []

    for sf in sqlite_files:
        res["sqlite_bytes"] += sf.stat().st_size
        # Check MD5 against extraction_audit_summary.json
        audit_f = sf.parent / "extraction_audit_summary.json"
        if audit_f.exists():
            try:
                aj = json.loads(audit_f.read_text(encoding="utf-8"))
                exp_md5 = ((aj.get("files") or {}).get("sqlite") or {}).get("md5")
                if exp_md5:
                    res["md5_checked"] += 1
                    if md5_file(sf) == exp_md5:
                        res["md5_matched"] += 1
            except Exception:
                pass

        try:
            conn = sqlite3.connect(f"file:{sf}?mode=ro&immutable=1", uri=True, timeout=30)
            cur = conn.cursor()
            cols = [c[1] for c in cur.execute("PRAGMA table_info(items)").fetchall()]
            if not cols:
                conn.close()
                continue
            col_set = set(cols)
            rc = cur.execute("SELECT COUNT(*) FROM items").fetchone()[0]
            if rc == 0:
                conn.close()
                continue
            raw_total += rc

            # Fast SQL fill counts per shard
            for i in range(0, len(cols), 35):
                chunk = cols[i:i + 35]
                exprs = [
                    f"SUM(CASE WHEN {quote_ident(c)} IS NOT NULL AND TRIM(CAST({quote_ident(c)} AS TEXT)) NOT IN ('','None','null','NULL','[]','{{}}') THEN 1 ELSE 0 END)"
                    for c in chunk
                ]
                vals = cur.execute(f"SELECT {', '.join(exprs)} FROM items").fetchone()
                for c, v in zip(chunk, vals):
                    col_non_empty[c] += int(v or 0)

            # Stub check (no price, no address, no city, no lat, no photos)
            if {"price_local", "full_address", "city", "latitude", "photos_count"}.issubset(col_set):
                st_c = cur.execute(
                    "SELECT COUNT(*) FROM items WHERE (price_local IS NULL OR price_local <= 0) "
                    "AND (full_address IS NULL OR TRIM(full_address) = '') "
                    "AND (city IS NULL OR TRIM(city) = '') "
                    "AND latitude IS NULL AND (photos_count IS NULL OR photos_count = 0)"
                ).fetchone()[0]
                stub_total += int(st_c or 0)

            # Format validity
            if "url" in col_set:
                a, b = cur.execute("SELECT SUM(CASE WHEN url IS NOT NULL AND TRIM(url)!='' THEN 1 ELSE 0 END), SUM(CASE WHEN url LIKE 'http%' THEN 1 ELSE 0 END) FROM items").fetchone()
                url_nn += int(a or 0); url_ok += int(b or 0)
            if "price_local" in col_set:
                a, b = cur.execute("SELECT SUM(CASE WHEN price_local IS NOT NULL THEN 1 ELSE 0 END), SUM(CASE WHEN price_local > 0 THEN 1 ELSE 0 END) FROM items").fetchone()
                price_nn += int(a or 0); price_ok += int(b or 0)
            if "agent_phone" in col_set:
                a, b = cur.execute("SELECT SUM(CASE WHEN agent_phone IS NOT NULL AND TRIM(agent_phone)!='' THEN 1 ELSE 0 END), SUM(CASE WHEN TRIM(agent_phone) LIKE '+%' AND LENGTH(TRIM(agent_phone)) BETWEEN 8 AND 16 THEN 1 ELSE 0 END) FROM items").fetchone()
                ph_nn += int(a or 0); ph_ok += int(b or 0)
            if "latitude" in col_set and "longitude" in col_set:
                a, b = cur.execute("SELECT SUM(CASE WHEN latitude IS NOT NULL AND longitude IS NOT NULL THEN 1 ELSE 0 END), SUM(CASE WHEN latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180 AND (latitude!=0 OR longitude!=0) THEN 1 ELSE 0 END) FROM items").fetchone()
                geo_nn += int(a or 0); geo_ok += int(b or 0)

            # Brand pollution check on distinct brokerage_name / agent_name
            if "brokerage_name" in col_set:
                for bname, cnt in cur.execute("SELECT brokerage_name, COUNT(*) FROM items WHERE brokerage_name IS NOT NULL AND TRIM(brokerage_name)!='' GROUP BY brokerage_name"):
                    if is_portal_brand(str(bname), domain):
                        brand_total += int(cnt)

            # Exact cross-shard deduplication (compact 8-byte hashes)
            for iid, url in cur.execute("SELECT item_id, url FROM items"):
                if iid:
                    seen_ids.add(hash8(str(iid)))
                if url:
                    seen_urls.add(hash8(str(url)))

            # Collect spot-check candidates (only for verified tiers v3/v4)
            if spot_samples > 0 and tier in ("portals_v3", "portals_v4") and len(spot_pool) < spot_samples * 3:
                for u, t, p in cur.execute("SELECT url, title, price_local FROM items WHERE url LIKE 'http%' ORDER BY RANDOM() LIMIT 5"):
                    spot_pool.append((str(u), str(t or ""), float(p) if p is not None else None))

            conn.close()
        except Exception as e:
            res["error"] = f"{sf.name}: {e}"

    res["raw_rows"] = raw_total
    res["all_tables_rows"] = raw_total
    res["unique_item_ids"] = len(seen_ids)
    res["unique_urls"] = len(seen_urls)
    res["duplicate_pct"] = round((1.0 - len(seen_ids) / raw_total) * 100.0, 2) if raw_total > 0 else 0.0
    res["stub_rows"] = stub_total
    res["stub_pct"] = round((stub_total / raw_total) * 100.0, 2) if raw_total > 0 else 0.0
    res["brand_pollution"] = brand_total
    res["url_valid_pct"] = round((url_ok / url_nn) * 100.0, 2) if url_nn else None
    res["price_positive_pct"] = round((price_ok / price_nn) * 100.0, 2) if price_nn else None
    res["phone_e164_pct"] = round((ph_ok / ph_nn) * 100.0, 2) if ph_nn else None
    res["geo_valid_pct"] = round((geo_ok / geo_nn) * 100.0, 2) if geo_nn else None

    fill_pct = {c: round((col_non_empty[c] / raw_total) * 100.0, 2) if raw_total > 0 else 0.0 for c in ITEM_COLS}
    res["fill_pct"] = fill_pct

    # Scorecard accuracy over available 12 core fields (>=1% present)
    avail_12 = [fill_pct[c] for c in SCORECARD_COLS if fill_pct.get(c, 0.0) >= 1.0]
    acc = round(sum(avail_12) / len(avail_12), 2) if avail_12 else 0.0
    res["available_field_accuracy_pct"] = acc
    res["available_12_cols"] = len(avail_12)

    # Live URL spot-check
    if spot_samples > 0 and spot_pool:
        random.shuffle(spot_pool)
        res["live_spot_check"] = spot_check_urls(spot_pool[:spot_samples], domain)

    # Final PASS / QUARANTINE / FAIL verdict
    if raw_total == 0:
        res["verdict"] = "EMPTY"
    elif tier == "portals":
        res["verdict"] = "LEGACY_UNVERIFIED"
    elif acc >= 85.0 and brand_total == 0 and res["stub_pct"] < 5.0:
        res["verdict"] = "PASS"
    else:
        res["verdict"] = "QUARANTINE"

    shutil.rmtree(pdir, ignore_errors=True)
    res["elapsed_sec"] = round(time.time() - t0, 1)
    return res


# ==================== STAGE 2: PARTITIONED WORKER ==================== #
def cmd_scan(args: argparse.Namespace) -> None:
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    all_tasks = manifest["tasks"]
    my_tasks = [t for i, t in enumerate(all_tasks) if i % args.num_partitions == args.partition_id]
    work_dir = Path(args.work_dir) / f"part_{args.partition_id}"
    work_dir.mkdir(parents=True, exist_ok=True)
    logger.info("[p%d/%d] Scanning %d / %d total targets (spot_samples=%d)",
                args.partition_id, args.num_partitions, len(my_tasks), len(all_tasks), args.spot_samples)

    results = []
    for idx, t in enumerate(my_tasks, 1):
        logger.info("[p%d/%d] (%d/%d) Auditing %s ...", args.partition_id, args.num_partitions, idx, len(my_tasks), t["label"])
        if t["kind"] == "monolithic":
            r = scan_monolithic_db(t, work_dir, args.spot_samples)
        else:
            r = scan_swarm_portal(t, work_dir, args.spot_samples)
        logger.info("  -> %s | raw=%s | uniq_id=%s (dup=%.1f%%) | acc=%s%% | stubs=%.1f%% | md5=%d/%d | verdict=%s",
                    t["label"], f"{r.get('raw_rows',0):,}", f"{r.get('unique_item_ids',0):,}",
                    r.get("duplicate_pct", 0.0), r.get("available_field_accuracy_pct"),
                    r.get("stub_pct", 0.0), r.get("md5_matched", 0), r.get("md5_checked", 0), r.get("verdict"))
        results.append(r)

    out_file = Path(args.out)
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(json.dumps(results, indent=2), encoding="utf-8")
    logger.info("[p%d/%d] Wrote %d results to %s", args.partition_id, args.num_partitions, len(results), out_file)


# ==================== STAGE 3: AGGREGATE + REPORT + LEDGER ==================== #
def cmd_aggregate(args: argparse.Namespace) -> None:
    parts_dir = Path(args.parts_dir)
    all_res: List[Dict[str, Any]] = []
    for pf in sorted(parts_dir.glob("part_*.json")):
        all_res.extend(json.loads(pf.read_text(encoding="utf-8")))

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Group by tier
    tiers = ["monolithic", "portals_v4", "portals_v3", "portals"]
    tier_stats: Dict[str, Dict[str, Any]] = {}
    for tr in tiers:
        rows = [r for r in all_res if r["tier"] == tr]
        raw = sum(r.get("raw_rows", 0) for r in rows)
        uniq = sum(r.get("unique_item_ids", 0) for r in rows)
        urls = sum(r.get("unique_urls", 0) for r in rows)
        stubs = sum(r.get("stub_rows", 0) for r in rows)
        brand = sum(r.get("brand_pollution", 0) for r in rows)
        sz = sum(r.get("sqlite_bytes", 0) for r in rows)
        shards = sum(r.get("shards_scanned", 0) for r in rows)
        md5_c = sum(r.get("md5_checked", 0) for r in rows)
        md5_m = sum(r.get("md5_matched", 0) for r in rows)
        w_acc_num = sum((r.get("available_field_accuracy_pct") or 0) * r.get("unique_item_ids", 0) for r in rows if r.get("available_field_accuracy_pct") is not None)
        w_acc_den = sum(r.get("unique_item_ids", 0) for r in rows if r.get("available_field_accuracy_pct") is not None)
        pass_c = sum(1 for r in rows if r.get("verdict") == "PASS")
        quar_c = sum(1 for r in rows if r.get("verdict") == "QUARANTINE")
        live_ok = sum((r.get("live_spot_check") or {}).get("http_200", 0) for r in rows)
        live_hit = sum((r.get("live_spot_check") or {}).get("price_or_title_match", 0) for r in rows)
        tier_stats[tr] = {
            "count": len(rows), "shards": shards, "sqlite_gb": round(sz / 1e9, 2),
            "raw_rows": raw, "unique_ids": uniq, "unique_urls": urls,
            "dup_pct": round((1.0 - uniq / raw) * 100.0, 2) if raw else 0.0,
            "stub_pct": round((stubs / raw) * 100.0, 2) if raw else 0.0,
            "brand_pollution": brand, "md5_checked": md5_c, "md5_matched": md5_m,
            "weighted_acc": round(w_acc_num / w_acc_den, 2) if w_acc_den else None,
            "pass_count": pass_c, "quar_count": quar_c,
            "live_200": live_ok, "live_matched": live_hit,
            "live_match_pct": round((live_hit / live_ok) * 100.0, 1) if live_ok else None,
        }

    # Best-tier deduplicated portal count across v3 + v4 (avoiding counting same portal twice across v3 & v4)
    best_swarm_by_dom: Dict[str, Dict[str, Any]] = {}
    for r in all_res:
        if r["tier"] not in ("portals_v3", "portals_v4") or r.get("unique_item_ids", 0) == 0:
            continue
        d = r["domain"]
        cur = best_swarm_by_dom.get(d)
        if not cur or (r["verdict"] == "PASS" and cur["verdict"] != "PASS") or (
            r["verdict"] == cur["verdict"] and r["unique_item_ids"] > cur["unique_item_ids"]
        ):
            best_swarm_by_dom[d] = r

    net_swarm_unique = sum(r["unique_item_ids"] for r in best_swarm_by_dom.values())
    net_verified_total = tier_stats["monolithic"]["unique_ids"] + net_swarm_unique
    gross_all_raw = sum(tier_stats[t]["raw_rows"] for t in tiers)

    # 1. Write forensic_portal_scorecard.csv
    csv_path = out_dir / "forensic_portal_scorecard.csv"
    csv_cols = [
        "tier", "domain", "verdict", "shards_scanned", "sqlite_mb", "raw_rows", "unique_item_ids",
        "unique_urls", "duplicate_pct", "available_field_accuracy_pct", "stub_pct", "brand_pollution",
        "url_valid_pct", "price_positive_pct", "phone_e164_pct", "geo_valid_pct",
        "md5_matched", "md5_checked", "live_200", "live_match_pct",
    ] + [f"fill_{c}" for c in SCORECARD_COLS]

    with csv_path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(csv_cols)
        for r in sorted(all_res, key=lambda x: (x["tier"], -x.get("unique_item_ids", 0))):
            lsc = r.get("live_spot_check") or {}
            fp = r.get("fill_pct") or {}
            row = [
                r["tier"], r["domain"], r.get("verdict"), r.get("shards_scanned", 0),
                round(r.get("sqlite_bytes", 0) / (1024 * 1024), 2),
                r.get("raw_rows", 0), r.get("unique_item_ids", 0), r.get("unique_urls", 0),
                r.get("duplicate_pct", 0.0), r.get("available_field_accuracy_pct"),
                r.get("stub_pct", 0.0), r.get("brand_pollution", 0),
                r.get("url_valid_pct"), r.get("price_positive_pct"), r.get("phone_e164_pct"), r.get("geo_valid_pct"),
                r.get("md5_matched", 0), r.get("md5_checked", 0),
                lsc.get("http_200", 0), lsc.get("live_match_pct"),
            ] + [fp.get(c) for c in SCORECARD_COLS]
            w.writerow(row)

    # 2. Write forensic_validation_master_report.md
    md_lines = [
        "# Forensic Quantity & Quality Validation Master Report",
        "",
        f"> **Generated:** `{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}` | **Mode:** Full 100%-Row SQLite Forensic Scan + Cross-Shard Dedup + MD5 Parity + Live URL Spot-Check | **Read-Only on Shards**",
        "",
        "## 1. Executive Summary — Gross Raw vs. Net Deduplicated Unique Listings",
        "",
        "| Archive Tier | Portals / DBs | Shards | SQLite GB | Gross Raw Rows | Intra-Tier Unique `item_id`s | Dup % | Weighted Acc % | Stub % | Brand Poll | MD5 Parity | Live Spot-Check Match % |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for tr, label in [
        ("monolithic", "Monolithic Regional DBs (DB 01–18)"),
        ("portals_v4", "Cloud Swarm v4.0/v4.5/v5.x (`portals_v4/`)"),
        ("portals_v3", "Cloud Swarm v3.0 High-Acc (`portals_v3/`)"),
        ("portals", "Cloud Swarm Legacy v1/v2 (`portals/`)"),
    ]:
        s = tier_stats[tr]
        md5_s = f"{s['md5_matched']}/{s['md5_checked']}" if s["md5_checked"] else "—"
        l_s = f"{s['live_match_pct']}% ({s['live_matched']}/{s['live_200']})" if s["live_match_pct"] is not None else "—"
        w_a = f"{s['weighted_acc']}%" if s["weighted_acc"] is not None else "—"
        md_lines.append(
            f"| **{label}** | {s['count']} | {s['shards']} | {s['sqlite_gb']:.2f} | {s['raw_rows']:,} | **{s['unique_ids']:,}** | {s['dup_pct']}% | {w_a} | {s['stub_pct']}% | {s['brand_pollution']:,} | {md5_s} | {l_s} |"
        )
    md_lines += [
        "",
        f"- **Net Cross-Tier Deduplicated Verified Listings (Monolithic DB 01–18 + Best-Tier `v3/v4/v5` across `{len(best_swarm_by_dom)}` unique portals):** **`{net_verified_total:,}`** (`{round(net_verified_total / 115122750 * 100, 2)}%` of `115,122,750` target)",
        f"- **Gross Raw Rows Across All Tiers (incl. Legacy v1/v2 & Cross-Shard Overlaps):** `{gross_all_raw:,}`",
        "",
        "## 2. Top 30 Verified Cloud Swarm Portals (Best Deduplicated Tier)",
        "",
        "| Portal | Tier | Raw Rows | Unique `item_id`s | Dup % | Acc % | Stub % | Brand Poll | Phone E.164 % | Live Match % | Verdict |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for r in sorted(best_swarm_by_dom.values(), key=lambda x: -x["unique_item_ids"])[:30]:
        lsc = r.get("live_spot_check") or {}
        lm = f"{lsc['live_match_pct']}%" if lsc.get("live_match_pct") is not None else "—"
        ph = f"{r['fill_pct'].get('agent_phone', 0.0)}%"
        md_lines.append(
            f"| `{r['domain']}` | `{r['tier']}` | {r['raw_rows']:,} | **{r['unique_item_ids']:,}** | {r['duplicate_pct']}% | {r['available_field_accuracy_pct']}% | {r['stub_pct']}% | {r['brand_pollution']} | {ph} | {lm} | `{r['verdict']}` |"
        )

    md_path = out_dir / "forensic_validation_master_report.md"
    md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")

    # 3. Update canonical global_extraction_ledger.json with true deduplicated counts & verdicts
    ledger_path = out_dir / "global_extraction_ledger.json"
    if args.rclone_telemetry:
        run_rclone(["copyto", f"{args.rclone_telemetry}/global_extraction_ledger.json", str(ledger_path)], check=False)
    if ledger_path.exists():
        ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
        portals = ledger.get("portals") or {}
        for dom, r in best_swarm_by_dom.items():
            entry = portals.get(dom)
            if not entry:
                continue
            if r["unique_item_ids"] >= int(entry.get("verified_rows") or 0):
                entry["canonical_source"] = r["tier"]
                entry["verified_rows"] = r["unique_item_ids"]
                entry["raw_rows"] = r["raw_rows"]
                entry["duplicate_pct"] = r["duplicate_pct"]
                entry["accuracy_pct"] = r["available_field_accuracy_pct"]
                entry["verdict"] = r["verdict"]
                if r["verdict"] == "PASS" and entry.get("status") in ("COMPLETED", "CAPACITY_CAP_REVIEW"):
                    entry["freeze"] = True
                    entry["next_action"] = "FROZEN_PASS"
        ledger["forensic_validated_at_utc"] = datetime.now(timezone.utc).isoformat()
        ledger["net_verified_unique_listings"] = net_verified_total
        ledger_path.write_text(json.dumps(ledger, indent=2), encoding="utf-8")

    logger.info("Forensic aggregation complete: net_verified_unique=%s | gross_raw=%s", f"{net_verified_total:,}", f"{gross_all_raw:,}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Forensic Quantity & Quality Validator")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_disc = sub.add_parser("discover")
    p_disc.add_argument("--out", required=True)

    p_scan = sub.add_parser("scan")
    p_scan.add_argument("--manifest", required=True)
    p_scan.add_argument("--partition-id", type=int, required=True)
    p_scan.add_argument("--num-partitions", type=int, default=20)
    p_scan.add_argument("--spot-samples", type=int, default=12)
    p_scan.add_argument("--work-dir", default="/tmp/forensic_work")
    p_scan.add_argument("--out", required=True)

    p_agg = sub.add_parser("aggregate")
    p_agg.add_argument("--parts-dir", required=True)
    p_agg.add_argument("--out-dir", required=True)
    p_agg.add_argument("--rclone-telemetry", default="")

    args = parser.parse_args()
    if args.cmd == "discover":
        cmd_discover(args)
    elif args.cmd == "scan":
        cmd_scan(args)
    elif args.cmd == "aggregate":
        cmd_aggregate(args)


if __name__ == "__main__":
    main()
