#!/usr/bin/env python3
"""
Dynamic Work-Stealing Swarm Worker (Zero-Tail-Decay Engine)
===========================================================
Leases batches of (adapter, domain, cc, task) slices dynamically from the
central SQLite WAL Work-Stealing Queue on gh-runner-1:8799.
Executes them with universal_api_worker_v5's zero-DOM adapters, writes
SQLite WAL shards per domain, uploads verified deliverables via rclone,
and ACKs completed slices until the global queue is 100% empty or soft
time budget expires.
"""
import argparse
import concurrent.futures
import json
import logging
import os
import sqlite3
import sys
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import universal_api_worker_v5 as v5
from universal_cloud_worker_v3 import fetch_url as v3_fetch_url, extract_v3_record

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] work_stealer: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("work_stealer")


def run_detail_enrich_task(
    domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock
) -> List[Dict[str, Any]]:
    """Enrich a batch of 50 discovered listing URLs with full detail-page fields (E.164 phone, agent, desc, beds, baths, area, photos)."""
    out: List[Dict[str, Any]] = []
    urls = task.get("urls") or []
    consec_block = 0
    for u in urls:
        with seen_lock:
            if u in seen:
                continue
            seen.add(u)
        res = v3_fetch_url(u, timeout=8, max_retries=1)
        if res and res[0] == 429:
            time.sleep(0.8)
            res = v3_fetch_url(u, timeout=10, max_retries=1)
        if not res:
            continue
        code, html = res
        if code in (403, 429):
            consec_block += 1
            if consec_block >= 8:
                break
            continue
        if code != 200 or not html:
            continue
        consec_block = 0
        rec = extract_v3_record(u, html, domain, cc)
        if rec:
            out.append(rec)
    return out


ADAPTER_RUNNERS = {
    "detail_enrich": run_detail_enrich_task,
    "boligsiden": v5.run_boligsiden_task,
    "athome_lu": v5.run_athome_lu_task,
    "immoweb": v5.run_immoweb_task,
    "ss_lv": v5.run_ss_lv_task,
    "gumtree": v5.run_gumtree_task,
    "index_hr": v5.run_index_hr_task,
    "dotproperty_ph": v5.run_dotproperty_ph_task,
    "boligportal": v5.run_boligportal_task,
    "properati_co": v5.run_properati_co_task,
    "wortimmo": v5.run_wortimmo_task,
    "njuskalo": v5.run_njuskalo_task,
    "beytic": v5.run_beytic_task,
    "etuovi": v5.run_etuovi_task,
    "mubawab": v5.run_mubawab_task,
    "reality_sk": v5.run_reality_sk_task,
    "fourzida": v5.run_fourzida_task,
    "marktplaats": v5.run_marktplaats_task,
    "olx_in": v5.run_olx_in_task,
    "divar": v5.run_divar_task,
    "haraj": v5.run_haraj_task,
    "mudah": v5.run_mudah_task,
    "kijiji": v5.run_kijiji_task,
    "suumo": v5.run_suumo_task,
    "sheypoor": v5.run_sheypoor_task,
}


def q_post(queue_url: str, token: str, path: str, payload: dict, timeout: int = 20) -> dict:
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Queue-Token"] = token
    req = urllib.request.Request(f"{queue_url.rstrip('/')}{path}", data=raw, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def flush_domain_shard(
    work_dir: Path,
    lane_id: int,
    domain: str,
    cc: str,
    shard_idx: int,
    records: List[Dict[str, Any]],
) -> int:
    if not records:
        return 0
    dom_dir = work_dir / domain
    dom_dir.mkdir(parents=True, exist_ok=True)
    shard_name = f"shard_ws_l{lane_id}_{shard_idx:04d}"
    db_path = dom_dir / f"{shard_name}.sqlite"
    conn = v5.init_shard_db(db_path)
    inserted = v5.upsert_batch(conn, records, [])
    xref = v5.cross_reference_contacts(conn)
    conn.close()
    if inserted <= 0:
        for ext in ("", "-wal", "-shm"):
            Path(f"{db_path}{ext}").unlink(missing_ok=True)
        return 0
    scorecard = v5.compute_db_quality_scorecard(db_path, domain)
    shard_dir = dom_dir / shard_name
    summary = v5.export_shard_deliverables(
        db_path=db_path,
        out_dir=shard_dir,
        portal_domain=domain,
        shard_index=shard_idx,
        extra_meta={"country_code": cc, "engine": "v5.2_work_stealing", "shard_name": shard_name, "contacts_cross_referenced": xref, "quality_scorecard": scorecard},
    )
    rows = summary["total_listings"]
    phone_vals = [str(r.get("agent_phone")) for r in records if r.get("agent_phone")]
    phone_cov = (len(phone_vals) / max(len(records), 1)) * 100.0
    uniq_phones = len(set(phone_vals))
    folder = os.environ.get("WS_DEST_FOLDER", "portals_v4").strip() or "portals_v4"
    remote_dest = f"gdrive:Global_Cloud_Swarm_Exports/{folder}/{domain}/{shard_name}"
    v5.rclone_cmd(["copy", "--checksum", "--transfers", "4", str(shard_dir), remote_dest], check=False, retries=2)
    logger.info(
        "[lane=%d][%s] Uploaded %s: %d rows | verdict=%s | acc=%.1f%% | e164_phone_cov=%.1f%% (uniq=%d)",
        lane_id, domain, shard_name, rows, scorecard["verdict"], scorecard["available_field_accuracy_pct"], phone_cov, uniq_phones,
    )
    # Clean local files immediately to keep container disk/RAM tiny
    import shutil
    shutil.rmtree(shard_dir, ignore_errors=True)
    for ext in ("", "-wal", "-shm"):
        Path(f"{db_path}{ext}").unlink(missing_ok=True)
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Dynamic Work-Stealing Swarm Worker")
    parser.add_argument("--queue-url", required=True)
    parser.add_argument("--lane-id", type=int, required=True)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--lease-batch", type=int, default=8)
    parser.add_argument("--flush-every", type=int, default=5000)
    parser.add_argument("--max-minutes", type=int, default=290)
    parser.add_argument("--jitter", type=float, default=0.05)
    parser.add_argument("--min-phone-pct", type=float, default=85.0, help="Mandatory E.164 phone coverage gate %% (0 to disable)")
    args = parser.parse_args()

    v5._REQUEST_JITTER_SEC = max(0.0, float(args.jitter))
    token = os.environ.get("QUEUE_TOKEN", "").strip()
    worker_id = f"hz-lane-{args.lane_id}"
    work_dir = Path(f"/tmp/ws_work_l{args.lane_id}")
    work_dir.mkdir(parents=True, exist_ok=True)

    start_ts = time.time()
    deadline_ts = start_ts + args.max_minutes * 60
    seen_by_dom: Dict[str, Set[str]] = {}
    seen_lock = threading.Lock()
    buf_by_dom: Dict[str, List[Dict[str, Any]]] = {}
    cc_by_dom: Dict[str, str] = {}
    shard_idx_by_dom: Dict[str, int] = {}
    phone_stats: Dict[str, List[int]] = {}  # domain -> [total_recs, phone_filled]
    phone_counts: Dict[str, Dict[str, int]] = {}  # domain -> {phone: count}
    aborted_domains: Set[str] = set()
    total_rows = 0
    total_slices = 0

    def check_phone_gate(dom: str, total_n: int, filled_n: int, counts: Dict[str, int]) -> Optional[str]:
        if args.min_phone_pct <= 0 or total_n <= 0:
            return None
        pct = (filled_n / total_n) * 100.0
        if pct < args.min_phone_pct:
            return f"ABORT_LOW_PHONE {dom}: {pct:.1f}% E.164 phone (< {args.min_phone_pct:.0f}% mandatory gate over {total_n} recs)"
        if filled_n >= 15 and counts:
            top_ph, top_cnt = max(counts.items(), key=lambda kv: kv[1])
            top_share = (top_cnt / filled_n) * 100.0
            uniq_ratio = (len(counts) / filled_n) * 100.0
            if top_share > 50.0 or uniq_ratio < 15.0:
                return (
                    f"ABORT_DUPLICATE_FOOTER_PHONE {dom}: top phone {top_ph} repeats on "
                    f"{top_share:.1f}% of recs (uniq={len(counts)}/{filled_n} = {uniq_ratio:.1f}%)"
                )
        return None

    logger.info("[%s] Starting work-stealing loop (queue=%s, workers=%d, lease=%d, min_phone=%.0f%%, budget=%dm)",
                worker_id, args.queue_url, args.workers, args.lease_batch, args.min_phone_pct, args.max_minutes)

    def run_one(item: Dict[str, Any]) -> Tuple[int, str, str, Any]:
        tid = int(item["id"])
        adapter = item["adapter"]
        dom = item["domain"]
        cc = item["cc"]
        if dom in aborted_domains:
            return tid, dom, cc, []
        fn = ADAPTER_RUNNERS.get(adapter)
        if not fn:
            return tid, dom, cc, None
        with seen_lock:
            seen = seen_by_dom.setdefault(dom, set())
        try:
            recs = fn(dom, cc, item["task"], seen, seen_lock)
        except Exception:
            recs = []
        return tid, dom, cc, recs

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as ex:
        while time.time() < deadline_ts:
            try:
                resp = q_post(args.queue_url, token, "/lease", {"worker_id": worker_id, "batch_size": args.lease_batch})
                batch = resp.get("tasks") or []
            except Exception as e:
                logger.warning("[%s] Lease error: %s — retrying in 3s", worker_id, e)
                time.sleep(3)
                continue

            if not batch:
                logger.info("[%s] Global work-stealing queue is 100%% EMPTY! Flushing & exiting cleanly.", worker_id)
                break

            acks = []
            futs = [ex.submit(run_one, it) for it in batch]
            for f in concurrent.futures.as_completed(futs):
                tid, dom, cc, recs = f.result()
                if recs is None:
                    continue  # Unknown adapter on stale worker version — do not ACK!
                acks.append({"id": tid, "rows": len(recs)})
                total_slices += 1
                if recs:
                    st = phone_stats.setdefault(dom, [0, 0])
                    pc = phone_counts.setdefault(dom, {})
                    st[0] += len(recs)
                    for r in recs:
                        ph = r.get("agent_phone")
                        if ph:
                            st[1] += 1
                            s_ph = str(ph)
                            pc[s_ph] = pc.get(s_ph, 0) + 1
                    if args.min_phone_pct > 0 and st[0] >= 25 and dom not in aborted_domains:
                        reason = check_phone_gate(dom, st[0], st[1], pc)
                        if reason:
                            aborted_domains.add(dom)
                            logger.warning("[%s] %s -> skipping further slices!", worker_id, reason)
                            buf_by_dom.pop(dom, None)
                            continue
                    if dom in aborted_domains:
                        continue
                    cc_by_dom[dom] = cc
                    buf = buf_by_dom.setdefault(dom, [])
                    buf.extend(recs)
                    if len(buf) >= args.flush_every:
                        sidx = shard_idx_by_dom.get(dom, 0) + 1
                        shard_idx_by_dom[dom] = sidx
                        total_rows += flush_domain_shard(work_dir, args.lane_id, dom, cc, sidx, buf)
                        buf.clear()

            try:
                q_post(args.queue_url, token, "/ack", {"acks": acks})
            except Exception as e:
                logger.warning("[%s] ACK error: %s", worker_id, e)

    # Final flush of remaining buffers (still enforcing mandatory E.164 & distinct-phone gate)
    for dom, buf in buf_by_dom.items():
        if not buf or dom in aborted_domains:
            continue
        if args.min_phone_pct > 0:
            f_counts: Dict[str, int] = {}
            p_cnt = 0
            for r in buf:
                ph = r.get("agent_phone")
                if ph:
                    p_cnt += 1
                    s_ph = str(ph)
                    f_counts[s_ph] = f_counts.get(s_ph, 0) + 1
            reason = check_phone_gate(dom, len(buf), p_cnt, f_counts)
            if reason:
                logger.warning("[%s] (final flush) %s -> discarded, 0 uploaded!", worker_id, reason)
                buf.clear()
                continue
        sidx = shard_idx_by_dom.get(dom, 0) + 1
        shard_idx_by_dom[dom] = sidx
        total_rows += flush_domain_shard(work_dir, args.lane_id, dom, cc_by_dom.get(dom, "US"), sidx, buf)
        buf.clear()

    elapsed_m = (time.time() - start_ts) / 60.0
    logger.info("[%s] Finished work-stealing session: slices=%d | rows=%d | elapsed=%.1fm",
                worker_id, total_slices, total_rows, elapsed_m)


if __name__ == "__main__":
    main()
