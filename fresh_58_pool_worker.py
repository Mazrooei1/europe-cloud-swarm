#!/usr/bin/env python3
"""
Fresh-Only Unscraped Portals Rollover Worker (v5 Zero-DOM + v4.5 Fallback)
==========================================================================
Exclusively targets NEVER-SCRAPED (0-row) Phase 2 & Phase 3 portals.
Prioritizes 5 Hetzner-verified ultra-fast v5 search-grid / JSON API adapters
(gumtree, boligsiden, ss_lv, immoweb, index_hr — 30-90 listings/req, <70MB RAM).
Enforces strict pre-flight Zero-Rework guard against legacy Drive archives.
"""
import argparse
import logging
import subprocess
import sys
import time
from typing import List, Tuple

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] fresh_58_rollover: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("fresh_58_rollover")

# Tuple: (engine, adapter, domain, cc, capacity, workers, slice_budget_min, jitter)
# Sequential one-portal-at-a-time rich-field re-run (all 124 Hetzner lanes focus on Portal #1, then #2, ...)
HETZNER_FRESH_QUEUE: List[Tuple[str, str, str, str, int, int, int, float]] = [
    ("v5", "boligsiden", "boligsiden.dk", "DK",  180000, 8, 45, 0.05),
    ("v5", "immoweb",    "immoweb.be",    "BE",  160000, 8, 55, 0.08),
    ("v5", "ss_lv",      "ss.lv",         "LV",  180000, 8, 45, 0.05),
    ("v5", "gumtree",    "gumtree.com",   "GB", 1200000, 8, 80, 0.08),
    ("v5", "index_hr",   "index.hr",      "HR",  135000, 8, 45, 0.05),
]

GITHUB_FRESH_QUEUE: List[Tuple[str, str, str, str, int, int, int, float]] = [
    ("v5", "gumtree",    "gumtree.com",   "GB", 1200000, 10, 110, 0.05),
    ("v5", "immoweb",    "immoweb.be",    "BE",  160000, 10,  70, 0.05),
    ("v5", "boligsiden", "boligsiden.dk", "DK",  180000, 10,  60, 0.05),
]


def portal_already_scraped_before_run(domain: str) -> bool:
    """Zero-Rework guard: skip any portal that already has legacy archives in portals/ or portals_v3/."""
    for folder in ("portals", "portals_v3"):
        try:
            out = subprocess.check_output(
                ["rclone", "lsf", "--files-only", "--max-depth", "1", f"gdrive:Global_Cloud_Swarm_Exports/{folder}/{domain}"],
                stderr=subprocess.DEVNULL,
                timeout=12,
            ).decode(errors="ignore")
            if any(line.strip().endswith((".jsonl", ".jsonl.gz", ".csv", ".sqlite")) for line in out.splitlines()):
                return True
        except Exception:
            continue
    return False


def main() -> None:
    parser = argparse.ArgumentParser(description="Fresh-Only Never-Scraped Portals Rollover Worker")
    parser.add_argument("--pool", choices=["hetzner", "github"], required=True)
    parser.add_argument("--lane-id", type=int, required=True)
    parser.add_argument("--num-lanes", type=int, required=True)
    parser.add_argument("--max-minutes", type=int, default=290)
    parser.add_argument("--shard-size", type=int, default=50000)
    args = parser.parse_args()

    queue = GITHUB_FRESH_QUEUE if args.pool == "github" else HETZNER_FRESH_QUEUE
    start_ts = time.time()
    deadline_ts = start_ts + args.max_minutes * 60
    n_q = len(queue)

    # One portal at a time: ALL lanes start together on index 0, then move sequentially to 1 -> 2 -> 3 -> 4
    ordered = list(range(n_q))

    logger.info(
        "[pool=%s lane=%d/%d] Starting ONE-PORTAL-AT-A-TIME rich v5 run across %d portals (budget=%dm, first=%s)",
        args.pool, args.lane_id, args.num_lanes, n_q, args.max_minutes, queue[0][2],
    )

    processed = 0
    for idx in ordered:
        rem_sec = deadline_ts - time.time()
        if rem_sec < 120:
            logger.info("[lane=%d] Soft time budget reached (%.0fs left). Exiting cleanly.", args.lane_id, rem_sec)
            break
        engine, adapter, domain, cc, cap, workers, slice_min, jitter = queue[idx]
        if portal_already_scraped_before_run(domain):
            logger.info("[lane=%d/%d] SKIP %s — already exists in legacy Drive archive.", args.lane_id, args.num_lanes, domain)
            continue
        budget_min = max(3, min(slice_min, int(rem_sec // 60)))
        dest = f"gdrive:Global_Cloud_Swarm_Exports/portals_v4/{domain}"
        if engine == "v5":
            cmd = [
                sys.executable, "universal_api_worker_v5.py",
                "--adapter", adapter,
                "--domain", domain,
                "--country-code", cc,
                "--capacity", str(cap),
                "--partition-id", str(args.lane_id),
                "--num-partitions", str(args.num_lanes),
                "--workers", str(workers),
                "--early-abort-acc", "40",
                "--ignore-ledger",
                "--ignore-checkpoint",
                "--shard-size", str(args.shard_size),
                "--batch-size", "2000",
                "--max-minutes", str(budget_min),
                "--rclone-dest", dest,
            ]
            if jitter > 0:
                cmd.extend(["--jitter", f"{jitter:.2f}"])
        else:
            cmd = [
                sys.executable, "universal_cloud_worker_v4.py",
                "--domain", domain,
                "--country-code", cc,
                "--capacity", str(cap),
                "--partition-id", str(args.lane_id),
                "--num-partitions", str(args.num_lanes),
                "--workers", str(workers),
                "--relaxed-url-filter",
                "--shard-size", str(args.shard_size),
                "--batch-size", "2000",
                "--max-minutes", str(budget_min),
                "--rclone-dest", dest,
            ]
        t0 = time.time()
        logger.info(
            "[lane=%d/%d] >>> Fresh %s/%s %s (%s, cap=%d, budget=%dm, rem=%dm)",
            args.lane_id, args.num_lanes, engine, adapter, domain, cc, cap, budget_min, int(rem_sec // 60),
        )
        try:
            rc = subprocess.call(cmd)
        except Exception as exc:
            logger.warning("[lane=%d/%d] Error on %s: %s", args.lane_id, args.num_lanes, domain, exc)
            rc = 1
        processed += 1
        logger.info(
            "[lane=%d/%d] <<< Finished %s in %.1fs (rc=%d) | fresh_processed=%d/%d",
            args.lane_id, args.num_lanes, domain, time.time() - t0, rc, processed, n_q,
        )

    logger.info(
        "[pool=%s lane=%d/%d] Fresh-only v5 session complete: %d portals in %.1f min.",
        args.pool, args.lane_id, args.num_lanes, processed, (time.time() - start_ts) / 60.0,
    )


if __name__ == "__main__":
    main()
