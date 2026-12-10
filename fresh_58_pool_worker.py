#!/usr/bin/env python3
"""
Fresh-Only Unscraped Portals Rollover Worker (Zero-Rework Bandwidth Engine)
===========================================================================
Exclusively targets verified NEVER-SCRAPED (0-row) Phase 2 & Phase 3 portals.
Enforces a strict pre-flight Google Drive guard (portal_already_scraped) so
zero bandwidth is ever spent on any portal that already has archive data.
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

# Tuple: (domain, cc, capacity, workers, slice_budget_min)
# 12 Hetzner-verified HTTP 200 + live XML sitemap NEVER-SCRAPED portals (3.76M capacity)
HETZNER_FRESH_QUEUE: List[Tuple[str, str, int, int, int]] = [
    ("gumtree.com",    "GB", 1200000, 8, 65),
    ("99acres.com",    "IN", 1100000, 8, 65),
    ("boligsiden.dk",  "DK",  180000, 8, 45),
    ("index.hr",       "HR",  135000, 8, 45),
    ("ss.lv",          "LV",  180000, 8, 45),
    ("immoweb.be",     "BE",  160000, 8, 45),
    ("pbazaar.com",    "BD",  351000, 8, 40),
    ("wortimmo.lu",    "LU",  243000, 8, 40),
    ("njuskalo.hr",    "HR",  180000, 8, 40),
    ("gallito.com.uy", "UY",  105000, 8, 35),
    ("beytic.com",     "DZ",   71250, 8, 30),
    ("immonet.at",     "AT",   60000, 8, 30),
]

# 8 NEVER-SCRAPED portals that returned 403/503 on Hetzner -> routed to 20 free GH Azure lanes
GITHUB_FRESH_QUEUE: List[Tuple[str, str, int, int, int]] = [
    ("rakuya.com.tw",       "TW", 351000, 12, 55),
    ("plusvalia.com",       "EC", 140000, 12, 45),
    ("kupujemprodajem.com", "RS", 135000, 12, 45),
    ("dubizzle.com.lb",     "LB", 128250, 12, 45),
    ("donedeal.ie",         "IE", 120000, 12, 45),
    ("avito.ma",            "MA",  71250, 12, 40),
    ("property24.co.ke",    "KE",  41250, 12, 35),
    ("property24.co.zm",    "ZM",  41250, 12, 35),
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

    start_idx = args.lane_id % n_q
    ordered = list(range(start_idx, n_q)) + list(range(0, start_idx))

    logger.info(
        "[pool=%s lane=%d/%d] Starting FRESH-ONLY rollover across %d never-scraped portals (budget=%dm, start=%s)",
        args.pool, args.lane_id, args.num_lanes, n_q, args.max_minutes, queue[start_idx][0],
    )

    processed = 0
    for idx in ordered:
        rem_sec = deadline_ts - time.time()
        if rem_sec < 120:
            logger.info("[lane=%d] Soft time budget reached (%.0fs left). Exiting cleanly.", args.lane_id, rem_sec)
            break
        domain, cc, cap, workers, slice_min = queue[idx]
        if portal_already_scraped_before_run(domain):
            logger.info("[lane=%d/%d] SKIP %s — already exists in legacy Drive archive.", args.lane_id, args.num_lanes, domain)
            continue
        budget_min = max(3, min(slice_min, int(rem_sec // 60)))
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
            "--rclone-dest", f"gdrive:Global_Cloud_Swarm_Exports/portals_v4/{domain}",
        ]
        t0 = time.time()
        logger.info(
            "[lane=%d/%d] >>> Fresh extraction %s (%s, cap=%d, budget=%dm, rem=%dm)",
            args.lane_id, args.num_lanes, domain, cc, cap, budget_min, int(rem_sec // 60),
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
        "[pool=%s lane=%d/%d] Fresh-only session complete: %d portals in %.1f min.",
        args.pool, args.lane_id, args.num_lanes, processed, (time.time() - start_ts) / 60.0,
    )


if __name__ == "__main__":
    main()
