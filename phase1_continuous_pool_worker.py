#!/usr/bin/env python3
"""
Phase 1 Continuous Rollover Pool Worker (Zero-Idle Occupancy Engine)
====================================================================
Runs inside each of the 125 Hetzner lanes (or 20 GitHub-hosted lanes) for the
full soft time budget (default 290 min).

Why this eliminates occupancy drops:
  1. Every lane starts on a primary lowest-% Phase 1 portal.
  2. The instant that portal finishes (or hits a rate-limit/empty sitemap),
     the SAME runner process immediately rolls over to the next <85% Phase 1
     portal in the prioritized queue — zero runner exits, zero idle gaps.
  3. Uses upgraded v4.5 (--relaxed-url-filter + URL-level sharding + --force-restart)
     and v5.1 JSON API adapters (marktplaats, magicbricks, fourzida) so every
     minute produces high-volume verified shards on Google Drive.
"""
import argparse
import logging
import subprocess
import sys
import time
from typing import List, Tuple

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] phase1_rollover: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("phase1_rollover")

# Tuple: (engine, adapter, domain, cc, capacity, workers, slice_budget_min)
# Ordered from lowest % achieved upward across Phase 1 (<85% portals),
# anchored by multi-million Hetzner-reachable portals so lanes NEVER run dry.
HETZNER_QUEUE: List[Tuple[str, str, str, str, int, int, int]] = [
    ("v4", "v4",          "reality.sk",           "SK",  243000, 16, 25),
    ("v4", "v4",          "citymax-gt.com",       "GT",  105000, 16, 25),
    ("v4", "v4",          "houseinrwanda.com",    "RW",   55000, 16, 25),
    ("v4", "v4",          "place.ge",             "GE",  351000, 20, 35),
    ("v4", "v4",          "athome.co.jp",         "JP", 1200000, 24, 60),
    ("v4", "v4",          "mubawab.tn",           "TN",   95000,  6, 30),
    ("v4", "v4",          "mubawab.ma",           "MA",   95000,  6, 30),
    ("v4", "v4",          "2dehands.be",          "BE",  135000, 20, 35),
    ("v4", "v4",          "bayut.jo",             "JO",   71000, 20, 25),
    ("v5", "marktplaats", "marktplaats.nl",       "NL", 1900000,  8, 60),
    ("v4", "v4",          "hitad.lk",             "LK",  350000, 20, 35),
    ("v4", "v4",          "propertybook.co.zw",   "ZW",   74000, 16, 25),
    ("v4", "v4",          "nehnutelnosti.sk",     "SK",  180000, 20, 35),
    ("v4", "v4",          "blocket.se",           "SE",  135000, 20, 35),
    ("v4", "v4",          "finn.no",              "NO",  350000, 20, 45),
    ("v4", "v4",          "kleinanzeigen.de",     "DE", 2500000, 24, 75),
    ("v4", "v4",          "immobilienscout24.at", "AT",   95000, 16, 30),
    ("v4", "v4",          "corotos.com.do",       "DO",  105000, 16, 30),
    ("v5", "fourzida",    "4zida.rs",             "RS",  243000,  8, 30),
]

GITHUB_QUEUE: List[Tuple[str, str, str, str, int, int, int]] = [
    ("v4", "v4",          "xe.gr",            "GR",  135000, 24, 55),
    ("v5", "magicbricks", "magicbricks.com",  "IN", 1200000,  8, 120),
    ("v4", "v4",          "kleinanzeigen.de", "DE", 2500000, 24, 90),
]


def build_cmd(
    engine: str,
    adapter: str,
    domain: str,
    cc: str,
    capacity: int,
    workers: int,
    part_id: int,
    num_parts: int,
    budget_min: int,
    shard_size: int,
) -> List[str]:
    dest = f"gdrive:Global_Cloud_Swarm_Exports/portals_v4/{domain}"
    if engine == "v5":
        return [
            sys.executable, "universal_api_worker_v5.py",
            "--adapter", adapter,
            "--domain", domain,
            "--country-code", cc,
            "--capacity", str(capacity),
            "--partition-id", str(part_id),
            "--num-partitions", str(num_parts),
            "--workers", str(workers),
            "--early-abort-acc", "40",
            "--ignore-ledger",
            "--shard-size", str(shard_size),
            "--batch-size", "10000",
            "--max-minutes", str(budget_min),
            "--rclone-dest", dest,
        ]
    return [
        sys.executable, "universal_cloud_worker_v4.py",
        "--domain", domain,
        "--country-code", cc,
        "--capacity", str(capacity),
        "--partition-id", str(part_id),
        "--num-partitions", str(num_parts),
        "--workers", str(workers),
        "--force-restart",
        "--relaxed-url-filter",
        "--shard-size", str(shard_size),
        "--batch-size", "10000",
        "--max-minutes", str(budget_min),
        "--rclone-dest", dest,
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="Phase 1 Continuous Rollover Pool Worker")
    parser.add_argument("--pool", choices=["hetzner", "github"], required=True)
    parser.add_argument("--lane-id", type=int, required=True)
    parser.add_argument("--num-lanes", type=int, required=True)
    parser.add_argument("--max-minutes", type=int, default=290)
    parser.add_argument("--shard-size", type=int, default=50000)
    args = parser.parse_args()

    queue = HETZNER_QUEUE if args.pool == "hetzner" else GITHUB_QUEUE
    start_ts = time.time()
    deadline_ts = start_ts + args.max_minutes * 60

    # Stagger starting portal across lanes so all top portals run concurrently from minute 0
    # while still prioritizing the lowest-completion portals first!
    n_q = len(queue)
    start_idx = args.lane_id % min(n_q, 10)  # Spread initial wave across top 10 lowest portals
    ordered_indices = list(range(start_idx, n_q)) + list(range(0, start_idx))

    logger.info(
        "[pool=%s lane=%d/%d] Starting continuous rollover across %d Phase 1 portals (budget=%dm, start_portal=%s)",
        args.pool, args.lane_id, args.num_lanes, n_q, args.max_minutes, queue[start_idx][2],
    )

    completed_portals = 0
    for q_idx in ordered_indices:
        rem_sec = deadline_ts - time.time()
        if rem_sec < 120:
            logger.info("[lane=%d] Soft time budget reached (%.0fs left). Exiting cleanly.", args.lane_id, rem_sec)
            break
        engine, adapter, domain, cc, capacity, workers, slice_min = queue[q_idx]
        budget_min = max(3, min(slice_min, int(rem_sec // 60)))
        cmd = build_cmd(
            engine=engine,
            adapter=adapter,
            domain=domain,
            cc=cc,
            capacity=capacity,
            workers=workers,
            part_id=args.lane_id,
            num_parts=args.num_lanes,
            budget_min=budget_min,
            shard_size=args.shard_size,
        )
        t0 = time.time()
        logger.info(
            "[lane=%d/%d] >>> Rolling into %s (%s/%s, cap=%d, budget=%dm, rem=%dm)",
            args.lane_id, args.num_lanes, domain, engine, adapter, capacity, budget_min, int(rem_sec // 60),
        )
        try:
            rc = subprocess.call(cmd)
        except Exception as exc:
            logger.warning("[lane=%d/%d] Subprocess error on %s: %s", args.lane_id, args.num_lanes, domain, exc)
            rc = 1
        dur = time.time() - t0
        completed_portals += 1
        logger.info(
            "[lane=%d/%d] <<< Finished %s in %.1fs (rc=%d) | portals_processed=%d/%d",
            args.lane_id, args.num_lanes, domain, dur, rc, completed_portals, n_q,
        )

    logger.info(
        "[pool=%s lane=%d/%d] Rollover session complete: %d portals processed in %.1f min.",
        args.pool, args.lane_id, args.num_lanes, completed_portals, (time.time() - start_ts) / 60.0,
    )


if __name__ == "__main__":
    main()
