#!/usr/bin/env python3
"""
Phase 2 & Phase 3 Continuous Rollover Pool Worker (Memory-Safe Zero-Idle Engine)
================================================================================
Drives Phase 2 (6.24%, 27.65M cap) and Phase 3 (36.15%, 16.55M cap) toward the
85% Phase 4 unlock gate using Hetzner-direct v5 JSON APIs (<70MB RAM/lane) +
RAM-capped v4.5 streaming sitemap workers (<150MB RAM/lane).
"""
import argparse
import logging
import subprocess
import sys
import time
from typing import List, Tuple

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] phase2_3_rollover: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("phase2_3_rollover")

# Tuple: (engine, adapter, domain, cc, capacity, workers, slice_budget_min, jitter)
# Pruned kijiji.ca (already 154.3%); all Phase 2 v5 adapters are Hetzner-verified HTTP 200 (<70MB RAM/lane).
PHASE2_3_QUEUE: List[Tuple[str, str, str, str, int, int, int, float]] = [
    # --- Phase 2 Mega-Portals (Hetzner-verified v5 JSON/SSR APIs) ---
    ("v5", "mudah",    "mudah.my",               "MY",  351000, 8, 55, 0.15),
    ("v5", "olx_in",   "olx.in",                 "IN", 2400000, 8, 70, 0.15),
    ("v5", "divar",    "divar.ir",               "IR", 1800000, 8, 70, 0.10),
    ("v5", "haraj",    "haraj.com.sa",           "SA", 1500000, 8, 65, 0.10),
    ("v5", "suumo",    "suumo.jp",               "JP", 1900000, 8, 60, 0.05),
    ("v5", "sheypoor", "sheypoor.com",           "IR",  450000, 8, 45, 0.10),
    # --- Top Phase 3 Portals (100% Hetzner-verified HTTP 200 + Live XML Sitemaps) ---
    ("v4", "v4",       "pbazaar.com",            "BD",  351000, 8, 40, 0.0),
    ("v4", "v4",       "myhome.ge",              "GE",  260000, 8, 40, 0.0),
    ("v4", "v4",       "hamrobazaar.com",        "NP",  260000, 8, 40, 0.0),
    ("v4", "v4",       "591.com.tw",             "TW",  260000, 8, 40, 0.0),
    ("v4", "v4",       "wortimmo.lu",            "LU",  243000, 8, 35, 0.0),
    ("v4", "v4",       "storia.ro",              "RO",  243000, 8, 35, 0.0),
    ("v4", "v4",       "uybor.uz",               "UZ",  195000, 8, 35, 0.0),
    ("v4", "v4",       "gharbazar.com",          "NP",  195000, 8, 35, 0.0),
]

# 20 Free GitHub-Hosted Lanes (clean Azure IPs for Phase 2 portals that block Hetzner IPs)
GITHUB_P2_QUEUE: List[Tuple[str, str, str, str, int, int, int, float]] = [
    ("v5", "fotocasa", "fotocasa.es",   "ES",  650000, 10, 90, 0.10),
    ("v5", "olx_in",   "olx.in",        "IN", 2400000, 10, 90, 0.10),
    ("v4", "v4",       "homes.co.jp",   "JP", 1400000, 16, 60, 0.0),
    ("v4", "v4",       "gumtree.com",   "GB", 1200000, 16, 60, 0.0),
]


def portal_already_scraped(domain: str) -> bool:
    """Strict Zero-Rework bandwidth guard: skip any portal that already has data on Google Drive."""
    for folder in ("portals_v4", "portals", "portals_v3"):
        try:
            out = subprocess.check_output(
                ["rclone", "lsf", "--files-only", "--max-depth", "1", f"gdrive:Global_Cloud_Swarm_Exports/{folder}/{domain}"],
                stderr=subprocess.DEVNULL,
                timeout=15,
            ).decode(errors="ignore")
            if any(line.strip().endswith((".jsonl", ".jsonl.gz", ".csv", ".sqlite", "checkpoint.json")) for line in out.splitlines()):
                return True
        except Exception:
            continue
    return False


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
    jitter: float,
) -> List[str]:
    dest = f"gdrive:Global_Cloud_Swarm_Exports/portals_v4/{domain}"
    if engine == "v5":
        cmd = [
            sys.executable, "universal_api_worker_v5.py",
            "--adapter", adapter,
            "--domain", domain,
            "--country-code", cc,
            "--capacity", str(capacity),
            "--partition-id", str(part_id),
            "--num-partitions", str(num_parts),
            "--workers", str(workers),
            "--early-abort-acc", "40",
            "--shard-size", str(shard_size),
            "--batch-size", "2000",
            "--max-minutes", str(budget_min),
            "--rclone-dest", dest,
        ]
        if jitter > 0:
            cmd.extend(["--jitter", f"{jitter:.2f}"])
        return cmd
    return [
        sys.executable, "universal_cloud_worker_v4.py",
        "--domain", domain,
        "--country-code", cc,
        "--capacity", str(capacity),
        "--partition-id", str(part_id),
        "--num-partitions", str(num_parts),
        "--workers", str(workers),
        "--relaxed-url-filter",
        "--shard-size", str(shard_size),
        "--batch-size", "2000",
        "--max-minutes", str(budget_min),
        "--rclone-dest", dest,
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="Phase 2 & 3 Continuous Rollover Pool Worker")
    parser.add_argument("--pool", choices=["hetzner", "github"], default="hetzner")
    parser.add_argument("--lane-id", type=int, required=True)
    parser.add_argument("--num-lanes", type=int, required=True)
    parser.add_argument("--max-minutes", type=int, default=290)
    parser.add_argument("--shard-size", type=int, default=50000)
    args = parser.parse_args()

    queue = GITHUB_P2_QUEUE if args.pool == "github" else PHASE2_3_QUEUE
    start_ts = time.time()
    deadline_ts = start_ts + args.max_minutes * 60
    n_q = len(queue)

    if args.pool == "github":
        start_idx = args.lane_id % n_q
    elif args.lane_id % 5 < 3:
        start_idx = (args.lane_id // 5 * 3 + args.lane_id % 5) % 6
    else:
        start_idx = 6 + (args.lane_id % (n_q - 6))
    ordered_indices = list(range(start_idx, n_q)) + list(range(0, start_idx))

    logger.info(
        "[pool=%s lane=%d/%d] Starting Phase 2 & 3 continuous rollover across %d portals (budget=%dm, start=%s)",
        args.pool, args.lane_id, args.num_lanes, n_q, args.max_minutes, queue[start_idx][2],
    )

    done = 0
    for q_idx in ordered_indices:
        rem_sec = deadline_ts - time.time()
        if rem_sec < 120:
            logger.info("[lane=%d] Soft time budget reached (%.0fs left). Exiting cleanly.", args.lane_id, rem_sec)
            break
        engine, adapter, domain, cc, cap, workers, slice_min, jitter = queue[q_idx]
        if portal_already_scraped(domain):
            logger.info("[lane=%d/%d] SKIP %s — already scraped on Google Drive (Zero-Rework guard).", args.lane_id, args.num_lanes, domain)
            continue
        budget_min = max(3, min(slice_min, int(rem_sec // 60)))
        cmd = build_cmd(
            engine=engine, adapter=adapter, domain=domain, cc=cc, capacity=cap,
            workers=workers, part_id=args.lane_id, num_parts=args.num_lanes,
            budget_min=budget_min, shard_size=args.shard_size, jitter=jitter,
        )
        t0 = time.time()
        logger.info(
            "[lane=%d/%d] >>> Rolling into %s (%s/%s, cap=%d, budget=%dm, rem=%dm)",
            args.lane_id, args.num_lanes, domain, engine, adapter, cap, budget_min, int(rem_sec // 60),
        )
        try:
            rc = subprocess.call(cmd)
        except Exception as exc:
            logger.warning("[lane=%d/%d] Subprocess error on %s: %s", args.lane_id, args.num_lanes, domain, exc)
            rc = 1
        done += 1
        logger.info(
            "[lane=%d/%d] <<< Finished %s in %.1fs (rc=%d) | portals_processed=%d/%d",
            args.lane_id, args.num_lanes, domain, time.time() - t0, rc, done, n_q,
        )

    logger.info(
        "[lane=%d/%d] Phase 2 & 3 rollover complete: %d portals in %.1f min.",
        args.lane_id, args.num_lanes, done, (time.time() - start_ts) / 60.0,
    )


if __name__ == "__main__":
    main()
