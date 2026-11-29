"""
Generates the single authoritative Zero-Rework Canonical Extraction Ledger
(global_extraction_ledger.json) across all 327 portals, combining:
  - 18 Monolithic Regional/Portal DBs (DB 01-18)
  - Global Cloud Swarm v3.0 (portals_v3/)
  - Global Cloud Swarm v4.0/v4.5/v5.0 (portals_v4/)
  - Live 327-Portal Azure IP Probe Manifest (portal_probe_manifest_327.json)

Portals marked `freeze: true` are permanently skipped by all future Cloud Swarm
dispatchers and workers to guarantee 0% rework.
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

SCRATCH = Path("/Users/amirahamed/.gemini/antigravity/brain/4204b3dd-0106-4252-8cf4-e4cf3c1d78eb/scratch")
DASHBOARD_DIR = Path("/Users/amirahamed/Downloads/Bayut/global_portal_dashboard")
OUT_LOCAL = Path("/Users/amirahamed/Downloads/Bayut/europe_cloud_swarm/global_extraction_ledger.json")

sys.path.insert(0, str(DASHBOARD_DIR))
try:
    import server as dash_server
    KNOWN_CAP = dash_server.KNOWN_ECOSYSTEM_CAPACITY
except Exception:
    KNOWN_CAP = {}

# Portals already extracted at scale in Monolithic Regional DBs (DB 01-18)
MONOLITHIC_PORTAL_COVERAGE: Dict[str, Dict[str, Any]] = {
    "propertyfinder.ae": {"db": "DB04_propertyfinder_uae", "rows": 85115, "acc": 95.0},
    "bayut.com": {"db": "DB05_bayut_uae", "rows": 217800, "acc": 94.0},
    "dubizzle.com": {"db": "DB06_dubizzle_uae", "rows": 1052920, "acc": 90.0},
    "bayut.sa": {"db": "DB08_bayut_sa", "rows": 51684, "acc": 92.0},
    "propertyfinder.qa": {"db": "DB10_qatar_property", "rows": 52662, "acc": 96.3},
    "propertyfinder.bh": {"db": "DB13_bahrain_property", "rows": 64181, "acc": 88.0},
    "propertyfinder.eg": {"db": "DB14_egypt_property", "rows": 389977, "acc": 90.0},
    "realtor.com": {"db": "DB15_usa_property", "rows": 1133948, "acc": 86.0},
}


def main() -> None:
    manifest = json.loads((SCRATCH / "swarm_v3_v4_telemetry/telemetry/portal_probe_manifest_327.json").read_text())
    swarm = json.loads((SCRATCH / "audit_swarm.json").read_text())

    v3_map = {p["domain"].lower(): p for p in swarm["v3_high_accuracy"]["portals"]}
    v4_map = {p["domain"].lower(): p for p in swarm["v4_v5_turbo_api"]["portals"]}

    portals_out: Dict[str, Dict[str, Any]] = {}
    counts = {"FROZEN_PASS": 0, "FROZEN_MONOLITHIC": 0, "OFFLINE_ENRICH": 0, "EXTRACT_REACHABLE": 0, "WAF_OR_UNREACHABLE": 0}

    for p in manifest["portals"]:
        dom = p["domain"].lower().strip()
        cc = p.get("country_code", "")
        cls = p.get("classification", "UNKNOWN")
        waf = p.get("waf_vendor")
        cap = int(KNOWN_CAP.get(dom, 100_000))

        v3 = v3_map.get(dom)
        v4 = v4_map.get(dom)
        mono = MONOLITHIC_PORTAL_COVERAGE.get(dom)

        # Pick best verified swarm record
        best_swarm = None
        best_tier = None
        if v3 and v4:
            if (v4.get("verdict") == "PASS" and v3.get("verdict") != "PASS") or (
                v4.get("verdict") == v3.get("verdict") and v4["rows"] >= v3["rows"]
            ):
                best_swarm, best_tier = v4, "portals_v4"
            else:
                best_swarm, best_tier = v3, "portals_v3"
        elif v4:
            best_swarm, best_tier = v4, "portals_v4"
        elif v3:
            best_swarm, best_tier = v3, "portals_v3"

        sw_rows = best_swarm["rows"] if best_swarm else 0
        sw_verdict = best_swarm["verdict"] if best_swarm else "NONE"
        sw_acc = best_swarm.get("accuracy_pct") if best_swarm else None
        sw_status = best_swarm.get("status") if best_swarm else "UNSTARTED"

        freeze = False
        action = "EXTRACT_REACHABLE"
        canonical_source = best_tier or "NONE"
        verified_rows = sw_rows

        if mono and mono["rows"] >= sw_rows:
            verified_rows = mono["rows"]
            canonical_source = mono["db"]
            sw_acc = mono["acc"]
            if (cap - mono["rows"]) <= 1000 or "WAF" in cls:
                freeze = True
                action = "FROZEN_MONOLITHIC"
                counts["FROZEN_MONOLITHIC"] += 1
            else:
                action = "EXTRACT_REACHABLE"
                counts["EXTRACT_REACHABLE"] += 1
        elif sw_verdict == "PASS" and sw_status in ("COMPLETED", "CAPACITY_CAP_REVIEW"):
            freeze = True
            action = "FROZEN_PASS"
            counts["FROZEN_PASS"] += 1
        elif sw_verdict == "QUARANTINE" and sw_rows > 0:
            action = "OFFLINE_ENRICH"
            counts["OFFLINE_ENRICH"] += 1
        elif "WAF" in cls or "UNREACHABLE" in cls or cls in ("HTTP_202", "HTTP_401"):
            action = "WAF_OR_UNREACHABLE"
            counts["WAF_OR_UNREACHABLE"] += 1
        else:
            action = "EXTRACT_REACHABLE"
            counts["EXTRACT_REACHABLE"] += 1

        portals_out[dom] = {
            "domain": dom,
            "country_code": cc,
            "capacity": cap,
            "probe_classification": cls,
            "waf_vendor": waf,
            "canonical_source": canonical_source,
            "verified_rows": verified_rows,
            "accuracy_pct": sw_acc,
            "verdict": sw_verdict,
            "status": sw_status,
            "freeze": freeze,
            "next_action": action,
        }

    ledger = {
        "schema_version": "1.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_portals": len(portals_out),
        "summary_counts": counts,
        "portals": portals_out,
    }
    OUT_LOCAL.write_text(json.dumps(ledger, indent=2), encoding="utf-8")
    print(f"Wrote {OUT_LOCAL} ({len(portals_out)} portals)")
    print("Summary counts:", json.dumps(counts, indent=2))


if __name__ == "__main__":
    main()
