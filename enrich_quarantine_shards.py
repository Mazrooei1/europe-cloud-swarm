"""
Phase 1 Zero-Rework Offline Quarantine Enricher (0 Target Website HTTP Requests).
Pulls existing SQLite shards for QUARANTINE (<85%) portals from Google Drive,
recovers missing fields from already-scraped title/description text, performs
cross-shard E.164 phone propagation across agent_name & brokerage_name,
re-computes price_usd / area_sqft / price_per_sqft, re-scores the 12-column
quality scorecard, and re-uploads MD5-verified deliverables.
"""

import argparse
import json
import logging
import re
import shutil
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from cloud_schema import COUNTRY_META, export_shard_deliverables, normalize_phone_e164
from universal_cloud_worker_v3 import compute_db_quality_scorecard, rclone_cmd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("offline_quarantine_enricher")

# Multilingual regex extractors for title + description
RE_BEDS = re.compile(
    r"\b(\d{1,2})\s*(?:bed(?:room)?s?|br\b|bhk|chambre?s?|pi[eè]ce?s?|zimmer|dormitorio?s?|quarto?s?|poko[ji]|ph[òo]ng\s*ng[ủu]|комн|спал)\b",
    re.I,
)
RE_BATHS = re.compile(
    r"\b(\d{1,2}(?:\.5)?)\s*(?:bath(?:room)?s?|wc\b|salle?s?\s*de\s*bain|badezimmer|ba[ñn]o?s?|banheiro?s?|ph[òo]ng\s*t[ắa]m|сануз)\b",
    re.I,
)
RE_AREA_SQM = re.compile(
    r"\b(\d{2,5}(?:[.,]\d{1,2})?)\s*(?:m2|m²|sqm|sq\.?\s*m|м2|м²|mét\s*vuông)\b",
    re.I,
)
RE_PHONE = re.compile(r"(\+?\d[\d\s\-\(\)\.]{7,16}\d)")


def _extract_from_text(title: str, desc: str, cc: str) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[str]]:
    text = f"{title or ''} {desc or ''}"
    beds = baths = area = phone = None
    m = RE_BEDS.search(text)
    if m:
        val = float(m.group(1))
        if 0 < val <= 20:
            beds = val
    m = RE_BATHS.search(text)
    if m:
        val = float(m.group(1))
        if 0 < val <= 20:
            baths = val
    m = RE_AREA_SQM.search(text)
    if m:
        try:
            val = float(m.group(1).replace(",", "."))
            if 8.0 <= val <= 500000.0:
                area = val
        except ValueError:
            pass
    m = RE_PHONE.search(text)
    if m:
        phone = normalize_phone_e164(m.group(1), cc)
    return beds, baths, area, phone


def enrich_portal(domain: str, cc: str, tier: str, work_root: Path) -> Dict[str, object]:
    remote_portal = f"gdrive:Global_Cloud_Swarm_Exports/{tier}/{domain}"
    pdir = work_root / domain
    if pdir.exists():
        shutil.rmtree(pdir)
    pdir.mkdir(parents=True, exist_ok=True)

    logger.info("[%s] Pulling SQLite shards from %s ...", domain, remote_portal)
    rclone_cmd(["copy", remote_portal, str(pdir), "--include", "shard_*/*.sqlite", "--include", "portal_totals.json", "--transfers", "8"], check=False)

    sqlite_files = sorted(pdir.glob("shard_*/*.sqlite"))
    if not sqlite_files:
        logger.warning("[%s] No SQLite shards found under %s", domain, remote_portal)
        return {"domain": domain, "status": "NO_SHARDS"}

    # Pass 1: Build cross-shard agent_name & brokerage_name -> E.164 phone dictionary
    agent_phones: Dict[str, str] = {}
    broker_phones: Dict[str, str] = {}
    for sf in sqlite_files:
        conn = sqlite3.connect(str(sf), timeout=30)
        for aname, ph in conn.execute(
            "SELECT agent_name, agent_phone FROM items WHERE agent_name IS NOT NULL AND agent_name != '' AND agent_phone IS NOT NULL AND agent_phone != ''"
        ):
            agent_phones.setdefault(aname.strip(), ph.strip())
        for bname, ph in conn.execute(
            "SELECT brokerage_name, agent_phone FROM items WHERE brokerage_name IS NOT NULL AND brokerage_name != '' AND agent_phone IS NOT NULL AND agent_phone != ''"
        ):
            broker_phones.setdefault(bname.strip(), ph.strip())
        conn.close()

    logger.info("[%s] Cross-shard phone directory: %d agents, %d brokerages across %d shards",
                domain, len(agent_phones), len(broker_phones), len(sqlite_files))

    fx = COUNTRY_META.get(cc, ("", "USD", "+1", 1.0))[3]
    total_rows = 0
    total_updated = 0
    weighted_acc_num = 0.0
    last_verdict = "QUARANTINE"

    # Pass 2: Enrich each shard & re-export MD5-verified deliverables
    for idx, sf in enumerate(sqlite_files, 1):
        shard_dir = sf.parent
        shard_name = shard_dir.name
        conn = sqlite3.connect(str(sf), timeout=30)
        conn.execute("PRAGMA journal_mode=WAL;")
        cur = conn.cursor()

        rows = cur.execute(
            "SELECT item_id, title, description, bedrooms, bathrooms, area_sqm, area_sqft, price_local, price_usd, agent_name, brokerage_name, agent_phone FROM items"
        ).fetchall()

        updates: List[Tuple] = []
        for r in rows:
            item_id, title, desc, beds, baths, area_sqm, area_sqft, price_local, price_usd, aname, bname, ph = r
            changed = False
            if beds is None or baths is None or area_sqm is None or not ph:
                e_beds, e_baths, e_area, e_ph = _extract_from_text(title, desc, cc)
                if beds is None and e_beds is not None:
                    beds = e_beds
                    changed = True
                if baths is None and e_baths is not None:
                    baths = e_baths
                    changed = True
                if area_sqm is None and e_area is not None:
                    area_sqm = e_area
                    area_sqft = round(area_sqm * 10.7639, 2)
                    changed = True
                if not ph and e_ph:
                    ph = e_ph
                    changed = True

            # Cross-shard contact backfill
            if not ph and aname and aname.strip() in agent_phones:
                ph = agent_phones[aname.strip()]
                changed = True
            if not ph and bname and bname.strip() in broker_phones:
                ph = broker_phones[bname.strip()]
                changed = True

            # Recompute derived numeric columns
            if price_local is not None and price_usd is None:
                price_usd = round(float(price_local) * fx, 2)
                changed = True
            if area_sqm is not None and area_sqft is None:
                area_sqft = round(float(area_sqm) * 10.7639, 2)
                changed = True
            ppsf = round(price_usd / area_sqft, 2) if (price_usd and area_sqft and area_sqft > 0) else None

            if changed:
                updates.append((beds, baths, area_sqm, area_sqft, price_usd, ppsf, ph, item_id))

        if updates:
            cur.executemany(
                "UPDATE items SET bedrooms=?, bathrooms=?, area_sqm=?, area_sqft=?, price_usd=?, price_per_sqft=?, agent_phone=? WHERE item_id=?",
                updates,
            )
            conn.commit()
            total_updated += len(updates)
        conn.close()

        scorecard = compute_db_quality_scorecard(sf, domain)
        summary = export_shard_deliverables(
            db_path=sf,
            out_dir=shard_dir,
            portal_domain=domain,
            shard_index=idx,
            extra_meta={
                "country_code": cc,
                "engine": "offline_enriched_v1",
                "shard_name": shard_name,
                "rows_enriched_offline": len(updates),
                "quality_scorecard": scorecard,
            },
        )
        s_rows = summary["total_listings"]
        total_rows += s_rows
        weighted_acc_num += scorecard["available_field_accuracy_pct"] * s_rows
        last_verdict = scorecard["verdict"]

        logger.info(
            "[%s] %s enriched (%d/%d rows updated) -> acc=%.1f%% verdict=%s",
            domain, shard_name, len(updates), s_rows, scorecard["available_field_accuracy_pct"], last_verdict,
        )
        rclone_cmd(["copy", "--checksum", str(shard_dir), f"{remote_portal}/{shard_name}"], check=True)
        rclone_cmd(["check", str(shard_dir), f"{remote_portal}/{shard_name}"], check=False)

    final_acc = round(weighted_acc_num / total_rows, 2) if total_rows else 0.0
    final_verdict = "PASS" if final_acc >= 85.0 else "QUARANTINE"
    pt_path = pdir / "portal_totals.json"
    pt_data = json.loads(pt_path.read_text(encoding="utf-8")) if pt_path.exists() else {}
    pt_data.update({
        "portal_domain": domain,
        "country_code": cc,
        "total_listings": total_rows,
        "shards_uploaded": len(sqlite_files),
        "available_field_accuracy_pct": final_acc,
        "verdict": final_verdict,
        "offline_enriched_rows": total_updated,
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
    })
    pt_path.write_text(json.dumps(pt_data, indent=2), encoding="utf-8")
    rclone_cmd(["copyto", "--checksum", str(pt_path), f"{remote_portal}/portal_totals.json"], check=False)

    shutil.rmtree(pdir, ignore_errors=True)
    return {"domain": domain, "rows": total_rows, "updated": total_updated, "accuracy_pct": final_acc, "verdict": final_verdict}


def main() -> None:
    parser = argparse.ArgumentParser(description="Zero-HTTP Offline Quarantine Shard Enricher")
    parser.add_argument("--domain", required=True)
    parser.add_argument("--country-code", required=True)
    parser.add_argument("--tier", default="portals_v4", choices=["portals_v3", "portals_v4"])
    parser.add_argument("--work-dir", default="/tmp/enrich_work")
    args = parser.parse_args()
    res = enrich_portal(args.domain.strip().lower(), args.country_code.strip().upper(), args.tier, Path(args.work_dir))
    logger.info("ENRICHMENT RESULT: %s", json.dumps(res))


if __name__ == "__main__":
    main()
