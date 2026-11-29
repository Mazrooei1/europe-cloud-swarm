import argparse
import csv
import hashlib
import json
import sqlite3
import subprocess
import time
from collections import Counter
from pathlib import Path

def md5_file(p: Path) -> str:
    h = hashlib.md5()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rclone-root", default="gdrive:Global_Project_Brochures_Database")
    ap.add_argument("--work-dir", default="/tmp/brochure_consolidate")
    args = ap.parse_args()

    work = Path(args.work_dir)
    work.mkdir(parents=True, exist_ok=True)
    meta_dir = work / "meta"
    meta_dir.mkdir(parents=True, exist_ok=True)

    # Pull all lane ledgers + all per-project extracted_data.json files
    subprocess.run(
        ["rclone", "copy", f"{args.rclone_root}/_master", str(meta_dir), "--include", "lane_*_ledger.jsonl"],
        check=False,
    )
    extracted_dir = work / "extracted"
    extracted_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        [
            "rclone", "copy", args.rclone_root, str(extracted_dir),
            "--include", "extracted_data.json",
            "--transfers", "16", "--checkers", "16",
        ],
        check=False,
    )

    sq_path = work / "brochures_master.sqlite"
    if sq_path.exists():
        sq_path.unlink()
    conn = sqlite3.connect(str(sq_path))
    conn.execute("PRAGMA journal_mode = WAL;")

    conn.executescript("""
        CREATE TABLE extraction_ledger (
            project_id TEXT PRIMARY KEY,
            rank INTEGER,
            lane INTEGER,
            project_name TEXT,
            developer_name TEXT,
            country TEXT,
            total_listings INTEGER,
            status TEXT,
            pdfs_downloaded INTEGER,
            unit_typologies_extracted INTEGER,
            room_dimensions_extracted INTEGER,
            md5_verified INTEGER,
            gdrive_folder TEXT,
            processed_at_utc TEXT
        );
        CREATE TABLE brochure_files (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            project_id TEXT,
            project_name TEXT,
            developer_name TEXT,
            country TEXT,
            doc_type TEXT,
            source_url TEXT,
            filename TEXT,
            page_count INTEGER,
            ocr_pages_count INTEGER,
            size_bytes INTEGER,
            md5 TEXT
        );
        CREATE TABLE unit_typologies (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            project_id TEXT,
            project_name TEXT,
            developer_name TEXT,
            country TEXT,
            unit_type_name TEXT,
            property_type TEXT,
            bedrooms INTEGER,
            ground_floor_sqft REAL,
            first_floor_sqft REAL,
            second_floor_sqft REAL,
            total_bua_sqft REAL,
            total_bua_sqm REAL,
            plot_area_sqft REAL,
            floor_plan_images TEXT
        );
        CREATE TABLE room_dimensions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            project_id TEXT,
            unit_type_name TEXT,
            floor_level TEXT,
            room_name TEXT,
            width_m REAL,
            length_m REAL,
            page INTEGER
        );
        CREATE TABLE connectivity_landmarks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            project_id TEXT,
            drive_time_minutes INTEGER,
            landmark TEXT,
            page INTEGER
        );
        CREATE TABLE amenities (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            project_id TEXT,
            category TEXT,
            detail TEXT,
            page INTEGER
        );
        CREATE TABLE developer_contacts (
            project_id TEXT PRIMARY KEY,
            developer_name TEXT,
            emails TEXT,
            phones TEXT,
            websites TEXT,
            social_handles TEXT
        );
    """)

    status_counts = Counter()
    ledger_rows = {}
    for lf in sorted(meta_dir.glob("lane_*_ledger.jsonl")):
        for line in lf.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                r = json.loads(line)
                ledger_rows[r["project_id"]] = r
            except Exception:
                continue

    l_batch = []
    for r in ledger_rows.values():
        status_counts[r.get("status", "unknown")] += 1
        l_batch.append((
            r["project_id"], r.get("rank"), r.get("lane"), r.get("project_name"),
            r.get("developer_name"), r.get("country"), r.get("total_listings"),
            r.get("status"), r.get("pdfs_downloaded", 0), r.get("unit_typologies_extracted", 0),
            r.get("room_dimensions_extracted", 0), 1 if r.get("md5_verified") else 0,
            r.get("gdrive_folder", ""), r.get("processed_at_utc", ""),
        ))
    conn.executemany("INSERT OR REPLACE INTO extraction_ledger VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", l_batch)

    b_batch, u_batch, rm_batch, cn_batch, am_batch, ct_batch = [], [], [], [], [], []
    for jf in sorted(extracted_dir.rglob("extracted_data.json")):
        try:
            d = json.loads(jf.read_text(encoding="utf-8"))
        except Exception:
            continue
        pid = d.get("project_id", "")
        pname = d.get("project_name", "")
        dname = d.get("developer_name", "")
        ctry = d.get("country", "")
        all_emails, all_phones, all_webs, all_socs = set(), set(), set(), set()

        for b in d.get("brochures", []):
            pf = b.get("pdf_file") or {}
            b_batch.append((
                pid, pname, dname, ctry, b.get("doc_type", ""), b.get("source_url", ""),
                pf.get("filename", ""), pf.get("page_count", 0), pf.get("ocr_pages_count", 0),
                pf.get("size_bytes", 0), pf.get("md5", ""),
            ))
            for u in b.get("unit_typologies", []):
                u_batch.append((
                    pid, pname, dname, ctry, u.get("unit_type_name"), u.get("property_type"),
                    u.get("bedrooms"), u.get("ground_floor_sqft"), u.get("first_floor_sqft"),
                    u.get("second_floor_sqft"), u.get("total_bua_sqft"), u.get("total_bua_sqm"),
                    u.get("plot_area_sqft"), ", ".join(u.get("floor_plan_images", [])),
                ))
            for rm in b.get("room_dimensions", []):
                rm_batch.append((
                    pid, rm.get("unit_type_name"), rm.get("floor_level"), rm.get("room_name"),
                    rm.get("width_m"), rm.get("length_m"), rm.get("page"),
                ))
            for cn in b.get("connectivity_landmarks", []):
                cn_batch.append((pid, cn.get("drive_time_minutes"), cn.get("landmark"), cn.get("page")))
            for am in b.get("amenities", []):
                am_batch.append((pid, am.get("category"), am.get("detail"), am.get("page")))
            dc = b.get("developer_contacts") or {}
            all_emails.update(dc.get("emails", []))
            all_phones.update(dc.get("phones", []))
            all_webs.update(dc.get("websites", []))
            all_socs.update(dc.get("social_handles", []))

        ct_batch.append((
            pid, dname, ", ".join(sorted(all_emails)), ", ".join(sorted(all_phones)),
            ", ".join(sorted(all_webs)), ", ".join(sorted(all_socs)),
        ))

    conn.executemany("INSERT INTO brochure_files(project_id,project_name,developer_name,country,doc_type,source_url,filename,page_count,ocr_pages_count,size_bytes,md5) VALUES (?,?,?,?,?,?,?,?,?,?,?)", b_batch)
    conn.executemany("INSERT INTO unit_typologies(project_id,project_name,developer_name,country,unit_type_name,property_type,bedrooms,ground_floor_sqft,first_floor_sqft,second_floor_sqft,total_bua_sqft,total_bua_sqm,plot_area_sqft,floor_plan_images) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", u_batch)
    conn.executemany("INSERT INTO room_dimensions(project_id,unit_type_name,floor_level,room_name,width_m,length_m,page) VALUES (?,?,?,?,?,?,?)", rm_batch)
    conn.executemany("INSERT INTO connectivity_landmarks(project_id,drive_time_minutes,landmark,page) VALUES (?,?,?,?)", cn_batch)
    conn.executemany("INSERT INTO amenities(project_id,category,detail,page) VALUES (?,?,?,?)", am_batch)
    conn.executemany("INSERT OR REPLACE INTO developer_contacts VALUES (?,?,?,?,?,?)", ct_batch)
    conn.commit()
    conn.close()

    # Export CSVs
    csv_master = work / "brochures_master.csv"
    with csv_master.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["project_id", "rank", "lane", "project_name", "developer_name", "country", "total_listings", "status", "pdfs_downloaded", "unit_typologies", "room_dimensions", "md5_verified", "gdrive_folder", "processed_at_utc"])
        w.writerows(l_batch)

    csv_units = work / "unit_typologies.csv"
    with csv_units.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["project_id", "project_name", "developer_name", "country", "unit_type_name", "property_type", "bedrooms", "ground_floor_sqft", "first_floor_sqft", "second_floor_sqft", "total_bua_sqft", "total_bua_sqm", "plot_area_sqft", "floor_plan_images"])
        w.writerows(u_batch)

    summary = {
        "consolidated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "target_queue_size": 53539,
        "projects_processed": len(ledger_rows),
        "status_breakdown": dict(status_counts),
        "brochure_files_archived": len(b_batch),
        "unit_typologies_extracted": len(u_batch),
        "room_dimensions_extracted": len(rm_batch),
        "connectivity_landmarks_extracted": len(cn_batch),
        "amenities_extracted": len(am_batch),
        "master_sqlite_md5": md5_file(sq_path),
    }
    sum_path = work / "extraction_audit_summary.json"
    sum_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))

    master_remote = f"{args.rclone_root}/_master"
    for p in (sq_path, csv_master, csv_units, sum_path):
        subprocess.run(["rclone", "copyto", str(p), f"{master_remote}/{p.name}"], check=True)
    print(f"Uploaded master consolidated deliverables to {master_remote}")

if __name__ == "__main__":
    main()
