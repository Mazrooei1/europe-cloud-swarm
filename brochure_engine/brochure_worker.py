import argparse
import csv
import hashlib
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent))
from portal_directory_harvester import discover_project_pdfs, get_session
from pdf_max_depth_extractor import extract_brochure_max_depth

MAX_PDF_BYTES = 120 * 1024 * 1024  # 120 MB safety cap per brochure PDF

def md5_file(p: Path) -> str:
    h = hashlib.md5()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()

def safe_filename(url: str, doc_type: str, idx: int) -> str:
    name = Path(urlparse(url).path).name
    name = "".join(c if c.isalnum() or c in "._-" else "_" for c in name)
    if not name.lower().endswith(".pdf"):
        name = f"{doc_type}_{idx:02d}.pdf"
    return f"{idx:02d}_{doc_type}_{name[-60:]}"

def download_pdf(url: str, dest: Path) -> bool:
    sess = get_session()
    try:
        r = sess.get(url, timeout=45, allow_redirects=True)
        if r.status_code != 200 or not r.content:
            return False
        if len(r.content) > MAX_PDF_BYTES:
            return False
        if not r.content[:5].startswith(b"%PDF-"):
            return False
        dest.write_bytes(r.content)
        return True
    except Exception:
        return False

def upload_and_verify_md5(local_dir: Path, remote_dir: str) -> tuple[bool, dict]:
    """Uploads local_dir to remote_dir and verifies 100% bitwise MD5 parity for every file."""
    local_md5s = {}
    for f in sorted(local_dir.rglob("*")):
        if f.is_file():
            rel = f.relative_to(local_dir).as_posix()
            local_md5s[rel] = {"bytes": f.stat().st_size, "md5": md5_file(f)}

    manifest_path = local_dir / "manifest_md5.json"
    manifest_path.write_text(json.dumps(local_md5s, indent=2), encoding="utf-8")
    local_md5s["manifest_md5.json"] = {
        "bytes": manifest_path.stat().st_size,
        "md5": md5_file(manifest_path),
    }

    up = subprocess.run(
        ["rclone", "copy", str(local_dir), remote_dir, "--transfers", "8", "--checkers", "8"],
        capture_output=True, text=True,
    )
    if up.returncode != 0:
        return False, {"error": up.stderr[:300]}

    chk = subprocess.run(["rclone", "md5sum", remote_dir], capture_output=True, text=True)
    if chk.returncode != 0:
        return False, {"error": chk.stderr[:300]}

    remote_md5s = {}
    for line in chk.stdout.splitlines():
        parts = line.strip().split(None, 1)
        if len(parts) == 2:
            remote_md5s[parts[1].strip()] = parts[0].strip()

    mismatches = []
    for rel, info in local_md5s.items():
        if remote_md5s.get(rel) != info["md5"]:
            mismatches.append(rel)

    return len(mismatches) == 0, {
        "files_verified": len(local_md5s),
        "mismatches": mismatches,
    }

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lane", type=int, required=True, help="Lane index 0..(num_lanes-1)")
    ap.add_argument("--num-lanes", type=int, default=20, help="Total parallel lanes (default 20 GitHub runners)")
    ap.add_argument("--max-minutes", type=int, default=290, help="Soft runtime budget in minutes")
    ap.add_argument("--max-projects", type=int, default=0, help="Optional project cap for smoke tests (0=unlimited)")
    ap.add_argument("--rclone-root", default="gdrive:Global_Project_Brochures_Database")
    ap.add_argument("--work-dir", default="/tmp/brochure_work")
    args = ap.parse_args()

    t0 = time.time()
    deadline = t0 + args.max_minutes * 60
    work_root = Path(args.work_dir)
    work_root.mkdir(parents=True, exist_ok=True)

    # 1. Sync master 75,562-project queue & ALL existing lane ledgers from Google Drive (zero duplicate work)
    master_remote = f"{args.rclone_root}/_master"
    queue_csv = work_root / "brochure_queue_75562.csv"
    all_ledgers_dir = work_root / "all_ledgers"
    all_ledgers_dir.mkdir(parents=True, exist_ok=True)
    ledger_path = work_root / f"lane_{args.lane}_ledger.jsonl"

    subprocess.run(["rclone", "copyto", f"{master_remote}/brochure_queue_75562.csv", str(queue_csv)], check=True)
    subprocess.run(
        ["rclone", "copy", master_remote, str(all_ledgers_dir), "--include", "lane_*_ledger.jsonl", "--transfers", "16"],
        check=False,
    )
    own_existing = all_ledgers_dir / f"lane_{args.lane}_ledger.jsonl"
    if own_existing.exists():
        shutil.copy2(own_existing, ledger_path)

    import re as _re
    def _norm_key(pname: str, ctry: str) -> str:
        np = _re.sub(r"\s+", " ", _re.sub(r"[^a-z0-9\u0600-\u06ff]+", " ", (pname or "").lower())).strip()
        return f"{np}||{(ctry or '').strip().lower()}"

    done_ids = set()
    done_keys = set()
    for lf in sorted(all_ledgers_dir.glob("lane_*_ledger.jsonl")):
        with lf.open(encoding="utf-8", errors="replace") as f_led:
            for line in f_led:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec_l = json.loads(line)
                    if rec_l.get("project_id"):
                        done_ids.add(rec_l["project_id"])
                    if rec_l.get("project_name"):
                        done_keys.add(_norm_key(rec_l.get("project_name", ""), rec_l.get("country", "")))
                except Exception:
                    pass

    print(f"[Lane {args.lane}] Loaded 75,562 queue. Already processed globally: {len(done_keys):,} unique projects (zero-rework guard active)", flush=True)

    processed_this_run = 0
    found_this_run = 0
    gated_this_run = 0

    def sync_ledger():
        if ledger_path.exists():
            subprocess.run(
                ["rclone", "copyto", str(ledger_path), f"{master_remote}/lane_{args.lane}_ledger.jsonl"],
                check=False,
            )

    with queue_csv.open(encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if (int(row["rank"]) - 1) % args.num_lanes != args.lane:
                continue
            pid = row["project_id"]
            pkey = row.get("project_key") or _norm_key(row["project_name"], row["country"])
            if pid in done_ids or pkey in done_keys:
                continue
            if time.time() >= deadline:
                print(f"[Lane {args.lane}] Soft time budget ({args.max_minutes}m) reached. Exiting cleanly.", flush=True)
                break
            if args.max_projects > 0 and processed_this_run >= args.max_projects:
                print(f"[Lane {args.lane}] Reached max-projects cap ({args.max_projects}).", flush=True)
                break

            pname = row["project_name"]
            dname = row["developer_name"]
            country = row["country"]
            p_url = row["official_portal_url"]
            d_url = row["official_developer_url"]
            gdrive_rel = row["gdrive_folder_rel"]

            disc = discover_project_pdfs(
                project_name=pname,
                developer_name=dname,
                country=country,
                official_portal_url=p_url,
                official_developer_url=d_url,
            )

            ledger_rec = {
                "project_id": pid,
                "rank": int(row["rank"]),
                "lane": args.lane,
                "project_name": pname,
                "developer_name": dname,
                "country": country,
                "total_listings": int(row["total_listings"]),
                "status": disc["status"],
                "pdfs_downloaded": 0,
                "unit_typologies_extracted": 0,
                "room_dimensions_extracted": 0,
                "md5_verified": False,
                "gdrive_folder": "",
                "lead_gated_urls": disc["lead_gated_urls"],
                "processed_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            }

            if disc["status"] == "found":
                proj_dir = work_root / pid
                raw_dir = proj_dir / "raw_pdfs"
                img_dir = proj_dir / "images"
                raw_dir.mkdir(parents=True, exist_ok=True)
                img_dir.mkdir(parents=True, exist_ok=True)

                brochure_extractions = []
                for idx, pinfo in enumerate(disc["pdfs"], 1):
                    fname = safe_filename(pinfo["url"], pinfo["doc_type"], idx)
                    pdf_path = raw_dir / fname
                    if download_pdf(pinfo["url"], pdf_path):
                        # Isolated 25s-timeout subprocess so no malformed/poison PDF can ever hang a runner
                        ext_out = proj_dir / f"_ext_{idx}.json"
                        engine_dir = str(Path(__file__).resolve().parent)
                        py_code = (
                            "import json, sys; from pathlib import Path; "
                            f"sys.path.insert(0, {engine_dir!r}); "
                            "from pdf_max_depth_extractor import extract_brochure_max_depth; "
                            "res = extract_brochure_max_depth(Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], images_out_dir=Path(sys.argv[5]), export_images=True); "
                            "Path(sys.argv[6]).write_text(json.dumps(res, ensure_ascii=False), encoding='utf-8')"
                        )
                        try:
                            sub = subprocess.run(
                                [sys.executable, "-c", py_code, str(pdf_path), pname, dname, country, str(img_dir), str(ext_out)],
                                capture_output=True, text=True, timeout=25,
                            )
                            if sub.returncode == 0 and ext_out.exists():
                                ext = json.loads(ext_out.read_text(encoding="utf-8"))
                                ext_out.unlink(missing_ok=True)
                            else:
                                ext = {"pdf_file": {"filename": pdf_path.name, "size_bytes": pdf_path.stat().st_size, "md5": md5_file(pdf_path)}, "note": "raw_pdf_archived_only"}
                        except subprocess.TimeoutExpired:
                            ext = {"pdf_file": {"filename": pdf_path.name, "size_bytes": pdf_path.stat().st_size, "md5": md5_file(pdf_path)}, "note": "extractor_timeout_25s_raw_pdf_archived"}
                        except Exception as e:
                            ext = {"pdf_file": {"filename": pdf_path.name, "size_bytes": pdf_path.stat().st_size, "md5": md5_file(pdf_path)}, "error": str(e)[:200]}
                        ext["source_url"] = pinfo["url"]
                        ext["doc_type"] = pinfo["doc_type"]
                        ext["source_label"] = pinfo.get("source_label", "")
                        brochure_extractions.append(ext)

                if brochure_extractions:
                    combined = {
                        "project_id": pid,
                        "rank": int(row["rank"]),
                        "project_name": pname,
                        "developer_name": dname,
                        "country": country,
                        "total_listings": int(row["total_listings"]),
                        "main_portal": row["main_portal"],
                        "brochures": brochure_extractions,
                        "extracted_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    }
                    (proj_dir / "extracted_data.json").write_text(
                        json.dumps(combined, indent=2, ensure_ascii=False), encoding="utf-8"
                    )
                    remote_proj_dir = f"{args.rclone_root}/{gdrive_rel}"
                    ok_md5, md5_info = upload_and_verify_md5(proj_dir, remote_proj_dir)
                    ledger_rec["pdfs_downloaded"] = len(brochure_extractions)
                    ledger_rec["unit_typologies_extracted"] = sum(
                        len(b.get("unit_typologies", [])) for b in brochure_extractions
                    )
                    ledger_rec["room_dimensions_extracted"] = sum(
                        len(b.get("room_dimensions", [])) for b in brochure_extractions
                    )
                    ledger_rec["md5_verified"] = ok_md5
                    ledger_rec["gdrive_folder"] = remote_proj_dir
                    if ok_md5:
                        found_this_run += 1
                    else:
                        ledger_rec["status"] = "upload_md5_failed"
                else:
                    ledger_rec["status"] = "pdf_download_failed"

                # Immediate local cleanup to conserve disk space
                shutil.rmtree(proj_dir, ignore_errors=True)
            elif disc["status"] == "lead_gated":
                gated_this_run += 1

            with ledger_path.open("a", encoding="utf-8") as lf:
                lf.write(json.dumps(ledger_rec, ensure_ascii=False) + "\n")

            done_ids.add(pid)
            processed_this_run += 1
            if processed_this_run % 25 == 0:
                sync_ledger()
                print(
                    f"[Lane {args.lane}] processed={processed_this_run:,} | found={found_this_run:,} | gated={gated_this_run:,} | elapsed={(time.time()-t0)/60:.1f}m",
                    flush=True,
                )

    sync_ledger()
    print(
        f"[Lane {args.lane}] DONE: processed={processed_this_run:,} | found={found_this_run:,} | gated={gated_this_run:,} | elapsed={(time.time()-t0)/60:.1f}m",
        flush=True,
    )

if __name__ == "__main__":
    main()
