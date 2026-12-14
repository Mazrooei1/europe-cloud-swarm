import csv
import hashlib
import json
import re
import sqlite3
import subprocess
from pathlib import Path

PROJECTS_CSV = Path("/Users/amirahamed/Downloads/Bayut/global_real_estate_projects_analysis/all_real_estate_projects.csv")
PF_DB = Path("/Users/amirahamed/Downloads/Bayut/propertyfinder_db/propertyfinder.db")
UAE_PROJS_CSV = Path("/Users/amirahamed/Desktop/Properties DataBase/UAE_All_Real_Estate_Projects_Master.csv")
UAE_DEVS_CSV = Path("/Users/amirahamed/Desktop/Properties DataBase/UAE_Real_Estate_Developers_Directory.csv")
OUT_DIR = Path("/Users/amirahamed/Downloads/Bayut/europe_cloud_swarm/brochure_engine/data")
OUT_DIR.mkdir(parents=True, exist_ok=True)

CURATED_DEV_URLS = {
    "arada": "https://www.arada.com",
    "emaar properties": "https://properties.emaar.com",
    "emaar": "https://properties.emaar.com",
    "damac properties": "https://www.damacproperties.com",
    "damac": "https://www.damacproperties.com",
    "aldar properties pjsc": "https://www.aldar.com",
    "aldar properties": "https://www.aldar.com",
    "aldar": "https://www.aldar.com",
    "sobha realty": "https://www.sobharealty.com",
    "nakheel": "https://www.nakheel.com",
    "meraas holding": "https://www.meraas.com",
    "meraas": "https://www.meraas.com",
    "binghatti developers": "https://www.binghatti.com",
    "azizi developments": "https://www.azizidevelopments.com",
    "ellington": "https://ellingtonproperties.ae",
    "ellington properties": "https://ellingtonproperties.ae",
    "majid al futtaim": "https://www.majidalfuttaim.com",
    "nshama": "https://nshama.ae",
    "alef group": "https://www.alefgroup.ae",
    "dubai properties": "https://www.dp.ae",
    "samana developers": "https://www.samanadevelopers.com",
    "danube properties": "https://danubeproperties.com",
    "omniyat": "https://www.omniyat.com",
    "imtiaz developments": "https://imtiaz.ae",
    "object 1": "https://object-1.com",
    "rak properties": "https://www.rakproperties.ae",
    "al hamra": "https://www.alhamra.ae",
    "eagle hills": "https://www.eaglehills.com",
    "wasl": "https://www.wasl.ae",
    "wasl properties": "https://www.wasl.ae",
    "meydan": "https://www.meydan.ae",
    "bloom holding": "https://www.bloomholding.com",
    "modon properties": "https://www.modon.com",
    "reportage properties": "https://reportageuae.com",
    "deyaar": "https://www.deyaar.ae",
    "union properties": "https://www.up.ae",
    "diamond developers": "https://www.diamond-developers.ae",
    "roshn": "https://www.roshn.sa",
    "dar al arkan": "https://www.daralarkan.com",
    "retal urban development": "https://www.retal.com.sa",
    "talaat moustafa group (tmg)": "https://www.talaatmoustafa.com",
    "palm hills developments": "https://www.palmhillsdevelopments.com",
    "sodic": "https://sodic.com",
    "mountain view": "https://www.mountainviewegypt.com",
    "emaar misr": "https://www.emaarmisr.com",
    "ora developers": "https://oradevelopers.com",
    "orascom development": "https://www.orascomdh.com",
    "tatweer misr": "https://tatweermisr.com",
    "madinet masr": "https://www.madinetmasr.com",
    "hyde park developments": "https://www.hydeparkdevelopments.com",
    "hassan allam properties": "https://www.hassanallamproperties.com",
    "misr italia properties": "https://www.misritaliaproperties.com",
    "city edge developments": "https://cityedgedevelopments.com",
    "united development company (udc)": "https://www.udcqatar.com",
    "qatari diar": "https://www.qataridiar.com",
    "barwa real estate": "https://www.barwa.com.qa",
    "diyar al muharraq": "https://www.diyar.bh",
    "berkeley group": "https://www.berkeleygroup.co.uk",
    "ballymore": "https://www.ballymoregroup.com",
    "vinhomes": "https://vinhomes.vn",
    "masterise homes": "https://masterisehomes.com",
    "ayala land": "https://www.ayalaland.com.ph",
    "megaworld": "https://www.megaworldcorp.com",
    "dlf": "https://www.dlf.in",
    "lodha group": "https://www.lodhagroup.in",
    "prestige group": "https://www.prestigeconstructions.com",
    "godrej properties": "https://www.godrejproperties.com",
    "sinar mas land": "https://www.sinarmasland.com",
    "sp setia": "https://www.spsetia.com",
    "ecoworld": "https://ecoworld.my",
    "bahria town": "https://bahriatown.com",
}

def norm(s: str) -> str:
    if not s:
        return ""
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9\u0600-\u06ff]+", " ", s.lower())).strip()

def slugify(s: str) -> str:
    s = re.sub(r"[^a-zA-Z0-9]+", "_", (s or "unknown").strip()).strip("_")
    return s[:80] or "unknown"

def clean_url(u: str) -> str:
    if not u:
        return ""
    u = u.strip()
    if u.startswith(("http://", "https://")):
        return u.split()[0].rstrip("|,;")
    if "." in u and " " not in u and not u.startswith(("N/A", "n/a")):
        return "https://" + u.rstrip("|,;")
    return ""

def main():
    # 1. Load PropertyFinder UAE official new_projects URLs (2,976)
    pf_urls = {}
    if PF_DB.exists():
        conn = sqlite3.connect(f"file:{PF_DB}?mode=ro&immutable=1", uri=True)
        for pn, url in conn.execute("SELECT project_name, project_url FROM new_projects").fetchall():
            if pn and url:
                pf_urls[norm(pn)] = url.strip()
        conn.close()

    # 2. Load UAE 11,885 official projects URLs
    uae_proj_urls = {}
    if UAE_PROJS_CSV.exists():
        with UAE_PROJS_CSV.open(encoding="utf-8-sig", errors="replace") as f:
            for r in csv.DictReader(f):
                pn = re.sub(r"\s*\(.*?\)\s*", " ", r.get("project_name_en") or "").strip()
                u = clean_url(r.get("market_intelligence_or_portal_url") or "")
                if pn and u:
                    uae_proj_urls[norm(pn)] = u

    # 3. Load UAE 3,163 official developer websites
    dev_urls = dict(CURATED_DEV_URLS)
    if UAE_DEVS_CSV.exists():
        with UAE_DEVS_CSV.open(encoding="utf-8-sig", errors="replace") as f:
            for r in csv.DictReader(f):
                dn = re.sub(r"\s*[\(\[].*?[\)\]]\s*", " ", r.get("developer_name_en") or "").strip()
                u = clean_url(r.get("website") or "")
                if dn and u and norm(dn) not in dev_urls:
                    dev_urls[norm(dn)] = u

    # 4. Build the 75,562-project continuous queue (from updated 89.24M-row master list)
    out_csv = OUT_DIR / "brochure_queue_75562.csv"
    fields = [
        "rank", "lane", "project_id", "project_name", "developer_name", "country",
        "total_listings", "main_portal", "official_portal_url", "official_developer_url",
        "gdrive_folder_rel", "project_key"
    ]
    total = 0
    with_portal_url = 0
    with_dev_url = 0

    with PROJECTS_CSV.open(encoding="utf-8") as fin, out_csv.open("w", newline="", encoding="utf-8") as fout:
        reader = csv.DictReader(fin)
        writer = csv.writer(fout)
        writer.writerow(fields)
        for row in reader:
            rank = int(row["rank"])
            lane = (rank - 1) % 20  # 20-lane deterministic sharding across full GitHub Actions pool
            pname = row["project_name"].strip()
            dname = row["developer_name"].strip()
            country = row["country"].strip()
            listings = int(row["total_listings"])
            main_portal = row["main_portal"].strip()

            np = norm(pname)
            nd = norm(dname)
            p_url = pf_urls.get(np) or uae_proj_urls.get(np) or ""
            d_url = dev_urls.get(nd) or ""
            if p_url:
                with_portal_url += 1
            if d_url:
                with_dev_url += 1

            pkey = f"{np}||{country.lower()}"
            pid = f"PRJ_{rank:06d}_{hashlib.md5(f'{np}||{country}'.encode()).hexdigest()[:8]}"
            gdrive_rel = f"{slugify(country)}/{slugify(dname)}/{slugify(pname)}"
            writer.writerow([
                rank, lane, pid, pname, dname, country, listings, main_portal,
                p_url, d_url, gdrive_rel, pkey
            ])
            total += 1

    md5_hex = hashlib.md5(out_csv.read_bytes()).hexdigest()
    meta = {
        "total_projects_queued": total,
        "lanes": 20,
        "seeded_with_official_portal_url": with_portal_url,
        "seeded_with_official_developer_url": with_dev_url,
        "queue_csv_bytes": out_csv.stat().st_size,
        "queue_csv_md5": md5_hex,
    }
    meta_path = OUT_DIR / "brochure_queue_meta.json"
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print("BUILT QUEUE:", json.dumps(meta, indent=2))

    # 5. Upload queue CSV + metadata to Google Drive with MD5 check
    remote_dir = "gdrive:Global_Project_Brochures_Database/_master"
    subprocess.run(["rclone", "copyto", str(out_csv), f"{remote_dir}/brochure_queue_75562.csv"], check=True)
    subprocess.run(["rclone", "copyto", str(meta_path), f"{remote_dir}/brochure_queue_meta.json"], check=True)
    # Verify remote MD5
    chk = subprocess.run(["rclone", "md5sum", f"{remote_dir}/brochure_queue_75562.csv"], capture_output=True, text=True, check=True)
    remote_md5 = chk.stdout.strip().split()[0] if chk.stdout.strip() else ""
    assert remote_md5 == md5_hex, f"MD5 mismatch: local={md5_hex} remote={remote_md5}"
    print(f"UPLOADED & 100% MD5 VERIFIED on Google Drive: {remote_md5}")

if __name__ == "__main__":
    main()
