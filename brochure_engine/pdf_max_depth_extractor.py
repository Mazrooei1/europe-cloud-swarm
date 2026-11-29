import hashlib
import json
import re
import time
from pathlib import Path
import pymupdf

try:
    import pytesseract
    from PIL import Image
    HAS_OCR = True
except Exception:
    HAS_OCR = False

SQFT_TO_SQM = 0.092903

# Structured regex extractors modeled on official developer brochures (e.g. Masaar Azalea)
DRIVE_TIME_RE = re.compile(
    r"(\d{1,2})\s*(?:min|mins|minutes?)\s*(?:from|to|drive\s+to|away\s+from)\s+([A-Za-z0-9&,'\-/() \n]{4,140}?)(?=\n\s*(?:\d{1,2}\s*min|from\b|$))",
    re.IGNORECASE,
)
FROM_LANDMARK_RE = re.compile(
    r"\bfrom\s+([A-Z][A-Za-z0-9&,'\-/() \n]{3,140}?)(?=\n\s*(?:min|from\b|\d{1,2}\b|[\u0600-\u06ff]|$))",
    re.IGNORECASE,
)
ROAD_RE = re.compile(
    r"\b((?:E\d{2,3}\s*[:\-]?\s*)?(?:Sheikh\s+[A-Za-z ]+\s+Road|Emirates\s+Road|Al\s+[A-Za-z ]+Road|Highway\s+\d+|Motorway\s+[A-Z0-9]+|Boulevard\s+[A-Za-z ]+))\b",
    re.IGNORECASE,
)
FLOOR_AREA_RE = re.compile(
    r"(Ground\s+Floor|First\s+Floor|Second\s+Floor|Third\s+Floor|Basement|Roof\s*Floor|Mezzanine|Total(?:\s+Area|\s+BUA)?|Built[- ]?Up\s+Area|Plot\s+Area)\s*[:\-]\s*([\d,]+(?:\.\d+)?)\s*(sq\.?\s*ft\.?|sq\.?\s*m\.?|m2|sqft|sqm)",
    re.IGNORECASE,
)
UNIT_HEADER_RE = re.compile(
    r"(\b[1-9]\s*(?:Bedroom|Bed|BR|BHK)[^\n]{0,55}(?:Townhouse|Villa|Apartment|Penthouse|Duplex|Mansion|Residence|Suite|Chalet|Loft)(?:\s*[\-–—]\s*[0-9A-Z ]{1,6})?|\bStudio\s+[^\n]{0,45}(?:Apartment|Residence|Suite))",
    re.IGNORECASE,
)
ROOM_DIM_RE = re.compile(
    r"([A-Z][A-Z0-9'/\- ]{2,28})\s+(\d{1,2}\.\d{1,2})\s*[xX×]\s*(\d{1,2}\.\d{1,2})\s*[mM]?\b"
)
PAYMENT_PLAN_RE = re.compile(
    r"\b(\d{1,2}\s*/\s*\d{1,2}(?:\s*/\s*\d{1,2})?)\s*(?:payment\s*plan|post[- ]?handover)?\b",
    re.IGNORECASE,
)
HANDOVER_RE = re.compile(
    r"(?:handover|completion|delivery)\s*[:\-]?\s*(Q[1-4]\s*20\d{2}|20\d{2})",
    re.IGNORECASE,
)
EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b")
PHONE_RE = re.compile(r"(?:\+\d{1,3}[\s\-]?\d{1,4}[\s\-]?\d{3,4}[\s\-]?\d{3,4}|800[\s\-]?[A-Z0-9]{4,10})")
WEBSITE_RE = re.compile(r"\b(?:https?://)?(?:www\.)?[a-z0-9\-]+\.(?:com|ae|sa|eg|qa|bh|om|co\.uk|in|sg|my|vn|ph|id)\b", re.IGNORECASE)
SOCIAL_RE = re.compile(r"(?<![A-Za-z0-9._%+\-])@[A-Za-z0-9_]{3,30}\b")
AMENITY_BULLET_RE = re.compile(r"[•●▪■]\s*([^\n•●▪■]{12,260})")

AMENITY_CATS = [
    ("Green & Nature", ("tree", "woodland", "forest", "park", "garden", "green", "lagoon", "beach", "waterfront")),
    ("Sports & Wellness", ("cycling", "jogging", "gym", "fitness", "pool", "swimming", "sports", "tennis", "padel", "yoga", "spa", "skate")),
    ("Retail & Dining", ("retail", "dining", "mall", "supermarket", "restaurant", "cafe", "food truck", "souk")),
    ("Education & Healthcare", ("school", "nursery", "university", "clinic", "hospital", "medical")),
    ("Smart Home & Security", ("smart home", "gated", "security", "cctv", "access control", "concierge", "parking")),
]

def categorize_amenity(text: str) -> str:
    tl = text.lower()
    for cat, kws in AMENITY_CATS:
        if any(k in tl for k in kws):
            return cat
    return "Community & Lifestyle"

def classify_page_kind(text: str) -> str:
    tl = text.lower()
    if any(k in tl for k in ("ground floor", "first floor", "second floor", "floor plan", "sq. ft.", "sq. m.")):
        return "floor_plans"
    if any(k in tl for k in ("master plan", "unit typology", "site plan", "location map", "corner/end townhouse", "signature villa")):
        return "master_plans"
    return "renders"

def to_sqft(val_str: str, unit_str: str) -> float:
    val = float(val_str.replace(",", ""))
    if "m" in unit_str.lower():
        return round(val / SQFT_TO_SQM, 2)
    return round(val, 2)

def ocr_page_auto_rotate(page, dpi: int = 180) -> str:
    """Runs Tesseract OCR with automatic rotation check (0° and 90°/270° for landscape spreads)."""
    if not HAS_OCR:
        return ""
    pix = page.get_pixmap(dpi=dpi)
    img = Image.frombytes("RGB", [pix.width, pix.height], pix.samples)
    best_txt = ""
    # Try upright first, then 90° CW if upright has few English area/room hits
    for angle in (0, 270, 90):
        candidate_img = img if angle == 0 else img.rotate(angle, expand=True)
        try:
            txt = pytesseract.image_to_string(candidate_img, lang="eng") or ""
        except Exception:
            txt = ""
        if len(txt) > len(best_txt):
            best_txt = txt
        if FLOOR_AREA_RE.search(txt) or ROOM_DIM_RE.search(txt):
            return txt
    return best_txt

def extract_brochure_max_depth(
    pdf_path: Path,
    project_name: str,
    developer_name: str,
    country: str,
    images_out_dir: Path | None = None,
    export_images: bool = True,
    max_render_pages: int = 12,
) -> dict:
    """
    $0/mo Max-Depth PDF Extractor:
    - PyMuPDF vector text & layout extraction on 100% of pages
    - Automatic Tesseract OCR fallback for BOTH scanned pages (<40 chars) AND
      hybrid floor-plan/master-plan pages where areas/dimensions are embedded as images
      (auto-handling rotated 90°/270° landscape brochure spreads).
    - Extracts unit typologies, floor-by-floor sq.ft./sq.m., room dimensions,
      connectivity drive times, major roads, amenities, payment plans,
      handover dates, developer contacts, and sliced PNG assets.
    """
    t0 = time.time()
    doc = pymupdf.open(str(pdf_path))
    page_count = len(doc)
    md5_hex = hashlib.md5(pdf_path.read_bytes()).hexdigest()

    if export_images and images_out_dir:
        for sub in ("master_plans", "floor_plans", "renders"):
            (images_out_dir / sub).mkdir(parents=True, exist_ok=True)

    ocr_pages = 0
    unit_typologies = {}  # key -> dict
    room_dimensions = []
    connectivity = []
    seen_conn = set()
    roads = set()
    amenities = []
    seen_amen = set()
    payment_plans = set()
    handovers = set()
    emails = set()
    phones = set()
    websites = set()
    socials = set()
    exported_images = {"master_plans": [], "floor_plans": [], "renders": []}
    render_saved = 0
    last_unit_header = None

    for pno in range(page_count):
        page = doc[pno]
        text = page.get_text("text") or ""
        page_kind = classify_page_kind(text)

        # Smart OCR trigger:
        # 1) Scanned/image-only page (<40 chars), OR
        # 2) Floor-plan page whose areas/room dimensions are embedded inside raster/outlined layers
        needs_ocr = (len(text.strip()) < 40) or (
            page_kind == "floor_plans" and not FLOOR_AREA_RE.search(text)
        )
        if needs_ocr and HAS_OCR:
            ocr_txt = ocr_page_auto_rotate(page, dpi=180)
            if ocr_txt:
                text = text + "\n" + ocr_txt
                ocr_pages += 1
                page_kind = classify_page_kind(text)

        # 1. Export visual assets (Master Plans, Floor Plans, and top Renders)
        if export_images and images_out_dir:
            should_save = False
            if page_kind in ("master_plans", "floor_plans"):
                should_save = True
            elif page_kind == "renders" and render_saved < max_render_pages and len(page.get_images()) > 0:
                should_save = True
                render_saved += 1
            if should_save:
                dpi = 180 if page_kind in ("master_plans", "floor_plans") else 120
                pix = page.get_pixmap(dpi=dpi)
                out_png = images_out_dir / page_kind / f"page_{pno+1:03d}.png"
                pix.save(str(out_png))
                exported_images[page_kind].append(f"images/{page_kind}/page_{pno+1:03d}.png")

        # 2. Connectivity & Drive Times (inline AND multi-line map blocks)
        for m in DRIVE_TIME_RE.finditer(text):
            mins = int(m.group(1))
            lm = re.sub(r"\s+", " ", m.group(2)).strip(" .,-|")
            key = (mins, lm.lower()[:40])
            if 1 <= mins <= 120 and len(lm) >= 4 and key not in seen_conn:
                seen_conn.add(key)
                connectivity.append({"drive_time_minutes": mins, "landmark": lm, "page": pno + 1})

        # Multi-line map layout fallback (e.g. "from Sharjah Intl Airport" + standalone "15" / "min")
        if "min" in text.lower() and "from " in text.lower():
            from_lms = [re.sub(r"\s+", " ", m.group(1)).strip(" .,-|") for m in FROM_LANDMARK_RE.finditer(text)]
            min_nums = [int(x) for x in re.findall(r"(?:^|\n)\s*(\d{1,2})\s*(?:\n|$)", text) if 1 <= int(x) <= 60]
            for idx_lm, lm in enumerate(from_lms):
                mins_val = min_nums[idx_lm] if idx_lm < len(min_nums) else None
                key = (mins_val, lm.lower()[:40])
                if len(lm) >= 5 and key not in seen_conn:
                    seen_conn.add(key)
                    connectivity.append({"drive_time_minutes": mins_val, "landmark": lm, "page": pno + 1})

        for m in ROAD_RE.finditer(text):
            rd = re.sub(r"\s+", " ", m.group(1)).strip(" ,.-:")
            if len(rd) >= 5:
                roads.add(rd)

        # 3. Amenities (bulleted lines)
        for m in AMENITY_BULLET_RE.finditer(text):
            item = re.sub(r"\s+", " ", m.group(1)).strip()
            if len(item) >= 15 and sum(c.isalpha() for c in item) > len(item) * 0.5:
                ak = item.lower()[:50]
                if ak not in seen_amen:
                    seen_amen.add(ak)
                    amenities.append({
                        "category": categorize_amenity(item),
                        "detail": item,
                        "page": pno + 1,
                    })

        # 4. Unit Typologies & Floor-by-Floor Areas
        areas = FLOOR_AREA_RE.findall(text)
        unit_matches = [re.sub(r"\s+", " ", u).strip() for u in UNIT_HEADER_RE.findall(text)]
        if unit_matches:
            last_unit_header = unit_matches[0]

        if areas or (page_kind == "floor_plans" and (unit_matches or last_unit_header)):
            u_name = unit_matches[0] if unit_matches else (last_unit_header or f"Unit_Page_{pno+1}")
            uk = u_name.lower()
            urec = unit_typologies.get(uk)
            if urec is None:
                beds_m = re.search(r"(\d+)", u_name)
                beds = 0 if "studio" in uk else (int(beds_m.group(1)) if beds_m else None)
                ptype = "Villa" if "villa" in uk else ("Townhouse" if "townhouse" in uk else ("Penthouse" if "penthouse" in uk else "Apartment"))
                urec = {
                    "unit_type_name": u_name,
                    "property_type": ptype,
                    "bedrooms": beds,
                    "ground_floor_sqft": None,
                    "first_floor_sqft": None,
                    "second_floor_sqft": None,
                    "total_bua_sqft": None,
                    "total_bua_sqm": None,
                    "plot_area_sqft": None,
                    "pages": [],
                    "floor_plan_images": [],
                }
                unit_typologies[uk] = urec
            if (pno + 1) not in urec["pages"]:
                urec["pages"].append(pno + 1)
            fp_img = f"images/floor_plans/page_{pno+1:03d}.png"
            if fp_img in exported_images["floor_plans"] and fp_img not in urec["floor_plan_images"]:
                urec["floor_plan_images"].append(fp_img)

            for label, val_s, unit_s in areas:
                sqft = to_sqft(val_s, unit_s)
                ll = label.lower()
                if "ground" in ll:
                    urec["ground_floor_sqft"] = sqft
                elif "first" in ll:
                    urec["first_floor_sqft"] = sqft
                elif "second" in ll:
                    urec["second_floor_sqft"] = sqft
                elif "plot" in ll:
                    urec["plot_area_sqft"] = sqft
                elif "total" in ll or "built" in ll:
                    urec["total_bua_sqft"] = sqft
                    urec["total_bua_sqm"] = round(sqft * SQFT_TO_SQM, 2)

            # 5. Room-by-room dimensions on floor plan pages
            floor_ctx = "Second Floor" if "second floor" in text.lower() and "ground floor" not in text.lower() else "Ground / First Floor"
            for rm in ROOM_DIM_RE.finditer(text):
                rname = re.sub(r"\s+", " ", rm.group(1)).strip()
                if len(rname) >= 3 and not rname.isdigit():
                    room_dimensions.append({
                        "unit_type_name": u_name,
                        "floor_level": floor_ctx,
                        "room_name": rname.title(),
                        "width_m": float(rm.group(2)),
                        "length_m": float(rm.group(3)),
                        "page": pno + 1,
                    })

        # 6. Payment plan, Handover, Contacts
        for m in PAYMENT_PLAN_RE.finditer(text):
            payment_plans.add(m.group(1).replace(" ", ""))
        for m in HANDOVER_RE.finditer(text):
            handovers.add(m.group(1).strip())
        for m in EMAIL_RE.findall(text):
            emails.add(m.lower())
        for m in PHONE_RE.findall(text):
            phones.add(m.strip())
        for m in WEBSITE_RE.findall(text):
            websites.add(m.lower())
        for m in SOCIAL_RE.findall(text):
            socials.add(m)

    doc.close()

    return {
        "project_name": project_name,
        "developer_name": developer_name,
        "country": country,
        "pdf_file": {
            "filename": pdf_path.name,
            "size_bytes": pdf_path.stat().st_size,
            "md5": md5_hex,
            "page_count": page_count,
            "ocr_pages_count": ocr_pages,
            "is_vector_pdf": ocr_pages < (page_count * 0.5),
            "extraction_seconds": round(time.time() - t0, 2),
        },
        "unit_typologies": list(unit_typologies.values()),
        "room_dimensions": room_dimensions,
        "connectivity_landmarks": connectivity,
        "major_roads": sorted(roads),
        "amenities": amenities,
        "payment_plans": sorted(payment_plans),
        "handover_dates": sorted(handovers),
        "developer_contacts": {
            "emails": sorted(emails),
            "phones": sorted(phones),
            "websites": sorted(websites),
            "social_handles": sorted(socials),
        },
        "exported_images": exported_images,
        "summary_counts": {
            "pages": page_count,
            "ocr_pages": ocr_pages,
            "unit_typologies": len(unit_typologies),
            "room_dimensions": len(room_dimensions),
            "connectivity_landmarks": len(connectivity),
            "amenities": len(amenities),
            "master_plan_images": len(exported_images["master_plans"]),
            "floor_plan_images": len(exported_images["floor_plans"]),
            "render_images": len(exported_images["renders"]),
        },
    }

if __name__ == "__main__":
    import sys
    pdf_in = Path(sys.argv[1])
    out_dir = Path(sys.argv[2]) if len(sys.argv) > 2 else pdf_in.parent / "_test_extract"
    res = extract_brochure_max_depth(
        pdf_path=pdf_in,
        project_name="Masaar - Azalea",
        developer_name="Arada",
        country="United Arab Emirates",
        images_out_dir=out_dir / "images",
        export_images=True,
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "extracted_data.json").write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(res["summary_counts"], indent=2))
    print("\nUnit Typologies:")
    for u in res["unit_typologies"][:10]:
        print(" ", u["unit_type_name"], "| BUA:", u["total_bua_sqft"], "sqft | GF:", u["ground_floor_sqft"], "| FF:", u["first_floor_sqft"], "| SF:", u["second_floor_sqft"])
    print("\nConnectivity:", res["connectivity_landmarks"])
    print("Roads:", res["major_roads"])
    print("Contacts:", res["developer_contacts"])
    print("Sample Room Dims:", res["room_dimensions"][:8])
