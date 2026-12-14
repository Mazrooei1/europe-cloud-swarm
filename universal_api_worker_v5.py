"""
Engine v5.0 JSON Search/Pagination API Cloud Extraction Worker ($0/mo GitHub Actions).
Unlocks high-capacity NO_SITEMAP_FOUND & JS-shell mega-portals at 24-52 listings per HTTP request
(500-2,000+ items/sec per runner) with ALL Quality Safeguards:
  - 4 Verified Zero-WAF JSON API Families:
      1. bienici   : bienici.com (FR, ~952k live listings, 24/req, 65 structured fields)
      2. olx_v1    : olx.pl, olx.ua, olx.ro, olx.bg, olx.kz, olx.pt, olx.uz (52/req)
      3. chotot    : chotot.com (VN, ~400k+ live listings, 50/req, 77 structured fields)
      4. mudah     : mudah.my (MY, ~351k live listings, 50/req)
  - Deep Grid Partitioning (region x category x price-band) defeats API offset caps (1k-10k).
  - Multi-Runner Sharding (--partition-id P --num-partitions K) + Async Background MD5 Uploader.
  - Writes directly into cloud_schema.py WAL SQLite + .csv + .jsonl + extraction_audit_summary.json
    inside portals_v4/<domain>/ so the live dashboard picks up every listing automatically.
"""

import argparse
import concurrent.futures
import json
import logging
import os
import random
import re
import shutil
import sqlite3
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import quote

from curl_cffi import requests as cffi_requests

from cloud_schema import (
    COUNTRY_META,
    COUNTRY_NAME_TO_CODE,
    export_shard_deliverables,
    init_shard_db,
    normalize_item,
    upsert_batch,
)
from universal_cloud_worker_v3 import (
    compute_db_quality_scorecard,
    cross_reference_contacts,
    is_portal_brand,
    normalize_phone_e164,
    rclone_cmd,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("engine_v5_json_api")

_tls = threading.local()


def get_api_session() -> cffi_requests.Session:
    sess = getattr(_tls, "sess", None)
    if sess is None:
        proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY") or ""
        proxies = {"http": proxy, "https": proxy} if proxy.strip() else None
        sess = cffi_requests.Session(impersonate="chrome124", proxies=proxies)
        _tls.sess = sess
    return sess


_REQUEST_JITTER_SEC = 0.0


def api_get_json(url: str, headers: Optional[Dict[str, str]] = None, timeout: int = 12, retries: int = 2) -> Optional[Dict[str, Any]]:
    sess = get_api_session()
    if _REQUEST_JITTER_SEC > 0:
        time.sleep(random.uniform(_REQUEST_JITTER_SEC * 0.5, _REQUEST_JITTER_SEC * 1.5))
    for attempt in range(retries + 1):
        try:
            r = sess.get(url, headers=headers, timeout=timeout)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (403, 429, 500, 502, 503, 504) and attempt < retries:
                backoff = (4.0 if r.status_code in (403, 429) else 2.0) * (attempt + 1)
                time.sleep(backoff + random.uniform(0.2, 1.0))
                continue
            return None
        except Exception:
            if attempt < retries:
                time.sleep(1.0 * (attempt + 1))
            else:
                return None
    return None


def api_post_json(url: str, payload: Dict[str, Any], headers: Optional[Dict[str, str]] = None, timeout: int = 14, retries: int = 2) -> Optional[Dict[str, Any]]:
    sess = get_api_session()
    if _REQUEST_JITTER_SEC > 0:
        time.sleep(random.uniform(_REQUEST_JITTER_SEC * 0.5, _REQUEST_JITTER_SEC * 1.5))
    for attempt in range(retries + 1):
        try:
            r = sess.post(url, json=payload, headers=headers, timeout=timeout)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (403, 429, 500, 502, 503, 504) and attempt < retries:
                backoff = (4.0 if r.status_code in (403, 429) else 2.0) * (attempt + 1)
                time.sleep(backoff + random.uniform(0.2, 1.0))
                continue
            return None
        except Exception:
            if attempt < retries:
                time.sleep(1.0 * (attempt + 1))
            else:
                return None
    return None


def _norm_category(raw: str) -> str:
    low = (raw or "").lower()
    if any(k in low for k in ("house", "flat", "apart", "villa", "nhà", "căn hộ", "mieszkan", "dom", "pokoj", "property", "condo", "real estate", "immobil", "imob", "кварт", "дом", "недвиж")):
        return "residential"
    if any(k in low for k in ("land", "đất", "działk", "teren", "участ")):
        return "land"
    if any(k in low for k in ("commercial", "office", "shop", "văn phòng", "biur", "lokal", "коммер")):
        return "commercial"
    if any(k in low for k in ("car", "auto", "vehicle", "moto", "xe ", "samoch", "motoryz", "авто")):
        return "vehicles"
    if any(k in low for k in ("phone", "laptop", "electr", "điện thoại", "komput", "телеф", "электр")):
        return "electronics"
    if any(k in low for k in ("job", "work", "việc làm", "praca", "работ")):
        return "jobs"
    if any(k in low for k in ("service", "dịch vụ", "usług", "услуг")):
        return "services"
    return "classifieds"


def _make_record(
    domain: str,
    cc: str,
    listing_id: str,
    url: str,
    title: str,
    category: str = "classifieds",
    sub_type: str = "",
    purpose: str = "sale",
    price_local: Optional[float] = None,
    currency: str = "",
    bedrooms: Optional[int] = None,
    bathrooms: Optional[float] = None,
    area_sqm: Optional[float] = None,
    city: str = "",
    neighborhood: str = "",
    state: str = "",
    postal: str = "",
    full_address: str = "",
    lat: Optional[Any] = None,
    lon: Optional[Any] = None,
    photos_count: int = 0,
    photos_urls: Optional[List[str]] = None,
    agent_name: str = "",
    agent_phone: str = "",
    brokerage_name: str = "",
    description: str = "",
    date_posted: str = "",
) -> Dict[str, Any]:
    brok = brokerage_name.strip()[:120] if (brokerage_name and not is_portal_brand(brokerage_name, domain)) else ""
    ag = agent_name.strip()[:120] if (agent_name and not is_portal_brand(agent_name, domain)) else ""
    addr = full_address or ", ".join(x for x in (neighborhood, city, state, postal) if x)
    plist = (photos_urls or [])[:10]
    raw = {
        "item_id": f"{domain}_{listing_id}"[:100],
        "portal_item_id": str(listing_id)[:80],
        "title": (title or "")[:300],
        "purpose": "for_rent" if purpose == "rent" else "for_sale",
        "category": category,
        "unit_subtype": sub_type[:80],
        "bedrooms": bedrooms,
        "bathrooms": bathrooms,
        "area_sqm": area_sqm,
        "price_local": price_local,
        "currency": currency,
        "rent_frequency": "monthly" if purpose == "rent" else None,
        "state_or_province": state[:100] or None,
        "city": city[:100] or None,
        "neighborhood": neighborhood[:100] or None,
        "postal_code": postal[:20] or None,
        "full_address": addr[:250] or None,
        "latitude": lat,
        "longitude": lon,
        "photos_count": int(photos_count or len(plist)),
        "primary_photo_url": plist[0] if plist else None,
        "photos_json": json.dumps(plist) if plist else None,
        "description": (description or "")[:1000],
        "url": url[:500],
        "agent_name": ag or None,
        "agent_phone": agent_phone or None,
        "brokerage_name": brok or None,
        "date_posted": (date_posted or "")[:30] or None,
    }
    return normalize_item(raw, cc, domain)


# ==================== ADAPTER 1: BIENICI (France, ~952k) ==================== #
def build_bienici_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    # Finer EUR 15k-25k mid-price bands + 7 area bands keep every French slice under the 2,400 adsTotalLimit
    buy_bands = [
        (0, 60000), (60001, 85000), (85001, 105000), (105001, 125000),
        (125001, 145000), (145001, 165000), (165001, 185000), (185001, 205000),
        (205001, 225000), (225001, 245000), (245001, 265000), (265001, 285000),
        (285001, 310000), (310001, 335000), (335001, 360000), (360001, 390000),
        (390001, 425000), (425001, 465000), (465001, 515000), (515001, 575000),
        (575001, 650000), (650001, 750000), (750001, 900000), (900001, 1150000),
        (1150001, 1500000), (1500001, 2500000), (2500001, 50000000),
    ]
    rent_bands = [
        (0, 450), (451, 550), (551, 650), (651, 750), (751, 850), (851, 950),
        (951, 1100), (1101, 1300), (1301, 1600), (1601, 2200), (2201, 50000),
    ]
    area_bands = [(0, 30), (31, 50), (51, 70), (71, 90), (91, 120), (121, 170), (171, 10000)]

    for ptype in ("flat", "house", "land", "parking", "loft", "castle", "townhouse", "commercial"):
        for pmin, pmax in buy_bands:
            if ptype in ("flat", "house"):
                for amin, amax in area_bands:
                    tasks.append({"ft": "buy", "pt": ptype, "pmin": pmin, "pmax": pmax, "amin": amin, "amax": amax})
            else:
                tasks.append({"ft": "buy", "pt": ptype, "pmin": pmin, "pmax": pmax, "amin": 0, "amax": 0})
        for pmin, pmax in rent_bands:
            tasks.append({"ft": "rent", "pt": ptype, "pmin": pmin, "pmax": pmax, "amin": 0, "amax": 0})
    return tasks


def run_bienici_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    page_size = 24
    max_from = 2400
    for offset in range(0, max_from, page_size):
        flt: Dict[str, Any] = {
            "size": page_size,
            "from": offset,
            "filterType": task["ft"],
            "propertyType": [task["pt"]],
            "minPrice": task["pmin"],
            "maxPrice": task["pmax"],
            "sortBy": "publicationDate",
            "sortOrder": "desc",
            "onTheMarket": [True],
        }
        if task["amin"] or task["amax"]:
            flt["minArea"] = task["amin"]
            flt["maxArea"] = task["amax"]
        url = f"https://www.bienici.com/realEstateAds.json?filters={quote(json.dumps(flt, separators=(',', ':')))}"
        data = api_get_json(url, timeout=12, retries=2)
        if not data:
            break
        ads = data.get("realEstateAds") or []
        if not ads:
            break
        for ad in ads:
            lid = str(ad.get("id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            pos = (ad.get("blurInfo") or {}).get("position") or {}
            dist = (ad.get("district") or {}).get("name") or ""
            photos = [p.get("url_photo") or p.get("url") for p in (ad.get("photos") or []) if isinstance(p, dict)]
            photos = [u for u in photos if u]
            pub = ad.get("publicationDate") or ad.get("modificationDate") or ""
            if pub.startswith("1970-"):
                pub = ""
            price = ad.get("price")
            try:
                price_f = float(price) if price is not None and float(price) > 10 else None
            except Exception:
                price_f = None
            area = ad.get("surfaceArea")
            try:
                area_f = float(area) if area is not None and float(area) > 0 else None
            except Exception:
                area_f = None
            beds = ad.get("bedroomsQuantity") or ad.get("roomsQuantity")
            baths = ad.get("bathroomsQuantity") or ad.get("showerRoomsQuantity")
            city = ad.get("city") or ""
            title = ad.get("title") or f"{task['pt'].title()} {area_f or ''}m² {city}".strip()
            ad_url = f"https://www.bienici.com/annonce/{task['ft']}/{task['pt']}/{lid}"
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid, url=ad_url, title=title,
                category=_norm_category(task["pt"]), sub_type=task["pt"],
                purpose="rent" if task["ft"] == "rent" else "sale",
                price_local=price_f, currency="EUR",
                bedrooms=int(beds) if isinstance(beds, (int, float)) and beds > 0 else None,
                bathrooms=float(baths) if isinstance(baths, (int, float)) and baths > 0 else None,
                area_sqm=area_f, city=city, neighborhood=dist,
                postal=str(ad.get("postalCode") or ""),
                lat=pos.get("lat"), lon=pos.get("lon"),
                photos_count=len(photos), photos_urls=photos,
                brokerage_name=str(ad.get("accountDisplayName") or ad.get("agencyName") or ""),
                description=str(ad.get("description") or ""),
                date_posted=pub,
            ))
        if len(ads) < page_size:
            break
    return out


# ==================== ADAPTER 2: OLX GROUP v1 API (7 Countries) ==================== #
def build_olx_tasks(domain: str) -> List[Dict[str, Any]]:
    # Discover active category_ids & region_ids dynamically from live offers + broad ID sweep
    cat_ids: Set[int] = set()
    reg_ids: Set[int] = set()
    for off in (0, 50, 100, 200, 400):
        d = api_get_json(f"https://www.{domain}/api/v1/offers/?offset={off}&limit=50", timeout=10, retries=1)
        if not d:
            continue
        for item in d.get("data") or []:
            cid = (item.get("category") or {}).get("id")
            rid = ((item.get("location") or {}).get("region") or {}).get("id")
            if isinstance(cid, int):
                cat_ids.add(cid)
            if isinstance(rid, int):
                reg_ids.add(rid)
    # Seed common OLX top-level real estate & classifieds categories + regions
    cat_ids.update([1, 2, 3, 4, 5, 6, 7, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 84, 87, 99, 101, 1307, 1309])
    if not reg_ids:
        reg_ids.update(range(1, 20))

    tasks: List[Dict[str, Any]] = []
    # Sort variations & region x category slices defeat the 1,000-offset cap per query
    for rid in sorted(reg_ids):
        for cid in sorted(cat_ids):
            tasks.append({"rid": rid, "cid": cid, "sort": "created_at:desc"})
            tasks.append({"rid": rid, "cid": cid, "sort": "filter_float_price:asc"})
            tasks.append({"rid": rid, "cid": cid, "sort": "filter_float_price:desc"})
    return tasks


def run_olx_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    limit = 50
    for offset in range(0, 1000, limit):
        url = (
            f"https://www.{domain}/api/v1/offers/"
            f"?offset={offset}&limit={limit}&region_id={task['rid']}&category_id={task['cid']}&sort_by={task['sort']}"
        )
        data = api_get_json(url, timeout=10, retries=1)
        if not data:
            break
        items = data.get("data") or []
        if not items:
            break
        for it in items:
            lid = str(it.get("id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            price_f = None
            cur = ""
            area_f = None
            beds = None
            for p in it.get("params") or []:
                k = str(p.get("key") or "").lower()
                v = p.get("value") or {}
                if k == "price" and isinstance(v, dict):
                    try:
                        pv = float(v.get("value"))
                        if pv > 0:
                            price_f = pv
                            cur = str(v.get("currency") or "")
                    except Exception:
                        pass
                elif k in ("m", "area", "total_area") and isinstance(v, dict):
                    try:
                        av = float(str(v.get("key") or "").replace(",", "."))
                        if 5 <= av <= 500000:
                            area_f = av
                    except Exception:
                        pass
                elif k in ("rooms", "number_of_rooms") and isinstance(v, dict):
                    lbl = str(v.get("label") or v.get("key") or "")
                    m_r = re.search(r"(\d+)", lbl)
                    if m_r:
                        beds = int(m_r.group(1))
            loc = it.get("location") or {}
            city = (loc.get("city") or {}).get("name") or ""
            dist = (loc.get("district") or {}).get("name") or ""
            reg = (loc.get("region") or {}).get("name") or ""
            mp = it.get("map") or {}
            usr = it.get("user") or {}
            photos = [ph.get("link", "").replace("{width}", "800").replace("{height}", "600") for ph in (it.get("photos") or []) if isinstance(ph, dict) and ph.get("link")]
            cat_type = str((it.get("category") or {}).get("type") or "")
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=str(it.get("url") or f"https://www.{domain}/d/oferta/ID{lid}.html"),
                title=str(it.get("title") or ""),
                category=_norm_category(cat_type + " " + str(it.get("title") or "")),
                sub_type=cat_type,
                purpose="rent" if "wynaj" in str(it.get("url") or "").lower() or "rent" in str(it.get("url") or "").lower() else "sale",
                price_local=price_f, currency=cur,
                bedrooms=beds, area_sqm=area_f,
                city=city, neighborhood=dist, state=reg,
                lat=mp.get("lat"), lon=mp.get("lon"),
                photos_count=len(photos), photos_urls=photos,
                agent_name=str(usr.get("name") or (it.get("contact") or {}).get("name") or ""),
                brokerage_name=str(usr.get("company_name") or ""),
                description=str(it.get("description") or ""),
                date_posted=str(it.get("created_time") or it.get("last_refresh_time") or ""),
            ))
        if len(items) < limit:
            break
    return out


# ==================== ADAPTER 3: CHOTOT (Vietnam, ~400k+) ==================== #
def build_chotot_tasks() -> List[Dict[str, Any]]:
    # Major ChoTot category groups x major regions (defeats 10k offset cap cleanly)
    cgs = [1010, 1020, 1030, 1040, 1050, 2010, 2020, 2030, 5010, 5020, 5030, 5040, 9000, 13000, 14000, 3000, 12000]
    regions = [13000, 12000, 3017, 13096, 13097, 13101, 13103, 2008, 4024, 5027, 6034, 7043, 8047, 9055, 10059, 11064, 0]
    tasks = []
    for cg in cgs:
        for reg in regions:
            tasks.append({"cg": cg, "reg": reg, "st": "s,k"})
            if 1000 <= cg < 2000:
                tasks.append({"cg": cg, "reg": reg, "st": "u,h"})
    return tasks


def run_chotot_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    limit = 50
    for offset in range(0, 10000, limit):
        reg_q = f"&region_v2={task['reg']}" if task["reg"] else ""
        url = f"https://gateway.chotot.com/v1/public/ad-listing?limit={limit}&o={offset}&cg={task['cg']}&st={task['st']}{reg_q}"
        data = api_get_json(url, timeout=10, retries=1)
        if not data:
            break
        ads = data.get("ads") or []
        if not ads:
            break
        for ad in ads:
            lid = str(ad.get("list_id") or ad.get("ad_id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            price = ad.get("price")
            try:
                price_f = float(price) if price is not None and float(price) > 0 else None
            except Exception:
                price_f = None
            area = ad.get("size")
            try:
                area_f = float(area) if area is not None and float(area) > 0 else None
            except Exception:
                area_f = None
            lt = ad.get("list_time")
            dt_str = datetime.fromtimestamp(lt / 1000.0, tz=timezone.utc).isoformat() if isinstance(lt, (int, float)) and lt > 1e12 else ""
            imgs = ad.get("images") or ([ad["image"]] if ad.get("image") else [])
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.chotot.com/{lid}.htm",
                title=str(ad.get("subject") or ""),
                category=_norm_category(str(ad.get("category_name") or "")),
                sub_type=str(ad.get("category_name") or ""),
                purpose="rent" if task["st"] == "u,h" else "sale",
                price_local=price_f, currency="VND",
                bedrooms=int(ad["rooms"]) if isinstance(ad.get("rooms"), (int, float)) and ad["rooms"] > 0 else None,
                bathrooms=float(ad["toilets"]) if isinstance(ad.get("toilets"), (int, float)) and ad["toilets"] > 0 else None,
                area_sqm=area_f,
                city=str(ad.get("region_name") or ""),
                neighborhood=str(ad.get("area_name") or ""),
                full_address=", ".join(x for x in (ad.get("street_name"), ad.get("ward_name"), ad.get("area_name"), ad.get("region_name")) if x),
                lat=ad.get("latitude"), lon=ad.get("longitude"),
                photos_count=int(ad.get("number_of_images") or len(imgs)),
                photos_urls=imgs[:10],
                agent_name=str(ad.get("account_name") or ""),
                description=str(ad.get("body") or ""),
                date_posted=dt_str,
            ))
        if len(ads) < limit:
            break
    return out


# ==================== ADAPTER 4: MUDAH (Malaysia, ~351k) ==================== #
def build_mudah_tasks() -> List[Dict[str, Any]]:
    regions = list(range(1, 17))
    cats = [2000, 2020, 2040, 2060, 2080, 1000, 1020, 1040, 3000, 4000, 5000, 6000, 7000]
    tasks = []
    for reg in regions:
        for cat in cats:
            tasks.append({"reg": reg, "cat": cat})
    return tasks


def run_mudah_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    limit = 50
    for offset in range(0, 5000, limit):
        url = f"https://search.mudah.my/v1/search?limit={limit}&from={offset}&region={task['reg']}&category={task['cat']}"
        data = api_get_json(url, timeout=10, retries=1)
        if not data:
            break
        items = data.get("data") or []
        if not items:
            break
        for it in items:
            lid = str(it.get("id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            attrs = it.get("attributes") or {}
            price = attrs.get("price")
            try:
                price_f = float(price) if price is not None and float(price) > 0 else None
            except Exception:
                price_f = None
            area = attrs.get("size") or attrs.get("floor_size")
            try:
                area_f = float(area) if area is not None and float(area) > 0 else None
            except Exception:
                area_f = None
            img_base = (it.get("links") or {}).get("image_baseurl") or ""
            img_rel = attrs.get("image") or ""
            imgs = [f"{img_base}{img_rel}"] if (img_base and img_rel) else []
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.mudah.my/item-{lid}.htm",
                title=str(attrs.get("subject") or ""),
                category=_norm_category(str(attrs.get("category_name") or "")),
                sub_type=str(attrs.get("category_name") or ""),
                purpose="rent" if str(attrs.get("type_name") or "").lower() in ("rent", "let") else "sale",
                price_local=price_f, currency="MYR",
                bedrooms=int(attrs["rooms"]) if isinstance(attrs.get("rooms"), (int, float)) and attrs["rooms"] > 0 else None,
                bathrooms=float(attrs["bathroom"]) if isinstance(attrs.get("bathroom"), (int, float)) and attrs["bathroom"] > 0 else None,
                area_sqm=area_f,
                city=str(attrs.get("region_name") or f"Region {task['reg']}"),
                neighborhood=str(attrs.get("subarea_name") or ""),
                photos_count=int(attrs.get("image_count") or attrs.get("media_count") or len(imgs)),
                photos_urls=imgs,
                description=str(attrs.get("subject") or ""),
                date_posted=str(attrs.get("date") or attrs.get("modified_at") or ""),
            ))
        if len(items) < limit:
            break
    return out


# ==================== PHASE 4 WAVE 4A JSON API ADAPTERS (~2 KB/listing) ==================== #

def build_leboncoin_tasks() -> List[Dict[str, Any]]:
    # Categories: 9=Ventes immo, 10=Locations, 11=Colocations, 12=Vacances, 13=Bureaux/Commerces
    tasks = []
    for cat in ("9", "10", "11", "12", "13"):
        for reg in range(1, 23):
            tasks.append({"cat": cat, "reg": str(reg)})
    return tasks


def run_leboncoin_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {
        "api_key": "ba0c2dad52b3ec",
        "Origin": "https://www.leboncoin.fr",
        "Referer": "https://www.leboncoin.fr/",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    purpose = "rent" if task["cat"] in ("10", "11", "12") else "sale"
    for offset in range(0, 3500, 100):
        payload = {
            "limit": 100,
            "offset": offset,
            "filters": {
                "category": {"id": task["cat"]},
                "location": {"regions": [task["reg"]]},
            },
            "sort_by": "time",
            "sort_order": "desc",
        }
        data = api_post_json("https://api.leboncoin.fr/finder/search", payload, headers=headers)
        ads = (data or {}).get("ads") or []
        if not ads:
            break
        for ad in ads:
            lid = str(ad.get("list_id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            loc = ad.get("location") or {}
            prices = ad.get("price") or []
            price_val = float(prices[0]) if prices and isinstance(prices[0], (int, float)) else None
            attrs = {a.get("key"): a.get("value") for a in (ad.get("attributes") or []) if isinstance(a, dict)}
            beds = int(attrs["rooms"]) if str(attrs.get("rooms", "")).isdigit() else None
            area = float(attrs["square"]) if str(attrs.get("square", "")).replace(".", "", 1).isdigit() else None
            imgs = (ad.get("images") or {}).get("urls") or []
            owner = ad.get("owner") or {}
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=ad.get("url") or f"https://www.leboncoin.fr/ad/ventes_immobilieres/{lid}",
                title=ad.get("subject") or "",
                category="commercial" if task["cat"] == "13" else "residential",
                sub_type=str(attrs.get("real_estate_type") or ad.get("category_name") or ""),
                purpose=purpose, price_local=price_val, currency="EUR",
                bedrooms=beds, area_sqm=area,
                city=str(loc.get("city") or ""), state=str(loc.get("region_name") or ""),
                postal=str(loc.get("zipcode") or ""),
                lat=loc.get("lat"), lon=loc.get("lng"),
                photos_count=len(imgs), photos_urls=imgs,
                brokerage_name=str(owner.get("name") or "") if owner.get("type") == "pro" else "",
                agent_name=str(owner.get("name") or "") if owner.get("type") != "pro" else "",
                description=str(ad.get("body") or ""),
                date_posted=str(ad.get("first_publication_date") or ""),
            ))
        if len(ads) < 100:
            break
    return out


def build_subito_tasks() -> List[Dict[str, Any]]:
    # Categories: 7=Appartamenti, 29=Case/Ville, 30=Terreni, 31=Uffici/Locali, 32=Garage, 8=Stanze
    tasks = []
    sale_bands = [(0, 80000), (80000, 150000), (150000, 250000), (250000, 450000), (450000, 0)]
    rent_bands = [(0, 500), (500, 900), (900, 1500), (1500, 0)]
    for cat in ("7", "29", "30", "31", "32", "8"):
        for reg in range(1, 21):
            for typ in ("s", "u"):  # s=sale, u=rent
                bands = rent_bands if typ == "u" else sale_bands
                for ps, pe in bands:
                    tasks.append({"cat": cat, "reg": str(reg), "typ": typ, "ps": ps, "pe": pe})
    return tasks


def run_subito_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Origin": "https://www.subito.it", "Referer": "https://www.subito.it/"}
    purpose = "rent" if task["typ"] == "u" else "sale"
    pq = ""
    if task.get("ps", 0) > 0:
        pq += f"&ps={task['ps']}"
    if task.get("pe", 0) > 0:
        pq += f"&pe={task['pe']}"
    for start in range(0, 2500, 50):
        url = f"https://hades.subito.it/v1/search/items?c={task['cat']}&r={task['reg']}&t={task['typ']}&lim=50&start={start}&sort=datedesc{pq}"
        data = api_get_json(url, headers=headers)
        ads = (data or {}).get("ads") or []
        if not ads:
            break
        for ad in ads:
            lid = str(ad.get("urn") or "").split(":")[-1]
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            feats = {f.get("uri"): (f.get("values") or [{}])[0].get("value") for f in (ad.get("features") or []) if isinstance(f, dict)}
            price_raw = re.sub(r"[^\d.]", "", str(feats.get("/price") or ""))
            price_val = float(price_raw) if price_raw else None
            area_raw = re.sub(r"[^\d.]", "", str(feats.get("/size") or ""))
            area = float(area_raw) if area_raw else None
            beds_raw = re.sub(r"[^\d]", "", str(feats.get("/room") or ""))
            beds = int(beds_raw) if beds_raw else None
            geo = ad.get("geo") or {}
            city = (geo.get("town") or {}).get("value") or (geo.get("city") or {}).get("value") or ""
            state = (geo.get("region") or {}).get("value") or ""
            imgs = [i.get("scale", [{}])[0].get("uri", "") for i in (ad.get("images") or []) if isinstance(i, dict)]
            imgs = [u for u in imgs if u]
            adv = ad.get("advertiser") or {}
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=(ad.get("urls") or {}).get("default") or f"https://www.subito.it/vi/{lid}.htm",
                title=ad.get("subject") or "",
                category="land" if task["cat"] == "30" else ("commercial" if task["cat"] == "31" else "residential"),
                purpose=purpose, price_local=price_val, currency="EUR",
                bedrooms=beds, area_sqm=area, city=city, state=state,
                photos_count=len(imgs), photos_urls=imgs,
                brokerage_name=adv.get("name") or "" if adv.get("company") else "",
                agent_name=adv.get("name") or "" if not adv.get("company") else "",
                description=str(ad.get("body") or ""),
                date_posted=str((ad.get("dates") or {}).get("display") or ""),
            ))
        if len(ads) < 50:
            break
    return out


def build_immobiliare_tasks() -> List[Dict[str, Any]]:
    # 20 Italian regions (idRegione 1..20) x sale/rent
    tasks = []
    for reg in range(1, 21):
        for c_id in (1, 2):  # 1=vendita, 2=affitto
            tasks.append({"reg": reg, "c_id": c_id})
    return tasks


def run_immobiliare_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Referer": "https://www.immobiliare.it/"}
    purpose = "rent" if task["c_id"] == 2 else "sale"
    for pag in range(1, 81):
        url = f"https://www.immobiliare.it/api-next/search-list/real-estates/?idContratto={task['c_id']}&idCategoria=1&idRegione={task['reg']}&pag={pag}&vrt=0"
        data = api_get_json(url, headers=headers)
        results = (data or {}).get("results") or []
        if not results:
            break
        for item in results:
            re_obj = item.get("realEstate") or item
            lid = str(re_obj.get("id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            props = (re_obj.get("properties") or [{}])[0]
            price_val = (re_obj.get("price") or {}).get("value")
            loc = props.get("location") or {}
            area_raw = re.sub(r"[^\d.]", "", str(props.get("surface") or ""))
            beds_raw = re.sub(r"[^\d]", "", str(props.get("bedRoomsNumber") or props.get("rooms") or ""))
            imgs = [((m.get("urls") or {}).get("large") or "") for m in ((props.get("multimedia") or {}).get("photos") or []) if isinstance(m, dict)]
            imgs = [u for u in imgs if u]
            agency = (re_obj.get("advertiser") or {}).get("agency") or {}
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=(item.get("seo") or {}).get("url") or f"https://www.immobiliare.it/annunci/{lid}/",
                title=re_obj.get("title") or "",
                category="residential", sub_type=str((props.get("typology") or {}).get("name") or ""),
                purpose=purpose, price_local=float(price_val) if isinstance(price_val, (int, float)) else None, currency="EUR",
                bedrooms=int(beds_raw) if beds_raw else None,
                area_sqm=float(area_raw) if area_raw else None,
                city=str(loc.get("city") or ""), state=str(loc.get("region") or ""),
                neighborhood=str(loc.get("macrozone") or ""),
                lat=loc.get("latitude"), lon=loc.get("longitude"),
                photos_count=len(imgs), photos_urls=imgs,
                brokerage_name=str(agency.get("displayName") or ""),
                description=str(props.get("description") or ""),
            ))
        if len(results) < 20:
            break
    return out


def build_marktplaats_tasks() -> List[Dict[str, Any]]:
    # Real estate L1/L2 categories on Marktplaats.nl sliced by 50 Dutch postcodes + sorts + directions
    tasks = []
    postcodes = [
        "1011AA", "1051AA", "1101AA", "1181AA", "1211AA", "1311AA", "1401AA", "1500AA", "1621AA", "1781AA",
        "1811AA", "2011AA", "2131AA", "2281AA", "2311AA", "2401AA", "2511AA", "2611AA", "2711AA", "2801AA",
        "2901AA", "3011AA", "3111AA", "3201AA", "3311AA", "3431AA", "3511AA", "3701AA", "3811AA", "4000AA",
        "4201AA", "4331AA", "4611AA", "4811AA", "5011AA", "5211AA", "5611AA", "5701AA", "5911AA", "6000AA",
        "6211AA", "6411AA", "6511AA", "6811AA", "7001AA", "7311AA", "7411AA", "7511AA", "8011AA", "8221AA",
        "8911AA", "9400AA", "9711AA",
    ]
    for cat in (1032, 1033, 1034, 1035, 1036, 1037, 1038, 1039):
        for pc in postcodes:
            for sort_by in ("SORT_INDEX", "PRICE", "OPTIMIZED"):
                for order in ("DECREASING", "INCREASING"):
                    tasks.append({"cat": cat, "pc": pc, "sort": sort_by, "order": order})
    return tasks


def run_marktplaats_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Referer": "https://www.marktplaats.nl/"}
    purpose = "rent" if task["cat"] in (1033, 1034) else "sale"
    pc_q = f"&postcode={task['pc']}&distanceMeters=15000" if task.get("pc") else ""
    order = task.get("order", "DECREASING")
    for offset in range(0, 3000, 100):
        url = f"https://www.marktplaats.nl/lrp/api/search?l1CategoryId=1032&l2CategoryId={task['cat']}&limit=100&offset={offset}&sortBy={task['sort']}&sortOrder={order}{pc_q}"
        data = api_get_json(url, headers=headers)
        listings = (data or {}).get("listings") or []
        if not listings:
            break
        for it in listings:
            lid = str(it.get("itemId") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            pinfo = it.get("priceInfo") or {}
            cents = pinfo.get("priceCents")
            price_val = round(cents / 100.0, 2) if isinstance(cents, (int, float)) and cents > 0 else None
            loc = it.get("location") or {}
            seller = it.get("sellerInformation") or {}
            imgs = it.get("imageUrls") or []
            vip = it.get("vipUrl") or f"/v/huizen-en-kamers/{lid}"
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.marktplaats.nl{vip}" if vip.startswith("/") else vip,
                title=it.get("title") or "",
                category="residential", purpose=purpose,
                price_local=price_val, currency="EUR",
                city=str(loc.get("cityName") or ""),
                lat=loc.get("latitude"), lon=loc.get("longitude"),
                photos_count=len(imgs), photos_urls=imgs,
                agent_name=str(seller.get("sellerName") or ""),
                description=str(it.get("description") or ""),
                date_posted=str(it.get("date") or ""),
            ))
        if len(listings) < 100:
            break
    return out


def build_olx_br_tasks() -> List[Dict[str, Any]]:
    states = ["sp", "rj", "mg", "ba", "pr", "rs", "pe", "ce", "pa", "sc", "ma", "go", "am", "es", "pb", "rn", "mt", "al", "pi", "df", "ms", "se", "ro", "to", "ac", "ap", "rr"]
    tasks = []
    for st in states:
        for purpose in ("venda", "aluguel"):
            tasks.append({"st": st, "purpose": purpose})
    return tasks


def run_olx_br_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    purpose = "rent" if task["purpose"] == "aluguel" else "sale"
    for page in range(1, 101):
        url = f"https://www.olx.com.br/imoveis/{task['purpose']}/estado-{task['st']}?o={page}"
        if _REQUEST_JITTER_SEC > 0:
            time.sleep(random.uniform(_REQUEST_JITTER_SEC * 0.5, _REQUEST_JITTER_SEC * 1.5))
        try:
            r = sess.get(url, timeout=14)
            if r.status_code != 200:
                break
            ads = []
            m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', r.text, re.S)
            if m:
                nd = json.loads(m.group(1))
                ads = (nd.get("props") or {}).get("pageProps", {}).get("ads") or []
            if not ads:
                # Next.js App Router RSC payload: escaped \"ads\":[{\"subject\":...
                pos = r.text.find('\\"ads\\":[{\\"subject\\"')
                if pos != -1:
                    raw_chunk = r.text[pos + 8:pos + 400000].replace('\\"', '"').replace('\\\\', '\\')
                    try:
                        ads, _ = json.JSONDecoder().raw_decode(raw_chunk)
                    except Exception:
                        ads = []
            if not ads:
                break
            for ad in ads:
                lid = str(ad.get("listId") or "")
                if not lid:
                    continue
                with seen_lock:
                    if lid in seen:
                        continue
                    seen.add(lid)
                p_raw = re.sub(r"[^\d]", "", str(ad.get("priceValue") or ad.get("price") or ""))
                price_val = float(p_raw) if p_raw else None
                imgs = [i.get("original") or i.get("thumbnail") or "" for i in (ad.get("images") or []) if isinstance(i, dict)]
                imgs = [u for u in imgs if u]
                out.append(_make_record(
                    domain=domain, cc=cc, listing_id=lid,
                    url=ad.get("url") or url,
                    title=ad.get("title") or ad.get("subject") or "",
                    category="residential", purpose=purpose,
                    price_local=price_val, currency="BRL",
                    city=str(ad.get("location") or ""), state=task["st"].upper(),
                    photos_count=len(imgs), photos_urls=imgs,
                    date_posted=str(ad.get("date") or ""),
                ))
            if len(ads) < 25:
                break
        except Exception:
            break
    return out


def build_seloger_tasks() -> List[Dict[str, Any]]:
    tasks = []
    for dept in range(1, 96):
        for tx in (1, 2):  # 1=rent, 2=sale
            tasks.append({"dept": f"{dept:02d}", "tx": tx})
    return tasks


def run_seloger_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Origin": "https://www.seloger.com", "Referer": "https://www.seloger.com/"}
    purpose = "rent" if task["tx"] == 1 else "sale"
    for page in range(1, 51):
        url = f"https://www.seloger.com/list/api/externaldata?projects={task['tx']}&places=[%7B%22divisions%22:[{int(task['dept'])}]%7D]&LISTING-LISTpg={page}"
        data = api_get_json(url, headers=headers)
        cards = (data or {}).get("cards", {}).get("list") or (data or {}).get("items") or []
        if not cards:
            break
        for c in cards:
            lid = str(c.get("id") or c.get("listingId") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            price_val = (c.get("pricing") or {}).get("rawPrice") or c.get("price")
            imgs = c.get("photos") or []
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=c.get("classifiedURL") or f"https://www.seloger.com/annonces/{lid}.htm",
                title=c.get("title") or c.get("estateType") or "",
                category="residential", sub_type=str(c.get("estateType") or ""),
                purpose=purpose, price_local=float(price_val) if isinstance(price_val, (int, float)) else None, currency="EUR",
                bedrooms=c.get("bedrooms") if isinstance(c.get("bedrooms"), int) else None,
                area_sqm=float(c["livingArea"]) if isinstance(c.get("livingArea"), (int, float)) else None,
                city=str(c.get("cityLabel") or ""), postal=str(c.get("zipCode") or ""),
                lat=(c.get("coordinates") or {}).get("latitude"), lon=(c.get("coordinates") or {}).get("longitude"),
                photos_count=len(imgs), photos_urls=[u for u in imgs if isinstance(u, str)],
                brokerage_name=str((c.get("contact") or {}).get("agencyName") or ""),
                description=str(c.get("description") or ""),
            ))
        if len(cards) < 20:
            break
    return out


# ==================== ADAPTER 11: OLX INDIA (2.4M, zero-proxy JSON) ==================== #
_OLX_IN_STATES = [
    "2001145", "2001146", "2001147", "2001148", "2001149", "2001150", "2001151", "2001152",
    "2001153", "2001154", "2001155", "2001156", "2001157", "2001158", "2001159", "2001160",
    "2001161", "2001162", "2001163", "2001164", "2001165", "2001166", "2001167", "2001168",
    "2001169", "2001170", "2001171", "2001172", "2001173", "2001174", "2001175", "2001176",
    "2001177", "2001178", "2007599",
]
_OLX_IN_CATS = [
    ("1725", "Residential", "Sale"),
    ("1723", "Residential", "Rent"),
    ("1729", "Land", "Sale"),
    ("1727", "Commercial", "Sale"),
    ("1731", "Commercial", "Rent"),
    ("1449", "Residential", "Rent"),
]
_OLX_IN_SALE_BUCKETS = [
    (0, 500000), (500000, 1200000), (1200000, 2200000), (2200000, 3500000),
    (3500000, 5000000), (5000000, 7500000), (7500000, 11000000), (11000000, 18000000),
    (18000000, 35000000), (35000000, 0),
]
_OLX_IN_RENT_BUCKETS = [
    (0, 6000), (6000, 11000), (11000, 17000), (17000, 25000),
    (25000, 40000), (40000, 75000), (75000, 0),
]


def build_olx_in_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    for loc in _OLX_IN_STATES:
        for cid, cat, purpose in _OLX_IN_CATS:
            buckets = _OLX_IN_SALE_BUCKETS if purpose == "Sale" else _OLX_IN_RENT_BUCKETS
            for pmin, pmax in buckets:
                for sort in ("desc-creation", "asc-price"):
                    tasks.append({"loc": loc, "cid": cid, "cat": cat, "purpose": purpose, "pmin": pmin, "pmax": pmax, "sort": sort})
    return tasks


def run_olx_in_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Referer": "https://www.olx.in/"}
    sort_q = f"&sorting={task['sort']}" if task.get("sort") else ""
    for page in range(0, 25):
        url = (
            f"https://www.olx.in/api/relevance/v4/search?category={task['cid']}"
            f"&location={task['loc']}&page={page}&platform=web-desktop&size=40{sort_q}"
        )
        if task["pmin"] > 0:
            url += f"&price_min={task['pmin']}"
        if task["pmax"] > 0:
            url += f"&price_max={task['pmax']}"
        data = api_get_json(url, headers=headers)
        if not data or not isinstance(data.get("data"), list):
            break
        items = data["data"]
        if not items:
            break
        for it in items:
            if not isinstance(it, dict):
                continue
            lid = str(it.get("id") or it.get("ad_id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            price_raw = ((it.get("price") or {}).get("value") or {}).get("raw")
            price_val = float(price_raw) if isinstance(price_raw, (int, float)) else None
            loc_res = it.get("locations_resolved") or {}
            city = str(loc_res.get("ADMIN_LEVEL_3_name") or loc_res.get("ADMIN_LEVEL_1_name") or "")
            district = str(loc_res.get("SUBLOCALITY_LEVEL_1_name") or "")
            beds = baths = None
            area_sqm = None
            ptype = ""
            for p in it.get("parameters") or []:
                k = str(p.get("key") or "")
                v = p.get("value")
                if k == "rooms":
                    try: beds = int(str(v).replace("+", ""))
                    except Exception: pass
                elif k == "bathrooms":
                    try: baths = int(str(v).replace("+", ""))
                    except Exception: pass
                elif k in ("ft", "carpetarea") and area_sqm is None:
                    try: area_sqm = round(float(v) * 0.092903, 2)
                    except Exception: pass
                elif k == "type":
                    ptype = str(p.get("value_name") or "")
            imgs = [im.get("url") for im in (it.get("images") or []) if isinstance(im, dict) and im.get("url")]
            locs = it.get("locations") or [{}]
            lat = locs[0].get("lat") if isinstance(locs, list) and locs else None
            lon = locs[0].get("lon") if isinstance(locs, list) and locs else None
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.olx.in/item/iid-{lid}",
                title=str(it.get("title") or ""), category=_norm_category(ptype or task["cat"]),
                purpose=task["purpose"], price_local=price_val, currency="INR",
                bedrooms=beds, bathrooms=baths, area_sqm=area_sqm,
                city=city, neighborhood=district, lat=lat, lon=lon,
                photos_count=len(imgs), photos_urls=imgs,
                brokerage_name=str(it.get("user_name") or ""),
                description=str(it.get("description") or ""),
                date_posted=str(it.get("created_at") or ""),
            ))
        if len(items) < 40:
            break
    return out


# ==================== ADAPTER 12: DIVAR IRAN (1.8M, zero-proxy JSON) ==================== #
_DIVAR_CATS = [
    ("residential-sell", "Residential", "Sale"),
    ("residential-rent", "Residential", "Rent"),
    ("commercial-sell", "Commercial", "Sale"),
    ("commercial-rent", "Commercial", "Rent"),
    ("temporary-rent", "Residential", "Rent"),
    ("real-estate", "Residential", "Sale"),
]


def build_divar_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    # Top 120 Iranian cities x 6 real-estate categories x 4 size bands (defeats pagination cap)
    size_bands = [(0, 70), (70, 110), (110, 180), (180, 0)]
    for city_id in range(1, 121):
        for slug, cat, purpose in _DIVAR_CATS:
            for smin, smax in size_bands:
                tasks.append({"city_id": str(city_id), "slug": slug, "cat": cat, "purpose": purpose, "smin": smin, "smax": smax})
    return tasks


def _persian_digits_to_float(txt: str) -> Optional[float]:
    if not txt:
        return None
    trans = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "01234567890123456789")
    s = txt.translate(trans)
    nums = re.findall(r"\d[\d,]*", s)
    if not nums:
        return None
    try:
        return float(nums[0].replace(",", ""))
    except Exception:
        return None


def run_divar_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Content-Type": "application/json", "Origin": "https://divar.ir", "Referer": "https://divar.ir/"}
    last_post_date = None
    for page in range(1, 60):
        pag: Dict[str, Any] = {"@type": "type.googleapis.com/post_list.PaginationData", "page": page}
        if last_post_date:
            pag["last_post_date"] = last_post_date
        form_data: Dict[str, Any] = {"category": {"str": {"value": task["slug"]}}}
        if task.get("smin", 0) > 0 or task.get("smax", 0) > 0:
            rng: Dict[str, Any] = {}
            if task.get("smin", 0) > 0:
                rng["minimum"] = str(task["smin"])
            if task.get("smax", 0) > 0:
                rng["maximum"] = str(task["smax"])
            form_data["size"] = {"number_range": rng}
        payload = {
            "city_ids": [task["city_id"]],
            "pagination_data": pag,
            "search_data": {"form_data": {"data": form_data}},
        }
        data = api_post_json("https://api.divar.ir/v8/postlist/w/search", payload=payload, headers=headers)
        if not data:
            break
        widgets = data.get("list_widgets") or []
        posts = [w for w in widgets if isinstance(w, dict) and w.get("widget_type") == "POST_ROW"]
        if not posts:
            break
        for w in posts:
            d = w.get("data") or {}
            pl = (d.get("action") or {}).get("payload") or {}
            tok = str(pl.get("token") or "")
            if not tok:
                continue
            with seen_lock:
                if tok in seen:
                    continue
                seen.add(tok)
            wi = pl.get("web_info") or {}
            title = str(d.get("title") or wi.get("title") or "")
            city = str(wi.get("city_persian") or "")
            district = str(wi.get("district_persian") or "")
            price_val = _persian_digits_to_float(str(d.get("middle_description_text") or ""))
            img = str(d.get("image_url") or "")
            imgs = [img] if img else []
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=tok,
                url=f"https://divar.ir/v/{tok}",
                title=title, category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="IRR",
                city=city, neighborhood=district,
                photos_count=int(d.get("image_count") or len(imgs)), photos_urls=imgs,
                description=f"{d.get('middle_description_text') or ''} | {d.get('bottom_description_text') or ''}".strip(" |"),
            ))
        next_pag = data.get("pagination") or {}
        nxt = next_pag.get("data") or {}
        last_post_date = nxt.get("last_post_date")
        if not next_pag.get("has_next_page", True) or len(posts) < 10:
            break
    return out


# ==================== ADAPTER 13: HARAJ SAUDI ARABIA (1.5M, zero-proxy GraphQL) ==================== #
_HARAJ_TAGS = [
    ("اراضي للبيع", "Land", "Sale"),
    ("فلل للبيع", "Residential", "Sale"),
    ("شقق للايجار", "Residential", "Rent"),
    ("شقق للبيع", "Residential", "Sale"),
    ("عمائر للبيع", "Commercial", "Sale"),
    ("استراحات للايجار", "Residential", "Rent"),
    ("مزارع للبيع", "Land", "Sale"),
    ("ادوار للايجار", "Residential", "Rent"),
    ("محلات للتقبيل", "Commercial", "Sale"),
    ("اراضي تجارية للبيع", "Land", "Sale"),
    ("دبلكسات للبيع", "Residential", "Sale"),
    ("شاليهات للايجار", "Residential", "Rent"),
    ("مستودعات للايجار", "Commercial", "Rent"),
    ("مكاتب للايجار", "Commercial", "Rent"),
    ("بيوت للبيع", "Residential", "Sale"),
    ("حراج العقار", "Residential", "Sale"),
]
_HARAJ_CITIES = [
    "", "الرياض", "جدة", "الدمام", "مكة", "المدينة", "الخبر", "أبها", "الطائف",
    "تبوك", "القصيم", "حائل", "الأحساء", "نجران", "جازان", "ينبع", "الجبيل", "الباحة",
    "عرعر", "سكاكا", "الخرج", "حفر الباطن", "خميس مشيط", "بريدة", "عنيزة", "القطيف",
    "الظهران", "المجمعة", "بيشة", "محايل عسير", "القنفذة", "رابغ", "الدوادمي", "الزلفي",
    "الرس", "شرورة", "طريف", "رفحاء", "ضباء", "الوجه",
]
_HARAJ_Q = (
    "query FetchAds($tag: String, $city: String, $page: Int) { "
    "posts(tag: $tag, city: $city, page: $page) { "
    "items { id title city postDate authorUsername bodyTEXT thumbURL imagesList price { formattedPrice } } } }"
)


def build_haraj_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    for city in _HARAJ_CITIES:
        for tag, cat, purpose in _HARAJ_TAGS:
            tasks.append({"city": city, "tag": tag, "cat": cat, "purpose": purpose})
    return tasks


def run_haraj_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Content-Type": "application/json", "Origin": "https://haraj.com.sa", "Referer": "https://haraj.com.sa/"}
    for page in range(1, 151):
        variables: Dict[str, Any] = {"tag": task["tag"], "page": page}
        if task["city"]:
            variables["city"] = task["city"]
        data = api_post_json("https://graphql.haraj.com.sa/?queryName=detailsPosts_tag", payload={"query": _HARAJ_Q, "variables": variables}, headers=headers)
        items = ((data or {}).get("data") or {}).get("posts", {}).get("items") or []
        if not items:
            break
        for it in items:
            lid = str(it.get("id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            body = str(it.get("bodyTEXT") or "")
            p_str = str((it.get("price") or {}).get("formattedPrice") or "")
            price_val = _persian_digits_to_float(p_str)
            area_sqm = None
            m_area = re.search(r"مساحة العقار[:\s]+([\d,.]+)", body)
            if m_area:
                try: area_sqm = float(m_area.group(1).replace(",", ""))
                except Exception: pass
            beds = None
            m_rooms = re.search(r"عدد الغرف[:\s]+(\d+)", body)
            if m_rooms:
                try: beds = int(m_rooms.group(1))
                except Exception: pass
            imgs = [u for u in (it.get("imagesList") or []) if isinstance(u, str)]
            if not imgs and it.get("thumbURL"):
                imgs = [str(it["thumbURL"])]
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://haraj.com.sa/11{lid}",
                title=str(it.get("title") or ""), category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="SAR", bedrooms=beds, area_sqm=area_sqm,
                city=str(it.get("city") or task["city"]),
                photos_count=len(imgs), photos_urls=imgs,
                brokerage_name=str(it.get("authorUsername") or ""),
                description=body[:2000],
            ))
        if len(items) < 15:
            break
    return out


# ==================== ADAPTER 14: FOTOCASA SPAIN (650k, zero-proxy JSON + unmasked phones) ==================== #
_FOTOCASA_PROVS = list(range(1, 53))
_FOTOCASA_TYPES = [
    (1, 2, "Residential", "Sale"),
    (3, 2, "Residential", "Rent"),
    (1, 1, "Residential", "Sale"),
    (1, 6, "Commercial", "Sale"),
    (3, 6, "Commercial", "Rent"),
    (1, 8, "Land", "Sale"),
    (1, 10, "Commercial", "Sale"),
]


def build_fotocasa_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    for prov in _FOTOCASA_PROVS:
        for tx, ptype, cat, purpose in _FOTOCASA_TYPES:
            tasks.append({"prov": prov, "tx": tx, "ptype": ptype, "cat": cat, "purpose": purpose})
    return tasks


def run_fotocasa_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Origin": "https://www.fotocasa.es", "Referer": "https://www.fotocasa.es/"}
    for page in range(1, 60):
        url = (
            f"https://web.gw.fotocasa.es/v2/propertysearch/search"
            f"?combinedLocationIds=724,0,{task['prov']},0,0,0,0,0,0&culture=es-ES"
            f"&isMap=false&pageNumber={page}&platformId=1&sortOrderDesc=true&sortType=scoring"
            f"&transactionTypeId={task['tx']}&propertyTypeId={task['ptype']}"
        )
        data = api_get_json(url, headers=headers)
        items = (data or {}).get("realEstates") or []
        if not items:
            break
        for it in items:
            lid = str(it.get("id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            txs = it.get("transactions") or [{}]
            vals = (txs[0].get("value") or []) if isinstance(txs, list) and txs else []
            price_val = float(vals[0]) if vals and isinstance(vals[0], (int, float)) else None
            beds = baths = None
            area_sqm = None
            for f in it.get("features") or []:
                k = f.get("key")
                fv = (f.get("value") or [None])[0]
                if k == "rooms" and isinstance(fv, (int, float)): beds = int(fv)
                elif k == "bathrooms" and isinstance(fv, (int, float)): baths = int(fv)
                elif k == "surface" and isinstance(fv, (int, float)): area_sqm = float(fv)
            addr = it.get("address") or {}
            loc = addr.get("location") or {}
            coords = addr.get("coordinates") or {}
            adv = it.get("advertiser") or {}
            detail_path = (it.get("detail") or {}).get("es") or f"/es/inmueble/{lid}"
            imgs = [m.get("url") for m in (it.get("multimedias") or []) if isinstance(m, dict) and m.get("url")]
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.fotocasa.es{detail_path}",
                title=str(addr.get("ubication") or f"Property {lid}").strip(),
                category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="EUR", bedrooms=beds, bathrooms=baths, area_sqm=area_sqm,
                city=str(loc.get("level5") or loc.get("level2") or "").strip(),
                neighborhood=str(loc.get("level7") or loc.get("level8") or "").strip(),
                postal=str(addr.get("zipCode") or ""),
                lat=coords.get("latitude"), lon=coords.get("longitude"),
                photos_count=len(imgs), photos_urls=imgs,
                phone=str(adv.get("phone") or ""),
                brokerage_name=str(adv.get("clientAlias") or ""),
                description=str(it.get("description") or "")[:2000],
            ))
        if len(items) < 25:
            break
    return out


# ==================== ADAPTER 15: MAGICBRICKS INDIA (1.2M, zero-proxy JSON) ==================== #
_MB_CITIES = [
    ("3327", "Bangalore"), ("2624", "New Delhi"), ("4320", "Mumbai"), ("4378", "Pune"),
    ("2060", "Hyderabad"), ("5196", "Chennai"), ("6903", "Kolkata"), ("2951", "Gurgaon"),
    ("6403", "Noida"), ("2690", "Ahmedabad"), ("4341", "Navi Mumbai"), ("4442", "Thane"),
    ("6146", "Ghaziabad"), ("2945", "Faridabad"), ("5488", "Jaipur"), ("6426", "Lucknow"),
    ("2481", "Chandigarh"), ("3578", "Kochi"), ("2959", "Indore"), ("2696", "Surat"),
    ("2698", "Vadodara"), ("4338", "Nagpur"), ("5199", "Coimbatore"), ("2077", "Visakhapatnam"),
    ("5483", "Udaipur"), ("2732", "Bhopal"), ("4560", "Bhubaneswar"), ("2685", "Rajkot"),
    ("4339", "Nashik"), ("3349", "Mysore"), ("6404", "Greater Noida"), ("2954", "Panchkula"),
    ("4950", "Mohali"), ("4956", "Zirakpur"), ("6417", "Kanpur"), ("6409", "Agra"),
    ("6443", "Varanasi"), ("6428", "Meerut"), ("6412", "Allahabad"), ("6292", "Dehradun"),
    ("2330", "Patna"), ("3249", "Ranchi"), ("2187", "Guwahati"), ("4559", "Cuttack"),
    ("2498", "Raipur"), ("2739", "Gwalior"), ("2745", "Jabalpur"), ("5492", "Jodhpur"),
    ("5496", "Kota"), ("5475", "Ajmer"), ("3586", "Trivandrum"), ("3575", "Kozhikode"),
    ("3583", "Thrissur"), ("5215", "Madurai"), ("5225", "Salem"), ("5231", "Trichy"),
    ("2075", "Vijayawada"), ("2057", "Guntur"), ("3344", "Mangalore"), ("3338", "Hubli"),
    ("4333", "Aurangabad"), ("4343", "Solapur"), ("4337", "Kolhapur"), ("2682", "Gandhinagar"),
    ("2687", "Vapi"),
]
_MB_TYPES = [
    ("S", "10002", "Residential", "Sale"),
    ("S", "10001,10017", "Residential", "Sale"),
    ("S", "10000", "Land", "Sale"),
    ("S", "10007,10008,10009", "Commercial", "Sale"),
    ("R", "10002,10001,10017", "Residential", "Rent"),
    ("R", "10007,10008,10009", "Commercial", "Rent"),
]


def build_magicbricks_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    # Sale budget bands (INR) and Rent budget bands (INR) defeat the 60-page pagination cap
    sale_budgets = [(0, 4000000), (4000000, 8000000), (8000000, 15000000), (15000000, 30000000), (30000000, 0)]
    rent_budgets = [(0, 15000), (15000, 30000), (30000, 60000), (60000, 0)]
    for cid, cname in _MB_CITIES:
        for cat_code, ptypes, cat, purpose in _MB_TYPES:
            budgets = rent_budgets if cat_code == "R" else sale_budgets
            for bmin, bmax in budgets:
                for sort in ("premiumRecent", "priceAsc", "priceDesc", "mostRecent"):
                    tasks.append({
                        "cid": cid, "cname": cname, "cat_code": cat_code, "ptypes": ptypes,
                        "cat": cat, "purpose": purpose, "sort": sort, "bmin": bmin, "bmax": bmax,
                    })
    return tasks


def run_magicbricks_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Referer": "https://www.magicbricks.com/"}
    sort_by = task.get("sort") or "premiumRecent"
    bq = ""
    if task.get("bmin", 0) > 0:
        bq += f"&budgetMin={task['bmin']}"
    if task.get("bmax", 0) > 0:
        bq += f"&budgetMax={task['bmax']}"
    for page in range(1, 60):
        offset = (page - 1) * 30
        url = (
            f"https://www.magicbricks.com/mbsrp/propertySearch.html?editSearch=Y"
            f"&category={task['cat_code']}&propertyType={task['ptypes']}&city={task['cid']}"
            f"&page={page}&groupstart={offset}&offset=0&maxOffset=30&sortBy={sort_by}&postedSince=-1&isNRI=N&multiLang=en{bq}"
        )
        data = api_get_json(url, headers=headers)
        items = (data or {}).get("resultList") or []
        if not items:
            break
        for it in items:
            lid = str(it.get("id") or it.get("encId") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            price_raw = it.get("price")
            price_val = float(price_raw) if isinstance(price_raw, (int, float)) else None
            beds = None
            try: beds = int(str(it.get("bedroomD") or "").split()[0])
            except Exception: pass
            baths = None
            try: baths = int(str(it.get("bathD") or "").split()[0])
            except Exception: pass
            area_sqm = None
            ca = it.get("caSqFt") or it.get("coveredArea") or it.get("carpetArea")
            try:
                if ca: area_sqm = round(float(ca) * 0.092903, 2)
            except Exception:
                pass
            u = str(it.get("url") or "")
            full_url = f"https://www.magicbricks.com/propertyDetails/{u}" if u and not u.startswith("http") else (u or f"https://www.magicbricks.com/propertyDetails/{lid}")
            img = str(it.get("dImgSrc") or it.get("wapImgUrl") or "")
            imgs = [img] if img else []
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid, url=full_url,
                title=str(it.get("propertyTitle") or f"{it.get('bedroomD') or ''} BHK {it.get('propTypeD') or ''} in {it.get('lmtDName') or task['cname']}").strip(),
                category=_norm_category(str(it.get("propTypeD") or task["cat"])),
                purpose=task["purpose"], price_local=price_val, currency="INR",
                bedrooms=beds, bathrooms=baths, area_sqm=area_sqm,
                city=str(it.get("ctName") or task["cname"]),
                neighborhood=str(it.get("lmtDName") or ""),
                lat=it.get("pmtLat"), lon=it.get("pmtLong"),
                photos_count=int(it.get("imgCt") or len(imgs)), photos_urls=imgs,
                brokerage_name=str(it.get("oname") or it.get("devName") or ""),
                description=str(it.get("seoDesc") or it.get("dtldesc") or "")[:2000],
            ))
        if len(items) < 25:
            break
    return out


# ==================== ADAPTER 16: SHEYPOOR IRAN (~600k, Hetzner-direct JSON) ==================== #
_SHEYPOOR_PROVS = [
    "tehran-province", "alborz", "isfahan-province", "fars", "razavi-khorasan", "east-azerbaijan",
    "mazandaran", "gilan", "khuzestan", "qom-province", "kerman-province", "west-azerbaijan",
    "kermanshah-province", "golestan", "markazi", "hamedan-province", "yazd-province", "qazvin-province",
    "hormozgan", "bushehr-province", "ardabil-province", "zanjan-province", "lorestan", "kurdistan",
    "semnan-province", "sistan-baluchestan", "khorasan-north", "khorasan-south", "ilam-province",
    "chaharmahal-bakhtiari", "kohgiluyeh-boyer-ahmad",
]
_SHEYPOOR_CATS = [
    ("houses-apartments-for-sale", "Residential", "Sale"),
    ("houses-apartments-for-rent", "Residential", "Rent"),
    ("commercial-properties-for-sale", "Commercial", "Sale"),
    ("commercial-properties-for-rent", "Commercial", "Rent"),
    ("land", "Land", "Sale"),
    ("short-term-rentals", "Residential", "Rent"),
]


def build_sheypoor_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    for prov in _SHEYPOOR_PROVS:
        for slug, cat, purpose in _SHEYPOOR_CATS:
            tasks.append({"prov": prov, "slug": slug, "cat": cat, "purpose": purpose})
    return tasks


def run_sheypoor_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Referer": "https://www.sheypoor.com/"}
    for page in range(1, 80):
        url = f"https://www.sheypoor.com/api/v10.0.0/search/{task['prov']}/{task['slug']}?p={page}"
        data = api_get_json(url, headers=headers)
        items = (data or {}).get("data") or []
        if not items:
            break
        for it in items:
            if not isinstance(it, dict):
                continue
            lid = str(it.get("id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            attrs = it.get("attributes") or {}
            prices = attrs.get("price") or []
            p_raw = str(prices[0].get("amount") or "") if isinstance(prices, list) and prices and isinstance(prices[0], dict) else ""
            price_val = _persian_digits_to_float(p_raw)
            imgs_raw = attrs.get("images") or []
            imgs = []
            for im in imgs_raw:
                if isinstance(im, str):
                    imgs.append(im)
                elif isinstance(im, dict) and im.get("url"):
                    imgs.append(str(im["url"]))
            loc = str(attrs.get("location") or "")
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=str(attrs.get("url") or f"https://www.sheypoor.com/v/{lid}.html"),
                title=str(attrs.get("title") or ""),
                category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="IRR",
                city=loc.split("،")[0].strip() if loc else task["prov"],
                neighborhood=loc.split("،")[1].strip() if "،" in loc else "",
                photos_count=len(imgs), photos_urls=imgs,
                description=str(attrs.get("description") or ""),
            ))
        if len(items) < 20:
            break
    return out


# ==================== ADAPTER 17: KIJIJI CANADA (950k, Hetzner-direct __NEXT_DATA__) ==================== #
_KIJIJI_LOCS = [
    ("ontario", "l9004"), ("quebec", "l9001"), ("british-columbia", "l9007"), ("alberta", "l9003"),
    ("manitoba", "l9006"), ("saskatchewan", "l9009"), ("nova-scotia", "l9002"), ("new-brunswick", "l9005"),
    ("newfoundland", "l9008"), ("prince-edward-island", "l9011"),
    ("gta-greater-toronto-area", "l1700272"), ("ville-de-montreal", "l1700281"),
    ("vancouver", "l1700287"), ("calgary", "l1700199"), ("ottawa", "l1700185"),
]
_KIJIJI_CATS = [
    ("b-apartments-condos", "c37", "Residential", "Rent"),
    ("b-for-rent", "c30349001", "Residential", "Rent"),
    ("b-house-rental", "c43", "Residential", "Rent"),
    ("b-room-rental-roommate", "c36", "Residential", "Rent"),
    ("b-real-estate-for-sale", "c641", "Residential", "Sale"),
    ("b-commercial-office-space", "c40", "Commercial", "Rent"),
    ("b-land-for-sale", "c644", "Land", "Sale"),
]


def build_kijiji_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    for loc_slug, loc_id in _KIJIJI_LOCS:
        for cat_slug, cat_id, cat, purpose in _KIJIJI_CATS:
            tasks.append({"loc_slug": loc_slug, "loc_id": loc_id, "cat_slug": cat_slug, "cat_id": cat_id, "cat": cat, "purpose": purpose})
    return tasks


def run_kijiji_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "en-CA,en;q=0.9"}
    for page in range(1, 60):
        page_seg = f"/page-{page}" if page > 1 else ""
        url = f"https://www.kijiji.ca/{task['cat_slug']}/{task['loc_slug']}{page_seg}/{task['cat_id']}{task['loc_id']}"
        try:
            if _REQUEST_JITTER_SEC > 0:
                time.sleep(_REQUEST_JITTER_SEC)
            resp = sess.get(url, headers=headers, timeout=14)
            if resp.status_code != 200:
                break
            m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', resp.text, re.S)
            if not m:
                break
            nd = json.loads(m.group(1))
            ap = (nd.get("props") or {}).get("pageProps", {}).get("__APOLLO_STATE__") or {}
        except Exception:
            break
        listings = [v for k, v in ap.items() if isinstance(v, dict) and (k.startswith("RealEstateListing:") or k.startswith("Listing:"))]
        if not listings:
            break
        for it in listings:
            lid = str(it.get("id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            pobj = it.get("price") or {}
            cents = pobj.get("amount") if isinstance(pobj, dict) else None
            price_val = round(float(cents) / 100.0, 2) if isinstance(cents, (int, float)) and cents > 0 else None
            loc = it.get("location") or {}
            coords = loc.get("coordinates") or {}
            imgs = [u for u in (it.get("imageUrls") or []) if isinstance(u, str)]
            u = str(it.get("url") or f"/v-real-estate/{lid}")
            full_url = f"https://www.kijiji.ca{u}" if u.startswith("/") else u
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid, url=full_url,
                title=str(it.get("title") or ""),
                category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="CAD",
                city=str(loc.get("name") or task["loc_slug"]),
                lat=coords.get("latitude"), lon=coords.get("longitude"),
                photos_count=len(imgs), photos_urls=imgs,
                description=str(it.get("description") or "")[:2000],
                date_posted=str(it.get("activationDate") or ""),
            ))
        if len(listings) < 30:
            break
    return out


# ==================== ADAPTER 18: SUUMO JAPAN (1.9M, Hetzner-direct zero-DOM HTML) ==================== #
_SUUMO_PREFS = [
    ("010", "01"), ("020", "02"), ("020", "03"), ("020", "04"), ("020", "05"), ("020", "06"), ("020", "07"),
    ("030", "08"), ("030", "09"), ("030", "10"), ("030", "11"), ("030", "12"), ("030", "13"), ("030", "14"),
    ("040", "15"), ("040", "16"), ("040", "17"), ("040", "18"), ("040", "19"), ("040", "20"),
    ("050", "21"), ("050", "22"), ("050", "23"), ("050", "24"),
    ("060", "25"), ("060", "26"), ("060", "27"), ("060", "28"), ("060", "29"), ("060", "30"),
    ("070", "31"), ("070", "32"), ("070", "33"), ("070", "34"), ("070", "35"),
    ("080", "36"), ("080", "37"), ("080", "38"), ("080", "39"),
    ("090", "40"), ("090", "41"), ("090", "42"), ("090", "43"), ("090", "44"), ("090", "45"), ("090", "46"), ("090", "47"),
]
_SUUMO_MODES = [
    ("040", "Residential", "Rent", "chintai"),
    ("011", "Residential", "Sale", "ms/chuko"),
    ("021", "Residential", "Sale", "ikkodate"),
    ("030", "Land", "Sale", "tochi"),
]


def build_suumo_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    for ar, ta in _SUUMO_PREFS:
        for bs, cat, purpose, path_seg in _SUUMO_MODES:
            for page_block in range(0, 5):  # 5 blocks x 40 pages = 200 pages per pref/mode
                tasks.append({"ar": ar, "ta": ta, "bs": bs, "cat": cat, "purpose": purpose, "path_seg": path_seg, "p_start": page_block * 40 + 1, "p_end": (page_block + 1) * 40})
    return tasks


def run_suumo_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "ja,en;q=0.8"}
    is_rent = task["bs"] == "040"
    for page in range(task["p_start"], task["p_end"] + 1):
        if is_rent:
            url = f"https://suumo.jp/jj/chintai/ichiran/FR301FC001/?ar={task['ar']}&bs=040&ta={task['ta']}&pc=50&page={page}"
        else:
            url = f"https://suumo.jp/jj/bukken/ichiran/JJ010FJ001/?ar={task['ar']}&bs={task['bs']}&ta={task['ta']}&pc=50&page={page}"
        try:
            if _REQUEST_JITTER_SEC > 0:
                time.sleep(_REQUEST_JITTER_SEC)
            resp = sess.get(url, headers=headers, timeout=14)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        # Zero-DOM regex extraction of listing cards
        links = list(dict.fromkeys(re.findall(r'href="(/(?:chintai/jnc_\d+|ms/[^"]+/nc_\d+|ikkodate/[^"]+/nc_\d+|tochi/[^"]+/nc_\d+)/?)"', html)))
        if not links:
            break
        titles = re.findall(r'cassetteitem_content-title">([^<]+)<|property_unit-title[^>]*>\s*<a[^>]*>([^<]+)<', html)
        addrs = re.findall(r'cassetteitem_detail-col1">([^<]+)<|dottable-value">([^<]*(?:都|道|府|県)[^<]*)<', html)
        prices = re.findall(r'cassetteitem_price--rent[^>]*>([^<]+)<|dottable-value--2">([^<]+)<', html)
        areas = re.findall(r'cassetteitem_menseki">([\d.]+)m|([\d.]+)m<sup>2</sup>', html)
        for idx, lk in enumerate(links):
            m_id = re.search(r'(?:jnc|nc)_(\d+)', lk)
            lid = m_id.group(1) if m_id else lk
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            t_pair = titles[idx] if idx < len(titles) else ("", "")
            title = (t_pair[0] or t_pair[1] or f"SUUMO {lid}").strip()
            a_pair = addrs[idx] if idx < len(addrs) else ("", "")
            city = (a_pair[0] or a_pair[1] or "").strip()
            p_pair = prices[idx] if idx < len(prices) else ("", "")
            p_txt = (p_pair[0] or p_pair[1] or "").strip()
            price_val = None
            m_man = re.search(r'([\d,.]+)\s*万', p_txt)
            if m_man:
                try: price_val = round(float(m_man.group(1).replace(",", "")) * 10000.0, 2)
                except Exception: pass
            ar_pair = areas[idx] if idx < len(areas) else ("", "")
            area_sqm = None
            try:
                av = ar_pair[0] or ar_pair[1]
                if av: area_sqm = float(av)
            except Exception:
                pass
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://suumo.jp{lk}",
                title=title, category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="JPY", area_sqm=area_sqm,
                city=city,
            ))
        if len(links) < 15:
            break
    return out


# ==================== ADAPTER 19: DOM.RIA.COM (Ukraine, 208k+ JSON API) ==================== #
def build_dom_ria_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    # category: 1=apartments, 4=houses, 13=commercial, 24=land; operation: 1=sale, 3=rent
    combos = [
        (1, 2, 1, "Residential", "Sale"),
        (1, 2, 3, "Residential", "Rent"),
        (4, 5, 1, "Residential", "Sale"),
        (4, 5, 3, "Residential", "Rent"),
        (13, 0, 1, "Commercial", "Sale"),
        (13, 0, 3, "Commercial", "Rent"),
        (24, 0, 1, "Land", "Sale"),
    ]
    for cat_id, rtype, op, cat, purpose in combos:
        for state_id in range(1, 26):  # All 25 Ukrainian oblasts
            for page_block in range(0, 18):  # 18 blocks x 20 pages = 360 pages/oblast
                tasks.append({
                    "cat_id": cat_id, "rtype": rtype, "op": op, "state_id": state_id,
                    "cat": cat, "purpose": purpose, "p_start": page_block * 20, "p_end": (page_block + 1) * 20,
                })
    return tasks


def run_dom_ria_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Referer": "https://dom.ria.com/"}
    for page in range(task["p_start"], task["p_end"]):
        url = (
            f"https://dom.ria.com/node/searchEngine/v2/?category={task['cat_id']}"
            f"&operation={task['op']}&state_id={task['state_id']}&page={page}&limit=20"
        )
        if task["rtype"]:
            url += f"&realty_type={task['rtype']}"
        data = api_get_json(url, headers=headers)
        ids = (data or {}).get("items") or []
        if not ids:
            break
        for rid in ids:
            lid = str(rid)
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            det = api_get_json(f"https://dom.ria.com/realty/data/{lid}?lang_id=4", headers=headers)
            if not det or not isinstance(det, dict):
                continue
            price_val = None
            for pk in ("price", "price_total", "priceArr"):
                pv = det.get(pk)
                if isinstance(pv, (int, float)) and pv > 0:
                    price_val = float(pv)
                    break
            beds = det.get("rooms_count") if isinstance(det.get("rooms_count"), int) else None
            area_sqm = float(det["total_square_meters"]) if isinstance(det.get("total_square_meters"), (int, float)) else None
            city = str(det.get("city_name_uk") or det.get("city_name") or "")
            neigh = str(det.get("district_name_uk") or det.get("district_name") or "")
            rel_url = str(det.get("beautiful_url") or f"realty-{lid}.html")
            full_url = f"https://dom.ria.com/uk/{rel_url.lstrip('/')}"
            photos = det.get("photos") or {}
            imgs = []
            if isinstance(photos, dict):
                for ph in list(photos.values())[:8]:
                    if isinstance(ph, dict) and ph.get("file"):
                        imgs.append(f"https://cdn.riastatic.com/photosnew/dom/photo/{ph['file']}")
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid, url=full_url,
                title=str(det.get("street_name_uk") or det.get("description_uk") or f"DOM.RIA {lid}")[:160],
                category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency=str(det.get("currency_type") or "USD"),
                bedrooms=beds, area_sqm=area_sqm, city=city, neighborhood=neigh,
                lat=det.get("latitude"), lon=det.get("longitude"),
                photos_count=len(imgs), photos_urls=imgs,
                description=str(det.get("description_uk") or det.get("description") or "")[:2000],
            ))
        if len(ids) < 20:
            break
    return out


# ==================== ADAPTER 20: WILLHABEN.AT (Austria, __NEXT_DATA__ JSON) ==================== #
_WILLHABEN_CATS = [
    ("eigentumswohnung/eigentumswohnung-angebote", "Residential", "Sale"),
    ("mietwohnungen/mietwohnung-angebote", "Residential", "Rent"),
    ("haus-kaufen/haus-angebote", "Residential", "Sale"),
    ("haus-mieten/haus-angebote", "Residential", "Rent"),
    ("grundstuecke/grundstueck-angebote", "Land", "Sale"),
    ("gewerbeimmobilien-kaufen/gewerbeimmobilien-angebote", "Commercial", "Sale"),
    ("gewerbeimmobilien-mieten/gewerbeimmobilien-angebote", "Commercial", "Rent"),
]
_WILLHABEN_AREAS = ["900", "3", "4", "6", "7", "5", "2", "1", "8"]  # All 9 Austrian federal states


def build_willhaben_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    sale_bands = [
        (0, 100000), (100000, 180000), (180000, 260000), (260000, 350000),
        (350000, 450000), (450000, 600000), (600000, 850000), (850000, 1300000), (1300000, 0),
    ]
    rent_bands = [(0, 550), (550, 800), (800, 1050), (1050, 1350), (1350, 1800), (1800, 2600), (2600, 0)]
    for path_seg, cat, purpose in _WILLHABEN_CATS:
        bands = rent_bands if purpose == "Rent" else sale_bands
        for area_id in _WILLHABEN_AREAS:
            for pmin, pmax in bands:
                for sort in ("1", "3", "4"):  # 1=date, 3=price asc, 4=price desc
                    tasks.append({"path": path_seg, "area_id": area_id, "cat": cat, "purpose": purpose, "pmin": pmin, "pmax": pmax, "sort": sort})
    return tasks


def run_willhaben_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "de-AT,de;q=0.9"}
    sort_q = f"&sort={task['sort']}" if task.get("sort") else ""
    for page in range(1, 51):
        url = f"https://www.willhaben.at/iad/immobilien/{task['path']}?areaId={task['area_id']}&rows=30&page={page}{sort_q}"
        if task["pmin"] > 0:
            url += f"&PRICE_FROM={task['pmin']}"
        if task["pmax"] > 0:
            url += f"&PRICE_TO={task['pmax']}"
        try:
            if _REQUEST_JITTER_SEC > 0:
                time.sleep(_REQUEST_JITTER_SEC)
            resp = sess.get(url, headers=headers, timeout=14)
            if resp.status_code != 200:
                break
            m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', resp.text, re.S)
            if not m:
                break
            nd = json.loads(m.group(1))
            ads = ((nd.get("props") or {}).get("pageProps", {}).get("searchResult", {}).get("advertSummaryList", {}).get("advertSummary")) or []
        except Exception:
            break
        if not ads:
            break
        for ad in ads:
            lid = str(ad.get("id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            attrs = {a["name"]: (a.get("values") or [""])[0] for a in ((ad.get("attributes") or {}).get("attribute") or []) if isinstance(a, dict) and a.get("name")}
            price_val = None
            try:
                if attrs.get("PRICE"): price_val = float(attrs["PRICE"])
            except Exception:
                pass
            area_sqm = None
            try:
                if attrs.get("ESTATE_SIZE/LIVING_AREA"): area_sqm = float(attrs["ESTATE_SIZE/LIVING_AREA"])
            except Exception:
                pass
            beds = None
            try:
                if attrs.get("NUMBER_OF_ROOMS"): beds = int(float(attrs["NUMBER_OF_ROOMS"]))
            except Exception:
                pass
            lat = lon = None
            coords = str(attrs.get("COORDINATES") or "")
            if "," in coords:
                try:
                    lat_s, lon_s = coords.split(",", 1)
                    lat, lon = float(lat_s), float(lon_s)
                except Exception:
                    pass
            seo = str(attrs.get("SEO_URL") or f"immobilien/d/{lid}/")
            imgs = [im.get("mainImageUrl") for im in ((ad.get("advertImageList") or {}).get("advertImage") or []) if isinstance(im, dict) and im.get("mainImageUrl")]
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.willhaben.at/iad/{seo.lstrip('/')}",
                title=str(attrs.get("HEADING") or ad.get("description") or f"Willhaben {lid}"),
                category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="EUR", bedrooms=beds, area_sqm=area_sqm,
                city=str(attrs.get("LOCATION") or ""), postal=str(attrs.get("POSTCODE") or ""),
                lat=lat, lon=lon, photos_count=len(imgs), photos_urls=imgs,
                description=str(attrs.get("BODY_DYN") or ad.get("description") or "")[:2000],
            ))
        if len(ads) < 25:
            break
    return out


# ==================== ADAPTER 21: ATHOME.LU (Luxembourg, zero-DOM HTML) ==================== #
def build_athome_lu_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    modes = [
        ("vente", "Residential", "Sale"),
        ("location", "Residential", "Rent"),
        ("vente/maison", "Residential", "Sale"),
        ("vente/appartement", "Residential", "Sale"),
        ("vente/terrain", "Land", "Sale"),
        ("vente/bureau", "Commercial", "Sale"),
        ("location/appartement", "Residential", "Rent"),
        ("location/maison", "Residential", "Rent"),
    ]
    for path_seg, cat, purpose in modes:
        for blk in range(0, 10):  # 10 blocks x 25 pages = 250 pages
            tasks.append({"path": path_seg, "cat": cat, "purpose": purpose, "p_start": blk * 25 + 1, "p_end": (blk + 1) * 25})
    return tasks


def run_athome_lu_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "fr-LU,fr;q=0.9,en;q=0.8"}
    for page in range(task["p_start"], task["p_end"] + 1):
        url = f"https://www.athome.lu/{task['path']}/?page={page}"
        try:
            resp = sess.get(url, headers=headers, timeout=14)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break

        # Primary: Rich embedded window.__INITIAL_STATE__.search.list JSON (100% E.164 phone + brokerage + GPS + beds/baths/area/photos/desc)
        items_json = []
        m_init = re.search(r'window\.__INITIAL_STATE__\s*=\s*(\{.*?\});?\s*</script>', html, re.S)
        if m_init:
            try:
                raw_j = re.sub(r'\bundefined\b', 'null', m_init.group(1))
                st_j = json.loads(raw_j)
                items_json = (st_j.get("search") or {}).get("list") or []
            except Exception:
                items_json = []

        if items_json:
            for it in items_json:
                if not isinstance(it, dict):
                    continue
                lid = str(it.get("id") or "")
                if not lid:
                    continue
                with seen_lock:
                    if lid in seen:
                        continue
                    seen.add(lid)
                perm = ((it.get("meta") or {}).get("permalink") or {})
                lk = perm.get("en") or perm.get("fr") or perm.get("de") or f"/{task['path']}/id-{lid}.html"
                full_url = lk if lk.startswith("http") else f"https://www.athome.lu{lk}"
                geo = it.get("geo") or {}
                city = str(geo.get("cityName") or "Luxembourg")
                state = str(geo.get("region") or "")
                postal = str(geo.get("postalCode") or "")
                street = str(geo.get("streetAddress") or "")
                lat = lon = None
                try:
                    if geo.get("lat") is not None:
                        lat = float(geo["lat"])
                    if geo.get("lon") is not None:
                        lon = float(geo["lon"])
                except Exception:
                    pass
                tr = it.get("transaction") or {}
                tr_pr = tr.get("price") if isinstance(tr.get("price"), dict) else {}
                raw_pr = it.get("price") or tr_pr.get("min") or it.get("price_min") or it.get("minChildrenPrice")
                price_val = float(raw_pr) if isinstance(raw_pr, (int, float)) and raw_pr > 0 else None
                beds = it.get("bedroomsCount")
                if beds is None:
                    beds = it.get("minBedroomsCount")
                baths = it.get("bathroomsCount")
                area = it.get("propertySurface") or it.get("minPropertySurface")
                area_sqm = float(area) if isinstance(area, (int, float)) and area > 0 else None
                desc_obj = it.get("description")
                if isinstance(desc_obj, dict):
                    desc = str(desc_obj.get("en") or desc_obj.get("fr") or desc_obj.get("de") or "")[:1500]
                else:
                    desc = str(desc_obj or "")[:1500]
                pub = it.get("publisher") or {}
                brok = str(pub.get("name") or "")[:120]
                raw_ph = pub.get("phone1") or pub.get("phone2") or ""
                e164_ph = normalize_phone_e164(str(raw_ph), str(geo.get("country") or cc).upper()) if raw_ph else ""
                photos = []
                for med in ((it.get("media") or {}).get("items") or [])[:10]:
                    if isinstance(med, dict) and med.get("uri"):
                        u_m = str(med["uri"])
                        photos.append(u_m if u_m.startswith("http") else f"https://i1.static.athome.eu/images/annonces2/image_{u_m}")
                sub_t = str(it.get("immotype") or it.get("propertySubType") or task["cat"])
                title = str(it.get("title") or f"{sub_t.title()} in {city} (#{lid})")[:200]
                out.append(_make_record(
                    domain=domain, cc=cc, listing_id=lid, url=full_url,
                    title=title, category=task["cat"], sub_type=sub_t, purpose=task["purpose"],
                    price_local=price_val, currency="EUR",
                    bedrooms=int(beds) if isinstance(beds, (int, float)) else None,
                    bathrooms=int(baths) if isinstance(baths, (int, float)) else None,
                    area_sqm=area_sqm, city=city, state=state, postal=postal,
                    full_address=", ".join(x for x in (street, postal, city) if x),
                    lat=lat, lon=lon, photos_urls=photos,
                    brokerage_name=brok, agent_phone=e164_ph or "",
                    description=desc,
                ))
            if len(items_json) < 10:
                break
            continue

        # Fallback: lightweight HTML link parser
        links = list(dict.fromkeys(re.findall(r'(?:https://www\.athome\.lu)?(/(?:vente|location)/[^"<> \']+?/id-\d+)', html)))
        if not links:
            break
        prices = re.findall(r'([\d\s.,]{3,12})\s*€', html)
        for idx, lk in enumerate(links):
            m_id = re.search(r'id-(\d+)', lk)
            lid = m_id.group(1) if m_id else lk
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            parts = [p for p in lk.strip("/").split("/") if p]
            city = parts[-2].replace("-", " ").title() if len(parts) >= 3 else "Luxembourg"
            ptype = parts[1].replace("-", " ").title() if len(parts) >= 2 else task["cat"]
            price_val = None
            if idx < len(prices):
                try: price_val = float(re.sub(r"[^\d]", "", prices[idx]))
                except Exception: pass
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.athome.lu{lk}",
                title=f"{ptype} in {city} (#{lid})",
                category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="EUR", city=city,
            ))
        if len(links) < 10:
            break
    return out


# ==================== ADAPTER 22: HYBEL.NO (Norway, zero-DOM HTML) ==================== #
def build_hybel_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    cities = [
        "", "oslo", "bergen", "trondheim", "stavanger", "tromso", "kristiansand", "drammen",
        "fredrikstad", "sandnes", "lillestrom", "asker", "baerum", "sarpsborg", "skien",
        "alesund", "sandefjord", "haugesund", "tonsberg", "moss", "porsgrunn", "bodo",
        "arendal", "hamar", "larvik", "halden", "lillehammer", "molde", "harstad", "gjovik",
        "kongsberg", "kristiansund", "narvik", "alta", "elverum", "horten", "grimstad",
        "kongsvinger", "steinkjer", "levanger", "stjordal", "mo-i-rana", "hammerfest",
        "voss", "førde", "sogndal", "notodden", "mandal", "flekkefjord", "bryne",
    ]
    types = ["", "rom-i-bofellesskap", "leilighet", "hybel", "hus"]
    for t in types:
        for c in cities:
            for blk in range(0, 6):
                tasks.append({"type": t, "city": c, "p_start": blk * 20 + 1, "p_end": (blk + 1) * 20})
    return tasks


def run_hybel_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "nb-NO,nb;q=0.9,en;q=0.8"}
    segs = [s for s in ("bolig-til-leie", task.get("type", ""), task.get("city", "")) if s]
    base = "https://hybel.no/" + "/".join(segs) + "/"
    for page in range(task["p_start"], task["p_end"] + 1):
        try:
            resp = sess.get(f"{base}?page={page}", headers=headers, timeout=14)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        links = list(dict.fromkeys(re.findall(r'href="(/bolig/\d+/[^"<> ]*)"', html)))
        if not links:
            break
        prices = re.findall(r'([\d\s.,]{3,10})\s*kr', html)
        for idx, lk in enumerate(links):
            m_id = re.search(r'/bolig/(\d+)/', lk)
            lid = m_id.group(1) if m_id else lk
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            slug = lk.rstrip("/").split("/")[-1].replace("-", " ").title()
            price_val = None
            if idx < len(prices):
                try: price_val = float(re.sub(r"[^\d]", "", prices[idx]))
                except Exception: pass
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://hybel.no{lk}",
                title=slug or f"Hybel {lid}",
                category="Residential", purpose="Rent",
                price_local=price_val, currency="NOK",
                city=task["city"].title() if task["city"] else "Norway",
            ))
        if len(links) < 6:
            break
    return out


# ==================== ADAPTER 23: 4ZIDA.RS (Serbia, 196 links/page zero-DOM HTML) ==================== #
def build_fourzida_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    modes = [
        ("prodaja-stanova", "Residential", "Sale"),
        ("izdavanje-stanova", "Residential", "Rent"),
        ("prodaja-kuca", "Residential", "Sale"),
        ("izdavanje-kuca", "Residential", "Rent"),
        ("prodaja-placeva", "Land", "Sale"),
        ("prodaja-poslovnih-prostora", "Commercial", "Sale"),
        ("izdavanje-poslovnih-prostora", "Commercial", "Rent"),
        ("prodaja-garaza-i-parkinga", "Commercial", "Sale"),
    ]
    cities = [
        "", "beograd", "beograd/novi-beograd", "beograd/zvezdara", "beograd/vozdovac",
        "beograd/vracar", "beograd/stari-grad", "beograd/zemun", "beograd/palilula",
        "beograd/cukarica", "beograd/savski-venac", "beograd/rakovica", "beograd/surcin",
        "beograd/grocka", "beograd/obrenovac", "beograd/lazarevac", "beograd/mladenovac",
        "novi-sad", "nis", "kragujevac", "subotica", "pancevo", "zrenjanin",
        "cacak", "kraljevo", "smederevo", "leskovac", "uzice", "valjevo", "krusevac",
        "sabac", "sombor", "zlatibor", "kopaonik", "vrnjacka-banja", "jagodina", "vrsac",
        "sremska-mitrovica", "pozarevac", "novi-pazar", "loznica", "indjija", "stara-pazova",
        "kikinda", "pirot", "zajecar", "bor", "vranje", "prokuplje", "paracin", "aranjelovac",
    ]
    price_bands = [(0, 60000), (60000, 110000), (110000, 180000), (180000, 300000), (300000, 0)]
    rent_bands = [(0, 400), (400, 750), (750, 1400), (1400, 0)]
    for seg, cat, purpose in modes:
        bands = rent_bands if purpose == "Rent" else price_bands
        for city in cities:
            for pmin, pmax in bands:
                tasks.append({"seg": seg, "city": city, "cat": cat, "purpose": purpose, "pmin": pmin, "pmax": pmax, "p_start": 1, "p_end": 60})
    # Also sweep all 4zida.rs/sitemap/ads/sale/* and rent/* sub-sitemaps (100..220 + newest)
    tasks.append({"sitemap_url": "https://www.4zida.rs/sitemap/ads/newest.xml"})
    for kind in ("sale", "rent"):
        for idx in range(100, 225):
            tasks.append({"sitemap_url": f"https://www.4zida.rs/sitemap/ads/{kind}/{idx}.xml"})
    return tasks


def run_fourzida_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "sr-RS,sr;q=0.9,en;q=0.8"}
    if task.get("sitemap_url"):
        try:
            resp = sess.get(task["sitemap_url"], headers=headers, timeout=14)
            if resp.status_code != 200:
                return out
            locs = re.findall(r"<loc>(https://www\.4zida\.rs/[^<]+)</loc>", resp.text)
        except Exception:
            return out
        for u in locs:
            parts = [p for p in u.replace("https://www.4zida.rs/", "").strip("/").split("/") if p]
            if len(parts) < 3:
                continue
            lid = parts[-1]
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            seg = parts[0]
            purpose = "Rent" if "izdavanje" in seg else "Sale"
            cat = "Land" if "placeva" in seg else ("Commercial" if ("poslovnih" in seg or "garaza" in seg) else "Residential")
            city = parts[1].replace("-", " ").title()
            neigh = parts[2].replace("-", " ").title() if len(parts) >= 4 else ""
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=u,
                title=f"{seg.replace('-', ' ').title()} - {city} {neigh}".strip(),
                category=cat, purpose=purpose,
                currency="EUR", city=city, neighborhood=neigh,
            ))
        return out
    base = f"https://www.4zida.rs/{task['seg']}/{task['city']}" if task.get("city") else f"https://www.4zida.rs/{task['seg']}"
    pq = ""
    if task.get("pmin", 0) > 0:
        pq += f"&skuplje_od={task['pmin']}"
    if task.get("pmax", 0) > 0:
        pq += f"&jeftinije_od={task['pmax']}"
    for page in range(task["p_start"], task["p_end"] + 1):
        url = f"{base}?strana={page}{pq}"
        try:
            resp = sess.get(url, headers=headers, timeout=14)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        links = list(dict.fromkeys(re.findall(rf'href="(/{task["seg"]}/[^"<>?#]+/[0-9a-f]{{16,}})"', html)))
        if not links:
            links = list(dict.fromkeys(re.findall(rf'href="(/{task["seg"]}/[^"<>?#]+/[^"<>?#]+/[^"<>?#]+)"', html)))
        if not links:
            break
        prices = re.findall(r'([\d.,]{3,12})\s*€', html)
        for idx, lk in enumerate(links):
            lid = lk.rstrip("/").split("/")[-1]
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            parts = [p for p in lk.strip("/").split("/") if p]
            city = parts[1].replace("-", " ").title() if len(parts) >= 2 else "Serbia"
            neigh = parts[2].replace("-", " ").title() if len(parts) >= 3 else ""
            price_val = None
            if idx < len(prices):
                try: price_val = float(re.sub(r"[^\d]", "", prices[idx]))
                except Exception: pass
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.4zida.rs{lk}",
                title=f"{task['seg'].replace('-', ' ').title()} - {city} {neigh}".strip(),
                category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="EUR", city=city, neighborhood=neigh,
            ))
        if len(links) < 10:
            break
    return out


# ==================== ADAPTER 24: REALITY.SK (Slovakia, zero-DOM search grid) ==================== #
def build_reality_sk_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    cats = [
        ("byty", "Residential"), ("domy", "Residential"), ("pozemky", "Land"),
        ("priestory", "Commercial"), ("objekty", "Commercial"), ("chaty-a-chalupy", "Residential"),
    ]
    cities = [
        "", "bratislava", "kosice", "presov", "zilina", "banska-bystrica", "nitra", "trnava",
        "trencin", "martin", "poprad", "prievidza", "zvolen", "povazska-bystrica", "michalovce",
        "nove-zamky", "spisska-nova-ves", "komarno", "humenne", "levice", "bardejov", "liptovsky-mikulas",
        "lucenec", "piestany", "ruzomberok", "topolcany", "trebisov", "cadca", "rimavska-sobota",
        "dubnica-nad-vahom", "pezinok", "dunajska-streda", "partizanske", "vranov-nad-toplou",
        "sala", "hlohovec", "brezno", "snina", "senica", "nove-mesto-nad-vahom", "malacky", "senec",
    ]
    for cat_slug, cat_label in cats:
        for trans, purpose in (("kupa", "Sale"), ("prenajom", "Rent")):
            for city in cities:
                for blk in range(0, 4):
                    tasks.append({
                        "cat_slug": cat_slug, "cat": cat_label, "trans": trans, "purpose": purpose,
                        "city": city, "p_start": blk * 25 + 1, "p_end": (blk + 1) * 25,
                    })
    return tasks


def run_reality_sk_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "sk-SK,sk;q=0.9,en;q=0.8"}
    segs = [s for s in (task["cat_slug"], task.get("city", ""), task["trans"]) if s]
    base = "https://www.reality.sk/" + "/".join(segs) + "/"
    for page in range(task["p_start"], task["p_end"] + 1):
        try:
            resp = sess.get(f"{base}?page={page}", headers=headers, timeout=12)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        links = list(dict.fromkeys(re.findall(r'href="(https://www\.reality\.sk/[^"<>?#]+/[A-Za-z0-9_-]{8,}/?)"', html)))
        if not links:
            links = list(dict.fromkeys(re.findall(r'href="(/(?:byty|domy|pozemky|priestory|objekty|chaty-a-chalupy)/[^"<>?#]+/[A-Za-z0-9_-]{8,}/?)"', html)))
        links = [l for l in links if not re.search(r'/(?:kupa|prenajom|podnajom|vymena)/?$', l)]
        if not links:
            break
        prices = re.findall(r'(\d[\d\s]{2,9})\s*€', html)
        for idx, lk in enumerate(links):
            full_u = lk if lk.startswith("http") else f"https://www.reality.sk{lk}"
            lid = full_u.rstrip("/").split("/")[-1]
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            price_val = None
            if idx < len(prices):
                try: price_val = float(re.sub(r"[^\d]", "", prices[idx]))
                except Exception: pass
            city_lbl = task["city"].replace("-", " ").title() if task.get("city") else "Slovakia"
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=full_u,
                title=f"{task['cat']} {task['purpose']} - {city_lbl}",
                category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="EUR", city=city_lbl,
            ))
        if len(links) < 8:
            break
    return out


# ==================== ADAPTER 25: MUBAWAB.MA / MUBAWAB.TN (23 listings/page zero-DOM search) ==================== #
def build_mubawab_tasks(domain: str) -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    cats = [
        ("apartments-for-sale", "Residential", "Sale"),
        ("apartments-for-rent", "Residential", "Rent"),
        ("houses-for-sale", "Residential", "Sale"),
        ("houses-for-rent", "Residential", "Rent"),
        ("villas-and-luxury-homes-for-sale", "Residential", "Sale"),
        ("villas-and-luxury-homes-for-rent", "Residential", "Rent"),
        ("land-for-sale", "Land", "Sale"),
        ("commercial-property-for-sale", "Commercial", "Sale"),
        ("commercial-property-for-rent", "Commercial", "Rent"),
        ("offices-for-rent", "Commercial", "Rent"),
    ]
    cities_ma = [
        "", "casablanca", "rabat", "marrakech", "tangier", "agadir", "fes", "kenitra", "mohammedia",
        "temara", "bouskoura", "dar-bouazza", "sale", "meknes", "oujda", "tetouan", "el-jadida",
        "essaouira", "nador", "martil", "harhoura", "skhirat", "settat", "beni-mellal", "berrechid",
    ]
    cities_tn = [
        "", "tunis", "ariana", "la-marsa", "sousse", "hammamet", "nabeul", "ben-arous", "sfax",
        "monastir", "bizerte", "mahdia", "djerba", "carthage", "gammarth", "lac-2", "el-menzah",
        "ennasr", "soukra", "radès", "manouba", "gabes", "kairouan", "gafsa",
    ]
    cities = cities_tn if domain.endswith(".tn") else cities_ma
    for cslug, cat, purpose in cats:
        for city in cities:
            for blk in range(0, 4):
                tasks.append({
                    "cslug": cslug, "cat": cat, "purpose": purpose, "city": city,
                    "p_start": blk * 20 + 1, "p_end": (blk + 1) * 20,
                })
    return tasks


def run_mubawab_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "en-US,en;q=0.9,fr;q=0.8"}
    cur = "TND" if domain.endswith(".tn") else "MAD"
    base = (
        f"https://www.{domain}/en/ct/{task['city']}/{task['cslug']}"
        if task.get("city") else f"https://www.{domain}/en/sc/{task['cslug']}"
    )
    link_re = re.compile(r'https://www\.' + re.escape(domain) + r'/(?:en|fr|ar)/a/(\d+)/([^"\'<> ?#]+)')
    for page in range(task["p_start"], task["p_end"] + 1):
        try:
            resp = sess.get(f"{base}:p:{page}", headers=headers, timeout=12)
            if resp.status_code == 429:
                time.sleep(1.5)
                resp = sess.get(f"{base}:p:{page}", headers=headers, timeout=12)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        matches = list(dict.fromkeys(link_re.findall(html)))
        if not matches:
            break
        prices = re.findall(r'([\d\s.,]{3,12})\s*(?:DH|MAD|TND|DT|EUR)', html)
        for idx, (lid, slug) in enumerate(matches):
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            price_val = None
            if idx < len(prices):
                try: price_val = float(re.sub(r"[^\d]", "", prices[idx]))
                except Exception: pass
            city_lbl = task["city"].replace("-", " ").title() if task.get("city") else ("Tunisia" if cur == "TND" else "Morocco")
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.{domain}/en/a/{lid}/{slug}",
                title=slug.replace("-", " ").title()[:120] or f"Mubawab {lid}",
                category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency=cur, city=city_lbl,
            ))
        if len(matches) < 10:
            break
    return out


# ==================== ADAPTER 26: ETUOVI.COM (Finland, SSR search grid) ==================== #
def build_etuovi_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    cities = [
        "", "helsinki", "espoo", "tampere", "vantaa", "oulu", "turku", "jyvaskyla", "kuopio",
        "lahti", "pori", "kouvola", "joensuu", "lappeenranta", "hameenlinna", "vaasa", "seinajoki",
        "rovaniemi", "mikkeli", "kotka", "salo", "porvoo", "kokkola", "hyvinkaa", "lohja",
        "jarvenpaa", "rauma", "tuusula", "kirkkonummi", "kajaani", "kerava", "nurmijarvi",
        "savonlinna", "nokia", "ylojarvi", "kangasala", "vihti", "riihimaki", "raisio", "kaarina",
        "lempaala", "siilinjarvi", "iisalmi", "tornio", "kuusamo", "kemi", "imatra", "raahe",
    ]
    modes = [
        ("myytavat-asunnot", "Residential", "Sale"),
        ("myytavat-loma-asunnot", "Residential", "Sale"),
        ("myytavat-tontit", "Land", "Sale"),
    ]
    for seg, cat, purpose in modes:
        for city in cities:
            for blk in range(0, 4):
                tasks.append({
                    "seg": seg, "cat": cat, "purpose": purpose, "city": city,
                    "p_start": blk * 20 + 1, "p_end": (blk + 1) * 20,
                })
    return tasks


def run_etuovi_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "fi-FI,fi;q=0.9,en;q=0.8"}
    base = f"https://www.etuovi.com/{task['seg']}/{task['city']}" if task.get("city") else f"https://www.etuovi.com/{task['seg']}"
    for page in range(task["p_start"], task["p_end"] + 1):
        try:
            resp = sess.get(f"{base}?sivu={page}", headers=headers, timeout=12)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        ids = list(dict.fromkeys(re.findall(r'/kohde/(\d+)', html)))
        if not ids:
            ids = list(dict.fromkeys(re.findall(r'"friendlyId"\s*:\s*"(\d+)"', html)))
        if not ids:
            break
        prices = re.findall(r'"searchPrice"\s*:\s*(\d+(?:\.\d+)?)', html)
        if not prices:
            prices = re.findall(r'(\d[\d\s]{2,9})\s*€', html)
        for idx, lid in enumerate(ids):
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            price_val = None
            if idx < len(prices):
                try: price_val = float(re.sub(r"[^\d.]", "", prices[idx]))
                except Exception: pass
            city_lbl = task["city"].replace("-", " ").title() if task.get("city") else "Finland"
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.etuovi.com/kohde/{lid}",
                title=f"{task['cat']} {task['purpose']} - {city_lbl} ({lid})",
                category=task["cat"], purpose=task["purpose"],
                price_local=price_val, currency="EUR", city=city_lbl,
            ))
        if len(ids) < 10:
            break
    return out


# ==================== ADAPTER 27: BOLIGSIDEN.DK (Denmark, pure public JSON REST API) ==================== #
def build_boligsiden_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    # Slice across Danish postcode ranges (1000..9990 in steps of 100) + property types
    for z in range(1000, 10000, 100):
        for ptype in ("villa", "condo", "terraced house", "holiday house", "cooperative", "farm", "hobby farm", "full year plot", "holiday plot"):
            tasks.append({"zmin": z, "zmax": z + 99, "ptype": ptype})
    return tasks


def run_boligsiden_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    headers = {"Accept": "application/json", "Origin": "https://www.boligsiden.dk", "Referer": "https://www.boligsiden.dk/"}
    from urllib.parse import quote
    ptype_q = quote(task["ptype"])
    cat = "Land" if "plot" in task["ptype"] else "Residential"
    for page in range(1, 45):
        url = (
            f"https://api.boligsiden.dk/search/cases?per_page=50&page={page}"
            f"&zipCodeMin={task['zmin']}&zipCodeMax={task['zmax']}&addressTypes={ptype_q}"
        )
        data = api_get_json(url, headers=headers)
        cases = (data or {}).get("cases") or []
        if not cases:
            break
        for c in cases:
            lid = str(c.get("caseID") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            addr = c.get("address") or {}
            city = addr.get("cityName") or (addr.get("municipality") or {}).get("name") or "Denmark"
            state = (addr.get("municipality") or {}).get("name") or ""
            postal = str(addr.get("zipCode") or "")
            road = addr.get("roadName") or ""
            hno = addr.get("houseNumber") or ""
            full_addr = ", ".join(x for x in (f"{road} {hno}".strip(), f"{postal} {city}".strip()) if x)
            title = c.get("descriptionTitle") or full_addr or f"Boligsiden {lid}"
            slug = c.get("slug") or lid
            coords = c.get("coordinates") or addr.get("coordinates") or {}
            price_val = float(c["priceCash"]) if isinstance(c.get("priceCash"), (int, float)) and c["priceCash"] > 0 else None
            area_val = float(c["housingArea"]) if isinstance(c.get("housingArea"), (int, float)) and c["housingArea"] > 0 else None
            rooms = c.get("numberOfRooms")
            baths = c.get("numberOfBathrooms") or c.get("numberOfToilets")
            realtor = c.get("realtor") or {}
            r_contact = realtor.get("contactInformation") or {}
            raw_phone = str(r_contact.get("phone") or "").strip()
            e164_phone = ""
            if raw_phone:
                digits = re.sub(r"[^\d+]", "", raw_phone)
                if digits.startswith("+"):
                    e164_phone = digits
                elif len(digits) == 8:
                    e164_phone = f"+45{digits}"
                elif len(digits) >= 9:
                    e164_phone = f"+{digits}"
            brokerage = str(realtor.get("name") or "").strip()
            photos: List[str] = []
            for img in (c.get("images") or [])[:10]:
                srcs = img.get("imageSources") or []
                if srcs and isinstance(srcs[-1], dict) and srcs[-1].get("url"):
                    photos.append(srcs[-1]["url"])
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.boligsiden.dk/addresses/{slug}",
                title=str(title)[:200],
                category=cat, sub_type=str(c.get("addressType") or task["ptype"]),
                purpose="sale",
                price_local=price_val, currency="DKK",
                area_sqm=area_val,
                bedrooms=int(rooms) if isinstance(rooms, (int, float)) else None,
                bathrooms=float(baths) if isinstance(baths, (int, float)) else None,
                city=str(city), state=str(state), postal=postal, full_address=full_addr,
                lat=coords.get("lat"), lon=coords.get("lon"),
                photos_count=len(c.get("images") or []), photos_urls=photos,
                brokerage_name=brokerage, agent_phone=e164_phone,
                description=str(c.get("descriptionBody") or "")[:1500],
            ))
        if len(cases) < 50:
            break
    return out


# ==================== ADAPTER 28: GUMTREE.COM (UK, 30 listings/page zero-DOM HTML) ==================== #
def build_gumtree_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    cats = [
        ("property-for-sale", "Residential", "Sale"),
        ("property-to-rent", "Residential", "Rent"),
        ("flats-houses", "Residential", "Rent"),
        ("property-to-share", "Residential", "Rent"),
        ("commercial-property-to-rent", "Commercial", "Rent"),
        ("commercial-property-for-sale", "Commercial", "Sale"),
        ("garages-parking-to-rent", "Commercial", "Rent"),
        ("land-for-sale", "Land", "Sale"),
    ]
    locs = [
        "uk", "london", "birmingham", "manchester", "leeds", "glasgow", "liverpool", "bristol",
        "sheffield", "edinburgh", "leicester", "coventry", "bradford", "cardiff", "belfast",
        "nottingham", "newcastle-upon-tyne", "brighton", "southampton", "portsmouth", "reading",
        "derby", "wolverhampton", "plymouth", "stoke-on-trent", "aberdeen", "swansea", "milton-keynes",
        "norwich", "luton", "oxford", "cambridge", "york", "bournemouth", "peterborough", "dundee",
        "essex", "kent", "surrey", "hampshire", "lancashire", "yorkshire", "devon", "cornwall",
        "sussex", "hertfordshire", "berkshire", "buckinghamshire", "cheshire", "scotland", "wales",
    ]
    for cslug, cat, purpose in cats:
        for loc in locs:
            for blk in range(0, 3):
                tasks.append({
                    "cslug": cslug, "cat": cat, "purpose": purpose, "loc": loc,
                    "p_start": blk * 20 + 1, "p_end": (blk + 1) * 20,
                })
    return tasks


def run_gumtree_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "en-GB,en;q=0.9"}
    for page in range(task["p_start"], task["p_end"] + 1):
        url = f"https://www.gumtree.com/{task['cslug']}/{task['loc']}/page{page}"
        try:
            resp = sess.get(url, headers=headers, timeout=12)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        # Pull exact titles & URLs from embedded CollectionPage JSON-LD itemListElement when present
        ld_titles: Dict[str, str] = {}
        for m_ld in re.finditer(r'<script[^>]+application/ld\+json[^>]*>(.*?)</script>', html, re.S):
            if "itemListElement" not in m_ld.group(1):
                continue
            try:
                jg = json.loads(m_ld.group(1))
                els = (jg.get("mainEntity") or jg).get("itemListElement") or []
                for el in els:
                    u_el = str(el.get("url") or "")
                    m_id = re.search(r'/(\d{7,12})(?:$|\?)', u_el)
                    if m_id and el.get("name"):
                        ld_titles[m_id.group(1)] = str(el["name"]).strip()
            except Exception:
                pass
        links = list(dict.fromkeys(re.findall(r'href="(/p/[^"<>?#]+/(\d{7,12}))"', html)))
        if not links:
            break
        prices = re.findall(r'£([\d,]{2,10})', html)
        imgs = re.findall(r'https://media\.gumtree\.com/[^"\'\s]+?\.(?:jpg|jpeg|webp)', html)
        for idx, (lk, lid) in enumerate(links):
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            parts = [p for p in lk.strip("/").split("/") if p]
            slug = ld_titles.get(lid) or (parts[-2].replace("-", " ").title() if len(parts) >= 3 else f"Gumtree {lid}")
            sub_t = parts[1].replace("-", " ").title() if len(parts) >= 2 else task["cslug"]
            m_bed = re.search(r'\b(\d{1,2})\s*(?:bed|bedroom|br)\b', slug, re.I)
            beds = int(m_bed.group(1)) if m_bed else None
            m_sq = re.search(r'\b(\d{2,5})\s*(?:sq\s*m|sqm|m2)\b', slug, re.I)
            area_sqm = float(m_sq.group(1)) if m_sq else None
            price_val = None
            if idx < len(prices):
                try: price_val = float(prices[idx].replace(",", ""))
                except Exception: pass
            city_lbl = task["loc"].replace("-", " ").title() if task["loc"] != "uk" else "United Kingdom"
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.gumtree.com{lk}",
                title=slug[:180],
                category=task["cat"], sub_type=sub_t,
                purpose="rent" if task["purpose"].lower() == "rent" else "sale",
                price_local=price_val, currency="GBP",
                bedrooms=beds, area_sqm=area_sqm, city=city_lbl,
                photos_urls=[imgs[idx]] if idx < len(imgs) else None,
            ))
        if len(links) < 12:
            break
    return out


# ==================== ADAPTER 29: SS.LV (Latvia, 63KB ultra-fast HTML, 30 listings/page) ==================== #
def build_ss_lv_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    cats = [
        ("flats", "Residential"), ("homes-summer-residences", "Residential"),
        ("plots-and-lands", "Land"), ("premises", "Commercial"),
        ("farms-estates", "Residential"), ("garages", "Commercial"),
    ]
    regions = [
        "riga", "riga-region", "jurmala", "liepaja-and-reg", "daugavpils-and-reg", "jelgava-and-reg",
        "ventspils-and-reg", "rezekne-and-reg", "valmiera-and-reg", "ogre-and-reg", "cesis-and-reg",
        "tukums-and-reg", "bauska-and-reg", "kuldiga-and-reg", "talsi-and-reg", "saldus-and-reg",
        "dobele-and-reg", "madona-and-reg", "jekabpils-and-reg", "aizkraukle-and-reg", "limbazi-and-reg",
        "gulbene-and-reg", "aluksne-and-reg", "balvi-and-reg", "kraslava-and-reg", "ludza-and-reg",
        "preili-and-reg", "valka-and-reg",
    ]
    for cslug, cat in cats:
        for reg in regions:
            for trans, purpose in (("sell", "Sale"), ("hand_over", "Rent")):
                tasks.append({"cslug": cslug, "cat": cat, "reg": reg, "trans": trans, "purpose": purpose})
    return tasks


def run_ss_lv_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "en-US,en;q=0.9"}
    base = f"https://www.ss.lv/en/real-estate/{task['cslug']}/{task['reg']}/{task['trans']}"
    city_lbl = task["reg"].replace("-and-reg", "").replace("-", " ").title()
    for page in range(1, 55):
        url = f"{base}/page{page}.html" if page > 1 else f"{base}/"
        try:
            resp = sess.get(url, headers=headers, timeout=10)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        rows = re.findall(r'<tr id="tr_\d+"[^>]*>(.*?)</tr>', html, re.S)
        if not rows:
            break
        new_in_page = 0
        for row_html in rows:
            m_lk = re.search(r'href="(/msg/en/real-estate/[^"<>?#]+\.html)"', row_html)
            if not m_lk:
                continue
            lk = m_lk.group(1)
            lid = lk.rstrip("/").split("/")[-1].replace(".html", "")
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            new_in_page += 1
            tds = [re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", t)).strip() for t in re.findall(r"<td[^>]*>(.*?)</td>", row_html, re.S)]
            title = tds[2] if len(tds) > 2 and tds[2] else f"{task['cat']} {task['purpose']} - {city_lbl}"
            addr_cell = tds[3] if len(tds) > 3 else ""
            neigh = addr_cell.split()[0] if addr_cell else ""
            beds = None
            area_sqm = None
            if task["cslug"] in ("flats", "homes-summer-residences") and len(tds) >= 6:
                if re.fullmatch(r"\d{1,2}", tds[4]):
                    beds = int(tds[4])
                m_area = re.search(r"(\d+(?:\.\d+)?)", tds[5])
                if m_area:
                    try: area_sqm = float(m_area.group(1))
                    except Exception: pass
            elif len(tds) >= 5:
                m_area = re.search(r"(\d+(?:\.\d+)?)", tds[4])
                if m_area:
                    try: area_sqm = float(m_area.group(1))
                    except Exception: pass
            price_val = None
            if tds:
                m_pr = re.search(r"([\d,]{2,12})\s*€", tds[-1])
                if m_pr:
                    try: price_val = float(m_pr.group(1).replace(",", ""))
                    except Exception: pass
            imgs = re.findall(r'<img[^>]+src="(https?://[^"]+)"', row_html)
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.ss.lv{lk}",
                title=title[:200],
                category=task["cat"], sub_type=task["cslug"],
                purpose="rent" if task["trans"] == "hand_over" else "sale",
                price_local=price_val, currency="EUR",
                bedrooms=beds, area_sqm=area_sqm,
                city=city_lbl, neighborhood=neigh, full_address=addr_cell,
                photos_count=len(imgs), photos_urls=imgs,
            ))
        if new_in_page == 0 or len(rows) < 10:
            break
    return out


# ==================== ADAPTER 30: IMMOWEB.BE (Belgium, 90 listings/page zero-DOM HTML) ==================== #
def build_immoweb_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    modes = [
        ("house-and-apartment", "for-sale", "Residential", "Sale"),
        ("house-and-apartment", "for-rent", "Residential", "Rent"),
        ("land", "for-sale", "Land", "Sale"),
        ("office-and-commercial", "for-sale", "Commercial", "Sale"),
        ("office-and-commercial", "for-rent", "Commercial", "Rent"),
        ("garage", "for-sale", "Commercial", "Sale"),
        ("garage", "for-rent", "Commercial", "Rent"),
    ]
    provinces = [
        "brussels", "antwerp", "east-flanders", "west-flanders", "flemish-brabant", "limburg",
        "hainaut", "liege", "luxembourg", "namur", "walloon-brabant",
    ]
    for ptype, trans, cat, purpose in modes:
        for prov in provinces:
            for blk in range(0, 6):
                tasks.append({
                    "ptype": ptype, "trans": trans, "cat": cat, "purpose": purpose, "prov": prov,
                    "p_start": blk * 25 + 1, "p_end": (blk + 1) * 25,
                })
    return tasks


def run_immoweb_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    import html as hlib
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "en-US,en;q=0.9,fr;q=0.8"}
    card_re = re.compile(r":classified=[\"']([^\"']+)[\"']")
    for page in range(task["p_start"], task["p_end"] + 1):
        url = f"https://www.immoweb.be/en/search/{task['ptype']}/{task['trans']}/{task['prov']}/province?countries=BE&page={page}"
        try:
            resp = sess.get(url, headers=headers, timeout=14)
            if resp.status_code != 200:
                break
            raw_html = resp.text
        except Exception:
            break
        cards = card_re.findall(raw_html)
        if not cards:
            break
        new_in_page = 0
        for raw_card in cards:
            try:
                obj = json.loads(hlib.unescape(raw_card))
            except Exception:
                continue
            lid = str(obj.get("id") or "")
            if not lid:
                continue
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            new_in_page += 1
            prop = obj.get("property") or {}
            loc = prop.get("location") or {}
            pr = obj.get("price") or {}
            tr_obj = obj.get("transaction") or {}
            sale_o = tr_obj.get("sale") or {}
            rent_o = tr_obj.get("rental") or {}
            price_raw = pr.get("mainValue") or sale_o.get("price") or rent_o.get("monthlyRentalPrice")
            price_val = float(price_raw) if isinstance(price_raw, (int, float)) and price_raw > 0 else None
            area_raw = prop.get("netHabitableSurface") or (prop.get("land") or {}).get("surface")
            area_val = float(area_raw) if isinstance(area_raw, (int, float)) and area_raw > 0 else None
            beds = prop.get("bedroomCount")
            baths = prop.get("bathroomCount")
            subtype = str(prop.get("subtype") or prop.get("type") or "").lower().replace("_", "-")
            city_lbl = str(loc.get("locality") or loc.get("district") or task["prov"].replace("-", " ").title())
            postal = str(loc.get("postalCode") or "")
            state = str(loc.get("province") or loc.get("region") or "")
            street = " ".join(x for x in (str(loc.get("street") or ""), str(loc.get("number") or "")) if x).strip()
            full_addr = ", ".join(x for x in (street, f"{postal} {city_lbl}".strip(), state) if x)
            slug_city = re.sub(r"[^a-z0-9]+", "-", city_lbl.lower()).strip("-") or "belgium"
            canonical = f"https://www.immoweb.be/en/classified/{subtype or 'property'}/{task['trans']}/{slug_city}/{postal or '1000'}/{lid}"
            title = prop.get("title") or f"{subtype.replace('-', ' ').title() or task['cat']} {task['purpose']} - {city_lbl} ({postal})"
            pics = (obj.get("media") or {}).get("pictures") or []
            photo_urls = [p.get("largeUrl") or p.get("mediumUrl") or p.get("smallUrl") for p in pics[:10] if isinstance(p, dict)]
            photo_urls = [u for u in photo_urls if u]
            brokerage = str(obj.get("customerName") or "").strip()
            ag_obj = obj.get("agent")
            agent_name = str(ag_obj.get("name") or "") if isinstance(ag_obj, dict) else ""
            pub = obj.get("publication") or {}
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=canonical,
                title=str(title)[:200],
                category=task["cat"], sub_type=subtype,
                purpose="rent" if task["trans"] == "for-rent" else "sale",
                price_local=price_val, currency="EUR",
                bedrooms=int(beds) if isinstance(beds, (int, float)) else None,
                bathrooms=float(baths) if isinstance(baths, (int, float)) else None,
                area_sqm=area_val,
                city=city_lbl, state=state, postal=postal, full_address=full_addr,
                lat=loc.get("latitude"), lon=loc.get("longitude"),
                photos_count=len(pics), photos_urls=photo_urls,
                brokerage_name=brokerage, agent_name=agent_name,
                date_posted=str(pub.get("creationDate") or ""),
            ))
        if new_in_page == 0 or len(cards) < 15:
            break
    return out


# ==================== ADAPTER 31: INDEX.HR (Croatia, 30 listings/page zero-DOM HTML) ==================== #
def build_index_hr_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    modes = [
        ("prodaja-stanova", "Residential", "Sale"),
        ("najam-stanova", "Residential", "Rent"),
        ("prodaja-kuca", "Residential", "Sale"),
        ("najam-kuca", "Residential", "Rent"),
        ("prodaja-zemljista", "Land", "Sale"),
        ("prodaja-poslovnih-prostora", "Commercial", "Sale"),
        ("najam-poslovnih-prostora", "Commercial", "Rent"),
        ("prodaja-garaza", "Commercial", "Sale"),
    ]
    for seg, cat, purpose in modes:
        for blk in range(0, 30):  # 30 blocks x 25 pages = 750 pages/category
            tasks.append({
                "seg": seg, "cat": cat, "purpose": purpose,
                "p_start": blk * 25 + 1, "p_end": (blk + 1) * 25,
            })
    return tasks


def run_index_hr_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "hr-HR,hr;q=0.9,en;q=0.8"}
    link_re = re.compile(r'(/oglasi/nekretnine/[^"\'<> ?#]+/oglas/([^/"\'<> ?#]+)/(\d{5,10}))')
    for page in range(task["p_start"], task["p_end"] + 1):
        url = f"https://www.index.hr/oglasi/nekretnine/{task['seg']}/pretraga?stranica={page}"
        try:
            resp = sess.get(url, headers=headers, timeout=12)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        matches = list(dict.fromkeys(link_re.findall(html)))
        if not matches:
            break
        prices = re.findall(r'([\d.,]{3,12})\s*€', html)
        for idx, (lk, slug, lid) in enumerate(matches):
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            title_s = slug.replace("-", " ").title()
            m_area = re.search(r'\b(\d{2,4})\s*m2\b', slug, re.I)
            area_sqm = float(m_area.group(1)) if m_area else None
            m_rooms = re.search(r'\b(\d)\s*(?:sobni|soban|s-db)\b', slug, re.I)
            beds = int(m_rooms.group(1)) if m_rooms else None
            price_val = None
            if idx < len(prices):
                try: price_val = float(re.sub(r"[^\d]", "", prices[idx]))
                except Exception: pass
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.index.hr{lk}",
                title=title_s[:180] or f"Index.hr {lid}",
                category=task["cat"], sub_type=task["seg"],
                purpose="rent" if task["purpose"].lower() == "rent" else "sale",
                price_local=price_val, currency="EUR",
                bedrooms=beds, area_sqm=area_sqm, city="Croatia",
            ))
        if len(matches) < 10:
            break
    return out


# ==================== ADAPTER 32: DOTPROPERTY.COM.PH (Philippines, 351k cap zero-DOM HTML) ==================== #
def build_dotproperty_ph_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    modes = [
        ("condos-for-sale", "Residential", "Sale"),
        ("houses-for-sale", "Residential", "Sale"),
        ("townhouses-for-sale", "Residential", "Sale"),
        ("villas-for-sale", "Residential", "Sale"),
        ("land-for-sale", "Land", "Sale"),
        ("commercial-for-sale", "Commercial", "Sale"),
        ("condos-for-rent", "Residential", "Rent"),
        ("houses-for-rent", "Residential", "Rent"),
        ("commercial-for-rent", "Commercial", "Rent"),
    ]
    locs = [
        "", "metro-manila", "metro-manila/makati", "metro-manila/taguig", "metro-manila/quezon-city",
        "metro-manila/pasig", "metro-manila/mandaluyong", "metro-manila/paranaque", "metro-manila/pasay",
        "metro-manila/muntinlupa", "metro-manila/manila", "metro-manila/las-pinas", "metro-manila/san-juan",
        "cebu", "cebu/cebu-city", "cebu/lapu-lapu", "cebu/mandaue", "cavite", "laguna", "rizal",
        "bulacan", "pampanga", "batangas", "davao-del-sur", "iloilo", "negros-occidental", "benguet", "palawan",
    ]
    for seg, cat, purpose in modes:
        for loc in locs:
            for blk in range(0, 6):
                tasks.append({
                    "seg": seg, "cat": cat, "purpose": purpose, "loc": loc,
                    "p_start": blk * 20 + 1, "p_end": (blk + 1) * 20,
                })
    return tasks


def run_dotproperty_ph_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "en-US,en;q=0.9"}
    base = f"https://www.dotproperty.com.ph/{task['seg']}/{task['loc']}" if task.get("loc") else f"https://www.dotproperty.com.ph/{task['seg']}"
    link_re = re.compile(r'href="(https://www\.dotproperty\.com\.ph/ads/([^"\'<> ?#]+)_([0-9a-f-]{12,}))"')
    for page in range(task["p_start"], task["p_end"] + 1):
        try:
            resp = sess.get(f"{base}?page={page}", headers=headers, timeout=12)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        matches = list(dict.fromkeys(link_re.findall(html)))
        if not matches:
            break
        prices = re.findall(r'₱\s*([\d,]{4,14})', html)
        for idx, (full_u, slug, lid) in enumerate(matches):
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            title = slug.replace("-", " ").title()
            m_bed = re.search(r'\b(\d{1,2})-bedroom\b', slug, re.I)
            beds = int(m_bed.group(1)) if m_bed else None
            price_val = None
            if idx < len(prices):
                try: price_val = float(prices[idx].replace(",", ""))
                except Exception: pass
            city_lbl = task["loc"].split("/")[-1].replace("-", " ").title() if task.get("loc") else "Philippines"
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=full_u,
                title=title[:180],
                category=task["cat"], sub_type=task["seg"],
                purpose="rent" if task["purpose"].lower() == "rent" else "sale",
                price_local=price_val, currency="PHP",
                bedrooms=beds, city=city_lbl,
            ))
        if len(matches) < 10:
            break
    return out


# ==================== ADAPTER 33: BOLIGPORTAL.DK (Denmark, 243k cap zero-DOM HTML) ==================== #
def build_boligportal_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    types = ["lejligheder", "vaerelser", "huse", "raekkehuse"]
    cities = [
        "k%C3%B8benhavn", "aarhus", "odense", "aalborg", "esbjerg", "randers", "kolding", "horsens",
        "vejle", "roskilde", "herning", "helsing%C3%B8r", "silkeborg", "n%C3%A6stved", "fredericia",
        "viborg", "k%C3%B8ge", "holstebro", "taastrup", "slagelse", "hiller%C3%B8d", "s%C3%B8nderborg",
        "svendborg", "hj%C3%B8rring", "frederikshavn", "haderslev", "skive", "ringsted", "nyborg", "kalundborg",
    ]
    for tp in types:
        for city in cities:
            for blk in range(0, 8):  # 8 blocks x 10 pages = 80 pages/city
                tasks.append({"tp": tp, "city": city, "p_start": blk * 10, "p_end": (blk + 1) * 10})
    return tasks


def run_boligportal_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    from urllib.parse import unquote
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "da-DK,da;q=0.9,en;q=0.8"}
    city_lbl = unquote(task["city"]).title()
    link_re = re.compile(r'href="(/(?:lejligheder|vaerelser|huse|raekkehuse)/[^"\'<> ?#]+?(\d+)m2-(\d+)-vaer-id-(\d+))"')
    for page in range(task["p_start"], task["p_end"]):
        offset = page * 18
        url = f"https://www.boligportal.dk/{task['tp']}/{task['city']}/?offset={offset}" if offset > 0 else f"https://www.boligportal.dk/{task['tp']}/{task['city']}/"
        try:
            resp = sess.get(url, headers=headers, timeout=10)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break

        # Primary: Rich embedded <script id="store" type="application/json"> -> props.page_props.results
        store_items = []
        m_st = re.search(r'<script id="store" type="application/json">(.*?)</script>', html, re.S)
        if m_st:
            try:
                jb = json.loads(m_st.group(1))
                store_items = ((jb.get("props") or {}).get("page_props") or {}).get("results") or []
            except Exception:
                store_items = []

        if store_items:
            for it in store_items:
                if not isinstance(it, dict):
                    continue
                lid = str(it.get("id") or "")
                if not lid:
                    continue
                with seen_lock:
                    if lid in seen:
                        continue
                    seen.add(lid)
                lk = str(it.get("url") or f"/{task['tp']}/{task['city']}/id-{lid}")
                full_url = lk if lk.startswith("http") else f"https://www.boligportal.dk{lk}"
                loc = it.get("location") or {}
                lat = float(loc["lat"]) if isinstance(loc.get("lat"), (int, float)) else None
                lon = float(loc["lng"]) if isinstance(loc.get("lng"), (int, float)) else None
                photos = [str(im["url"]) for im in (it.get("images") or [])[:10] if isinstance(im, dict) and im.get("url")]
                raw_ph = it.get("ad_phone_number") or ""
                e164_ph = normalize_phone_e164(str(raw_ph), "DK") if raw_ph else ""
                price_val = float(it["monthly_rent"]) if isinstance(it.get("monthly_rent"), (int, float)) else None
                area_sqm = float(it["size_m2"]) if isinstance(it.get("size_m2"), (int, float)) else None
                rooms = int(it["rooms"]) if isinstance(it.get("rooms"), (int, float)) else None
                out.append(_make_record(
                    domain=domain, cc=cc, listing_id=lid, url=full_url,
                    title=str(it.get("title") or f"{task['tp'].title()} - {city_lbl}")[:200],
                    category="Residential", sub_type=str(it.get("category") or task["tp"]), purpose="rent",
                    price_local=price_val, currency=str(it.get("monthly_rent_currency") or "DKK"),
                    bedrooms=rooms, area_sqm=area_sqm,
                    city=str(it.get("city") or city_lbl),
                    neighborhood=str(it.get("city_area") or ""),
                    postal=str(it.get("postal_code") or ""),
                    full_address=str(it.get("formatted_address") or it.get("display_address") or ""),
                    lat=lat, lon=lon, photos_urls=photos,
                    agent_name=str(it.get("group_member_contact_first_name") or ""),
                    agent_phone=e164_ph or "",
                    description=str(it.get("description") or "")[:1500],
                    date_posted=str(it.get("advertised_date") or it.get("created") or "")[:30],
                ))
            if len(store_items) < 10:
                break
            continue

        matches = list(dict.fromkeys(link_re.findall(html)))
        if not matches:
            break
        prices = re.findall(r'([\d.]{3,9})\s*kr', html)
        for idx, (lk, area_s, rooms_s, lid) in enumerate(matches):
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            price_val = None
            if idx < len(prices):
                try: price_val = float(prices[idx].replace(".", ""))
                except Exception: pass
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.boligportal.dk{lk}",
                title=f"{task['tp'].title()} {area_s}m² ({rooms_s} rooms) - {city_lbl}",
                category="Residential", sub_type=task["tp"], purpose="rent",
                price_local=price_val, currency="DKK",
                area_sqm=float(area_s), bedrooms=int(rooms_s), city=city_lbl,
            ))
        if len(matches) < 10:
            break
    return out


# ==================== ADAPTER 34: PROPERATI.COM.CO (Colombia, 31KB JSON-LD + 32/page) ==================== #
def build_properati_co_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    cities = [
        "", "bogota-d-c-colombia", "medellin-antioquia", "cali-valle-del-cauca", "barranquilla-atlantico",
        "cartagena-bolivar", "bucaramanga-santander", "santa-marta-magdalena", "pereira-risaralda",
        "envigado-antioquia", "chia-cundinamarca", "manizales-caldas", "armenia-quindio",
        "villavicencio-meta", "ibague-tolima", "cucuta-norte-de-santander", "neiva-huila",
        "soacha-cundinamarca", "bello-antioquia", "itagui-antioquia", "sabaneta-antioquia",
        "rionegro-antioquia", "floridablanca-santander", "palmira-valle-del-cauca", "cajica-cundinamarca",
    ]
    modes = [
        ("apartamento/venta", "Residential", "Sale"),
        ("apartamento/arriendo", "Residential", "Rent"),
        ("casa/venta", "Residential", "Sale"),
        ("casa/arriendo", "Residential", "Rent"),
        ("lote/venta", "Land", "Sale"),
        ("local/venta", "Commercial", "Sale"),
        ("local/arriendo", "Commercial", "Rent"),
        ("oficina/arriendo", "Commercial", "Rent"),
    ]
    for seg, cat, purpose in modes:
        for city in cities:
            for blk in range(0, 6):
                tasks.append({
                    "seg": seg, "cat": cat, "purpose": purpose, "city": city,
                    "p_start": blk * 15 + 1, "p_end": (blk + 1) * 15,
                })
    return tasks


def run_properati_co_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "es-CO,es;q=0.9,en;q=0.8"}
    base = f"https://www.properati.com.co/s/{task['city']}/{task['seg']}" if task.get("city") else f"https://www.properati.com.co/s/{task['seg']}"
    city_fallback = task["city"].split("-")[0].title() if task.get("city") else "Colombia"
    for page in range(task["p_start"], task["p_end"] + 1):
        url = f"{base}/{page}" if page > 1 else base
        try:
            resp = sess.get(url, headers=headers, timeout=12)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        # Prefer embedded JSON-LD structured items first
        added_page = 0
        for ld_raw in re.findall(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', html, re.S):
            try:
                obj = json.loads(ld_raw)
            except Exception:
                continue
            nodes = obj if isinstance(obj, list) else [obj]
            for n in nodes:
                if not isinstance(n, dict):
                    continue
                items = []
                if isinstance(n.get("mainEntity"), dict) and isinstance(n["mainEntity"].get("itemListElement"), list):
                    items = n["mainEntity"]["itemListElement"]
                elif isinstance(n.get("itemListElement"), list):
                    items = n["itemListElement"]
                for el in items:
                    it = el.get("item") if isinstance(el, dict) and isinstance(el.get("item"), dict) else el
                    if not isinstance(it, dict):
                        continue
                    u = str(it.get("url") or "")
                    if "/detalle/" not in u and "/proyecto/" not in u:
                        continue
                    lid = u.rstrip("/").split("/")[-1]
                    with seen_lock:
                        if lid in seen:
                            continue
                        seen.add(lid)
                    added_page += 1
                    offers = it.get("offers") or {}
                    pr = offers.get("price") if isinstance(offers, dict) else None
                    price_val = float(pr) if isinstance(pr, (int, float)) and pr > 0 else None
                    addr = it.get("address") or {}
                    city = addr.get("addressLocality") or city_fallback if isinstance(addr, dict) else city_fallback
                    state = addr.get("addressRegion") or "" if isinstance(addr, dict) else ""
                    geo = it.get("geo") or {}
                    img = it.get("image")
                    photos = [img] if isinstance(img, str) and img.startswith("http") else (img[:10] if isinstance(img, list) else [])
                    floor_sz = it.get("floorSize")
                    area_val = float(floor_sz.get("value")) if isinstance(floor_sz, dict) and isinstance(floor_sz.get("value"), (int, float)) else None
                    beds = it.get("numberOfBedrooms") or it.get("numberOfRooms")
                    baths = it.get("numberOfBathroomsTotal")
                    out.append(_make_record(
                        domain=domain, cc=cc, listing_id=lid, url=u,
                        title=str(it.get("name") or f"{task['cat']} {task['purpose']} - {city}")[:200],
                        category=task["cat"], sub_type=task["seg"].split("/")[0],
                        purpose="rent" if task["purpose"].lower() == "rent" else "sale",
                        price_local=price_val, currency="COP",
                        bedrooms=int(beds) if isinstance(beds, (int, float)) else None,
                        bathrooms=float(baths) if isinstance(baths, (int, float)) else None,
                        area_sqm=area_val, city=str(city), state=str(state),
                        lat=geo.get("latitude") if isinstance(geo, dict) else None,
                        lon=geo.get("longitude") if isinstance(geo, dict) else None,
                        photos_count=len(photos), photos_urls=photos,
                        description=str(it.get("description") or "")[:1000],
                    ))
        if added_page == 0:
            # Fallback to direct href extraction
            hrefs = list(dict.fromkeys(re.findall(r'href="(https://www\.properati\.com\.co/(?:detalle|proyecto)/[^"<> ?#]+)"', html)))
            if not hrefs:
                break
            prices = re.findall(r'\$\s*([\d.,]{6,16})', html)
            for idx, u in enumerate(hrefs):
                lid = u.rstrip("/").split("/")[-1]
                with seen_lock:
                    if lid in seen:
                        continue
                    seen.add(lid)
                added_page += 1
                price_val = None
                if idx < len(prices):
                    try: price_val = float(re.sub(r"[^\d]", "", prices[idx]))
                    except Exception: pass
                out.append(_make_record(
                    domain=domain, cc=cc, listing_id=lid, url=u,
                    title=f"{task['cat']} {task['purpose']} - {city_fallback}",
                    category=task["cat"], sub_type=task["seg"].split("/")[0],
                    purpose="rent" if task["purpose"].lower() == "rent" else "sale",
                    price_local=price_val, currency="COP", city=city_fallback,
                ))
        if added_page < 8:
            break
    return out


# ==================== ADAPTER 35: WORTIMMO.LU (Luxembourg, JSON-LD ItemList + 76/page) ==================== #
def build_wortimmo_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    modes = [
        ("buy", "Residential", "Sale"),
        ("rent", "Residential", "Rent"),
        ("buy/garage-parking", "Commercial", "Sale"),
        ("rent/garage-parking", "Commercial", "Rent"),
    ]
    for seg, cat, purpose in modes:
        for blk in range(0, 40):  # 40 blocks x 15 pages = 600 pages/mode
            tasks.append({"seg": seg, "cat": cat, "purpose": purpose, "p_start": blk * 15 + 1, "p_end": (blk + 1) * 15})
    return tasks


def run_wortimmo_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "en-US,en;q=0.9,fr;q=0.8"}
    link_re = re.compile(r'href="(/en/(?:buy|rent)-([^"<> ?#]+)-id_(\d+))"')
    for page in range(task["p_start"], task["p_end"] + 1):
        url = f"https://www.wortimmo.lu/en/{task['seg']}?page={page}"
        try:
            resp = sess.get(url, headers=headers, timeout=12)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        matches = list(dict.fromkeys(link_re.findall(html)))
        if not matches:
            break
        prices = re.findall(r'([\d\s.,]{3,12})\s*€', html)
        new_in_page = 0
        for idx, (lk, slug, lid) in enumerate(matches):
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            new_in_page += 1
            parts = slug.split("-")
            city_lbl = parts[-1].title() if parts else "Luxembourg"
            price_val = None
            if idx < len(prices):
                try: price_val = float(re.sub(r"[^\d]", "", prices[idx]))
                except Exception: pass
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.wortimmo.lu{lk}",
                title=slug.replace("-", " ").title()[:180],
                category=task["cat"], sub_type=task["seg"].split("/")[-1],
                purpose="rent" if task["purpose"].lower() == "rent" else "sale",
                price_local=price_val, currency="EUR", city=city_lbl,
            ))
        if new_in_page == 0 or len(matches) < 10:
            break
    return out


# ==================== ADAPTER 36: NJUSKALO.HR (Croatia #1 portal, 40/page zero-DOM HTML) ==================== #
def build_njuskalo_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    modes = [
        ("prodaja-stanova", "Residential", "Sale"),
        ("iznajmljivanje-stanova", "Residential", "Rent"),
        ("prodaja-kuca", "Residential", "Sale"),
        ("iznajmljivanje-kuca", "Residential", "Rent"),
        ("prodaja-zemljista", "Land", "Sale"),
        ("prodaja-poslovnih-prostora", "Commercial", "Sale"),
        ("iznajmljivanje-poslovnih-prostora", "Commercial", "Rent"),
        ("prodaja-garaza", "Commercial", "Sale"),
    ]
    for seg, cat, purpose in modes:
        for blk in range(0, 40):  # 40 blocks x 25 pages = 1,000 pages/category
            tasks.append({"seg": seg, "cat": cat, "purpose": purpose, "p_start": blk * 25 + 1, "p_end": (blk + 1) * 25})
    return tasks


def run_njuskalo_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "hr-HR,hr;q=0.9,en;q=0.8"}
    link_re = re.compile(r'href="(/nekretnine/([^"<> ?#]+)-oglas-(\d+))"')
    for page in range(task["p_start"], task["p_end"] + 1):
        url = f"https://www.njuskalo.hr/{task['seg']}?page={page}"
        try:
            resp = sess.get(url, headers=headers, timeout=12)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        matches = list(dict.fromkeys(link_re.findall(html)))
        if not matches:
            break
        prices = re.findall(r'([\d.]{3,12})\s*€', html)
        new_in_page = 0
        for idx, (lk, slug, lid) in enumerate(matches):
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            new_in_page += 1
            m_area = re.search(r'(\d+(?:\.\d+)?)\s*-?\s*m2', slug, re.I)
            area_sqm = float(m_area.group(1)) if m_area else None
            price_val = None
            if idx < len(prices):
                try: price_val = float(re.sub(r"[^\d]", "", prices[idx]))
                except Exception: pass
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.njuskalo.hr{lk}",
                title=slug.replace("-", " ").title()[:180],
                category=task["cat"], sub_type=task["seg"],
                purpose="rent" if task["purpose"].lower() == "rent" else "sale",
                price_local=price_val, currency="EUR",
                area_sqm=area_sqm, city="Croatia",
            ))
        if new_in_page == 0 or len(matches) < 10:
            break
    return out


# ==================== ADAPTER 37: BEYTIC.COM (Algeria, 20/page zero-DOM HTML) ==================== #
def build_beytic_tasks() -> List[Dict[str, Any]]:
    tasks: List[Dict[str, Any]] = []
    for blk in range(0, 60):  # 60 blocks x 20 pages = 1,200 pages
        tasks.append({"p_start": blk * 20 + 1, "p_end": (blk + 1) * 20})
    return tasks


def run_beytic_task(domain: str, cc: str, task: Dict[str, Any], seen: Set[str], seen_lock: threading.Lock) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    sess = get_api_session()
    headers = {"Accept": "text/html,application/xhtml+xml", "Accept-Language": "fr-DZ,fr;q=0.9,en;q=0.8"}
    link_re = re.compile(r'href="(/annonces-immobilieres/(\d+)-([^"<> ?#]+))"')
    for page in range(task["p_start"], task["p_end"] + 1):
        url = f"https://www.beytic.com/annonces-immobilieres/?page={page}"
        try:
            resp = sess.get(url, headers=headers, timeout=12)
            if resp.status_code != 200:
                break
            html = resp.text
        except Exception:
            break
        matches = list(dict.fromkeys(link_re.findall(html)))
        if not matches:
            break
        prices = re.findall(r'([\d\s.,]{2,12})\s*(?:DA|DZD|Millions|Milliards)', html, re.I)
        new_in_page = 0
        for idx, (lk, lid, slug) in enumerate(matches):
            with seen_lock:
                if lid in seen:
                    continue
                seen.add(lid)
            new_in_page += 1
            purpose = "rent" if slug.startswith("location") else "sale"
            cat = "Land" if "terrain" in slug else ("Commercial" if any(k in slug for k in ("local", "bureau", "hangar")) else "Residential")
            parts = slug.split("-")
            city_lbl = parts[-1].title() if len(parts) >= 2 else "Algeria"
            neigh = parts[-2].title() if len(parts) >= 3 else ""
            price_val = None
            if idx < len(prices):
                try: price_val = float(re.sub(r"[^\d]", "", prices[idx]))
                except Exception: pass
            out.append(_make_record(
                domain=domain, cc=cc, listing_id=lid,
                url=f"https://www.beytic.com{lk}",
                title=slug.replace("-", " ").title()[:180],
                category=cat, purpose=purpose,
                price_local=price_val, currency="DZD",
                city=city_lbl, neighborhood=neigh,
            ))
        if new_in_page == 0 or len(matches) < 8:
            break
    return out


def _flush_v5_shard_bg(
    db_path: Path, work_dir: Path, domain: str, cc: str, shard_index: int,
    shard_prefix: str, rclone_dest: str, ckpt_filename: str, totals_filename: str,
    ckpt_lock: threading.Lock, live_ckpt_ref: Dict[str, Any],
) -> int:
    conn = sqlite3.connect(str(db_path), timeout=60)
    xref = cross_reference_contacts(conn)
    conn.close()
    scorecard = compute_db_quality_scorecard(db_path, domain)
    shard_name = f"{shard_prefix}{shard_index:04d}"
    shard_dir = work_dir / shard_name
    summary = export_shard_deliverables(
        db_path=db_path, out_dir=shard_dir, portal_domain=domain, shard_index=shard_index,
        extra_meta={"country_code": cc, "engine": "v5.0_json_api", "shard_name": shard_name, "contacts_cross_referenced": xref, "quality_scorecard": scorecard},
    )
    shard_rows = summary["total_listings"]
    logger.info(
        "[%s] v5.0 %s: %d rows | verdict=%s | avail_acc=%.1f%% (%d/12 cols) | brand_poll=%d",
        domain, shard_name, shard_rows, scorecard["verdict"],
        scorecard["available_field_accuracy_pct"], scorecard["available_columns"], scorecard["brand_pollution_count"],
    )
    if rclone_dest and shard_rows > 0:
        remote_shard = f"{rclone_dest}/{shard_name}"
        rclone_cmd(["copy", "--checksum", "-v", str(shard_dir), remote_shard], check=True)
        rclone_cmd(["check", str(shard_dir), remote_shard], check=False)

    with ckpt_lock:
        live_ckpt_ref["next_shard_index"] = max(int(live_ckpt_ref.get("next_shard_index", 1)), shard_index + 1)
        live_ckpt_ref["total_extracted"] = int(live_ckpt_ref.get("total_extracted", 0)) + shard_rows
        live_ckpt_ref["shards_uploaded"] = int(live_ckpt_ref.get("shards_uploaded", 0)) + (1 if shard_rows > 0 else 0)
        live_ckpt_ref["last_verdict"] = scorecard["verdict"]
        live_ckpt_ref["last_avail_accuracy_pct"] = scorecard["available_field_accuracy_pct"]
        live_ckpt_ref["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
        ckpt_copy = dict(live_ckpt_ref)

    if rclone_dest and shard_rows > 0:
        cf = work_dir / ckpt_filename
        cf.write_text(json.dumps(ckpt_copy, indent=2), encoding="utf-8")
        rclone_cmd(["copyto", "--checksum", str(cf), f"{rclone_dest}/{ckpt_filename}"], check=False)
        tf = work_dir / totals_filename
        tf.write_text(json.dumps({
            "portal_domain": domain, "country_code": cc, "engine": "v5.0_json_api",
            "total_listings": ckpt_copy["total_extracted"], "shards_uploaded": ckpt_copy["shards_uploaded"],
            "verdict": scorecard["verdict"], "available_field_accuracy_pct": scorecard["available_field_accuracy_pct"],
            "status": ckpt_copy.get("status", "IN_PROGRESS"), "updated_at_utc": ckpt_copy["updated_at_utc"],
        }, indent=2), encoding="utf-8")
        rclone_cmd(["copyto", "--checksum", str(tf), f"{rclone_dest}/{totals_filename}"], check=False)

    shutil.rmtree(shard_dir, ignore_errors=True)
    for ext in ("", "-wal", "-shm"):
        Path(f"{db_path}{ext}").unlink(missing_ok=True)
    return shard_rows


def _slice_key(adapter: str, task: Dict[str, Any]) -> str:
    return f"{adapter}|" + "|".join(f"{k}={task[k]}" for k in sorted(task.keys()))


def _check_ledger_frozen(domain: str, work_dir: Path, rclone_dest: str) -> bool:
    """Checks canonical global_extraction_ledger.json to guarantee 0% rework on sealed portals."""
    ledger_path = Path("global_extraction_ledger.json")
    if rclone_dest:
        remote_ledger = "gdrive:Global_Cloud_Swarm_Exports/telemetry/global_extraction_ledger.json"
        dl = work_dir / "global_extraction_ledger.json"
        if rclone_cmd(["copyto", remote_ledger, str(dl)], check=False, retries=1) and dl.exists():
            ledger_path = dl
    if not ledger_path.exists():
        return False
    try:
        data = json.loads(ledger_path.read_text(encoding="utf-8"))
        entry = (data.get("portals") or {}).get(domain)
        if entry and entry.get("freeze") is True:
            logger.info(
                "[%s] FROZEN in canonical ledger (source=%s, rows=%s, acc=%s%%) -> ZERO-REWORK SKIP.",
                domain, entry.get("canonical_source"), entry.get("verified_rows"), entry.get("accuracy_pct"),
            )
            return True
    except Exception:
        pass
    return False


def main() -> None:
    global _REQUEST_JITTER_SEC
    parser = argparse.ArgumentParser(description="Engine v5.1 Zero-Rework JSON Search/Pagination API Worker")
    parser.add_argument(
        "--adapter", required=True,
        choices=[
            "bienici", "olx_v1", "chotot", "mudah",
            "leboncoin", "subito", "immobiliare", "marktplaats", "olx_br", "seloger",
            "olx_in", "divar", "haraj", "fotocasa", "magicbricks",
            "sheypoor", "kijiji", "suumo",
            "dom_ria", "willhaben", "athome_lu", "hybel", "fourzida",
            "reality_sk", "mubawab", "etuovi",
            "boligsiden", "gumtree", "ss_lv", "immoweb", "index_hr",
            "dotproperty_ph", "boligportal",
            "properati_co", "wortimmo", "njuskalo", "beytic",
        ],
    )
    parser.add_argument("--domain", required=True)
    parser.add_argument("--country-code", required=True)
    parser.add_argument("--capacity", type=int, default=500000)
    parser.add_argument("--workers", type=int, default=24)
    parser.add_argument("--jitter", type=float, default=0.0, help="Polite per-request jitter in seconds (e.g. 0.25 for OLX/Mudah)")
    parser.add_argument("--early-abort-acc", type=float, default=70.0, help="200-row early-abort min accuracy %% (0 to disable)")
    parser.add_argument("--ignore-ledger", action="store_true", help="Bypass canonical ledger freeze check")
    parser.add_argument("--ignore-checkpoint", action="store_true", help="Run all grid slices even if prior checkpoint marked old slices done")
    parser.add_argument("--shard-size", type=int, default=50000)
    parser.add_argument("--batch-size", type=int, default=10000)
    parser.add_argument("--max-minutes", type=int, default=290)
    parser.add_argument("--max-items", type=int, default=0)
    parser.add_argument("--partition-id", type=int, default=0)
    parser.add_argument("--num-partitions", type=int, default=1)
    parser.add_argument("--work-dir", default="/tmp/v5_work")
    parser.add_argument("--rclone-dest", default="")
    args = parser.parse_args()

    _REQUEST_JITTER_SEC = max(0.0, float(args.jitter))
    domain = args.domain.strip().lower()
    cc = args.country_code.strip().upper()
    if cc not in COUNTRY_META:
        cc = "US"

    num_parts = max(1, int(args.num_partitions))
    part_id = max(0, min(int(args.partition_id), num_parts - 1))
    is_sharded = num_parts > 1

    shard_prefix = f"shard_v5_p{part_id}_" if is_sharded else "shard_v5_"
    ckpt_filename = f"checkpoint_p{part_id}.json" if is_sharded else "checkpoint.json"
    totals_filename = f"portal_totals_p{part_id}.json" if is_sharded else "portal_totals.json"

    cap_limit = int(args.capacity * 1.10) if args.capacity > 0 else 0
    work_dir = Path(args.work_dir) / f"{domain}_p{part_id}"
    work_dir.mkdir(parents=True, exist_ok=True)

    # Zero-Rework Gate #1: Canonical Ledger Freeze Check
    if not args.ignore_ledger and _check_ledger_frozen(domain, work_dir, args.rclone_dest):
        return

    start_ts = time.time()
    deadline_ts = start_ts + (args.max_minutes * 60)

    # Build grid tasks
    if args.adapter == "bienici":
        all_tasks = build_bienici_tasks()
        runner_fn = run_bienici_task
    elif args.adapter == "olx_v1":
        all_tasks = build_olx_tasks(domain)
        runner_fn = run_olx_task
    elif args.adapter == "chotot":
        all_tasks = build_chotot_tasks()
        runner_fn = run_chotot_task
    elif args.adapter == "leboncoin":
        all_tasks = build_leboncoin_tasks()
        runner_fn = run_leboncoin_task
    elif args.adapter == "subito":
        all_tasks = build_subito_tasks()
        runner_fn = run_subito_task
    elif args.adapter == "immobiliare":
        all_tasks = build_immobiliare_tasks()
        runner_fn = run_immobiliare_task
    elif args.adapter == "marktplaats":
        all_tasks = build_marktplaats_tasks()
        runner_fn = run_marktplaats_task
    elif args.adapter == "olx_br":
        all_tasks = build_olx_br_tasks()
        runner_fn = run_olx_br_task
    elif args.adapter == "seloger":
        all_tasks = build_seloger_tasks()
        runner_fn = run_seloger_task
    elif args.adapter == "olx_in":
        all_tasks = build_olx_in_tasks()
        runner_fn = run_olx_in_task
    elif args.adapter == "divar":
        all_tasks = build_divar_tasks()
        runner_fn = run_divar_task
    elif args.adapter == "haraj":
        all_tasks = build_haraj_tasks()
        runner_fn = run_haraj_task
    elif args.adapter == "fotocasa":
        all_tasks = build_fotocasa_tasks()
        runner_fn = run_fotocasa_task
    elif args.adapter == "magicbricks":
        all_tasks = build_magicbricks_tasks()
        runner_fn = run_magicbricks_task
    elif args.adapter == "sheypoor":
        all_tasks = build_sheypoor_tasks()
        runner_fn = run_sheypoor_task
    elif args.adapter == "kijiji":
        all_tasks = build_kijiji_tasks()
        runner_fn = run_kijiji_task
    elif args.adapter == "suumo":
        all_tasks = build_suumo_tasks()
        runner_fn = run_suumo_task
    elif args.adapter == "dom_ria":
        all_tasks = build_dom_ria_tasks()
        runner_fn = run_dom_ria_task
    elif args.adapter == "willhaben":
        all_tasks = build_willhaben_tasks()
        runner_fn = run_willhaben_task
    elif args.adapter == "athome_lu":
        all_tasks = build_athome_lu_tasks()
        runner_fn = run_athome_lu_task
    elif args.adapter == "hybel":
        all_tasks = build_hybel_tasks()
        runner_fn = run_hybel_task
    elif args.adapter == "fourzida":
        all_tasks = build_fourzida_tasks()
        runner_fn = run_fourzida_task
    elif args.adapter == "reality_sk":
        all_tasks = build_reality_sk_tasks()
        runner_fn = run_reality_sk_task
    elif args.adapter == "mubawab":
        all_tasks = build_mubawab_tasks(domain)
        runner_fn = run_mubawab_task
    elif args.adapter == "etuovi":
        all_tasks = build_etuovi_tasks()
        runner_fn = run_etuovi_task
    elif args.adapter == "boligsiden":
        all_tasks = build_boligsiden_tasks()
        runner_fn = run_boligsiden_task
    elif args.adapter == "gumtree":
        all_tasks = build_gumtree_tasks()
        runner_fn = run_gumtree_task
    elif args.adapter == "ss_lv":
        all_tasks = build_ss_lv_tasks()
        runner_fn = run_ss_lv_task
    elif args.adapter == "immoweb":
        all_tasks = build_immoweb_tasks()
        runner_fn = run_immoweb_task
    elif args.adapter == "index_hr":
        all_tasks = build_index_hr_tasks()
        runner_fn = run_index_hr_task
    elif args.adapter == "dotproperty_ph":
        all_tasks = build_dotproperty_ph_tasks()
        runner_fn = run_dotproperty_ph_task
    elif args.adapter == "boligportal":
        all_tasks = build_boligportal_tasks()
        runner_fn = run_boligportal_task
    elif args.adapter == "properati_co":
        all_tasks = build_properati_co_tasks()
        runner_fn = run_properati_co_task
    elif args.adapter == "wortimmo":
        all_tasks = build_wortimmo_tasks()
        runner_fn = run_wortimmo_task
    elif args.adapter == "njuskalo":
        all_tasks = build_njuskalo_tasks()
        runner_fn = run_njuskalo_task
    elif args.adapter == "beytic":
        all_tasks = build_beytic_tasks()
        runner_fn = run_beytic_task
    else:
        all_tasks = build_mudah_tasks()
        runner_fn = run_mudah_task

    # Zero-Rework Gate #2: Pull existing checkpoint & resume completed_slices
    checkpoint: Dict[str, Any] = {
        "portal_domain": domain, "country_code": cc, "engine": "v5.1_json_api",
        "partition_id": part_id, "num_partitions": num_parts,
        "next_shard_index": 1, "total_extracted": 0, "shards_uploaded": 0,
        "completed_slices": [], "completed_sitemaps": [], "total_sitemaps": len(all_tasks), "status": "IN_PROGRESS",
    }
    if args.rclone_dest:
        remote_ckpt = f"{args.rclone_dest}/{ckpt_filename}"
        local_ckpt = work_dir / ckpt_filename
        if rclone_cmd(["copyto", remote_ckpt, str(local_ckpt)], check=False, retries=1) and local_ckpt.exists():
            try:
                loaded = json.loads(local_ckpt.read_text(encoding="utf-8"))
                checkpoint.update(loaded)
                checkpoint["engine"] = "v5.1_json_api"
                checkpoint["total_sitemaps"] = len(all_tasks)
                checkpoint.setdefault("completed_slices", [])
                logger.info(
                    "[%s][p%d/%d] Resumed checkpoint: next_shard=%d | prev_rows=%d | completed_slices=%d",
                    domain, part_id, num_parts, checkpoint["next_shard_index"],
                    checkpoint["total_extracted"], len(checkpoint["completed_slices"]),
                )
            except Exception as e:
                logger.warning("[%s] Could not parse prior checkpoint: %s", domain, e)

    # Layer 2 Utilization-Lock: Deterministic shuffle before modulo partitioning so every lane
    # gets an identical mix of dense capital-city slices and sparse rural slices (eliminates 4x lane skew!)
    import random as _rnd
    _shuffled_tasks = list(all_tasks)
    _rnd.Random(42).shuffle(_shuffled_tasks)
    done_slices: Set[str] = set() if args.ignore_checkpoint else set(checkpoint.get("completed_slices") or [])
    part_tasks = [t for i, t in enumerate(_shuffled_tasks) if i % num_parts == part_id] if is_sharded else _shuffled_tasks
    my_tasks = [t for t in part_tasks if _slice_key(args.adapter, t) not in done_slices]
    logger.info(
        "[%s][p%d/%d] Engine v5.1 (%s): %d remaining / %d partition tasks (skipped %d done) | workers=%d | jitter=%.2fs | cap=%d",
        domain, part_id, num_parts, args.adapter, len(my_tasks), len(part_tasks),
        len(part_tasks) - len(my_tasks), args.workers, _REQUEST_JITTER_SEC, cap_limit,
    )
    if not my_tasks:
        logger.info("[%s][p%d/%d] All grid slices already completed -> ZERO-REWORK EXIT.", domain, part_id, num_parts)
        return

    ckpt_lock = threading.Lock()
    seen: Set[str] = set()
    seen_lock = threading.Lock()
    uploader = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    upload_futures: List[concurrent.futures.Future] = []

    shard_index = max(1, int(checkpoint.get("next_shard_index") or 1))
    db_path = work_dir / f"active_{shard_prefix}{shard_index:04d}.sqlite"
    conn = init_shard_db(db_path)
    shard_count = 0
    run_ingested = 0
    early_gate_checked = False
    batch_buf: List[Dict[str, Any]] = []
    part_cap = max(1000, cap_limit // num_parts) if (cap_limit > 0 and is_sharded) else cap_limit
    prev_extracted = int(checkpoint.get("total_extracted") or 0)
    stop_reason: Optional[str] = None

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as ex:
        task_iter = iter(my_tasks)
        in_flight: Dict[concurrent.futures.Future, str] = {}
        max_if = args.workers * 2

        def refill() -> None:
            while len(in_flight) < max_if and time.time() < deadline_ts and not stop_reason:
                try:
                    t = next(task_iter)
                    skey = _slice_key(args.adapter, t)
                    in_flight[ex.submit(runner_fn, domain, cc, t, seen, seen_lock)] = skey
                except StopIteration:
                    break

        refill()
        while in_flight:
            done, _ = concurrent.futures.wait(list(in_flight.keys()), return_when=concurrent.futures.FIRST_COMPLETED)
            for fut in done:
                skey = in_flight.pop(fut)
                try:
                    recs = fut.result() or []
                    with ckpt_lock:
                        done_slices.add(skey)
                        checkpoint["completed_slices"] = list(done_slices)
                except Exception:
                    recs = []
                if recs:
                    batch_buf.extend(recs)

                # Zero-Rework Gate #3: 200-Row Early-Abort Accuracy & Brand-Pollution Check
                if not early_gate_checked and args.early_abort_acc > 0 and (shard_count + len(batch_buf)) >= 200:
                    early_gate_checked = True
                    if batch_buf:
                        ins = upsert_batch(conn, batch_buf, [])
                        shard_count += ins
                        run_ingested += ins
                        batch_buf.clear()
                    sc_early = compute_db_quality_scorecard(db_path, domain)
                    logger.info(
                        "[%s][p%d/%d] 200-row early accuracy gate: acc=%.1f%% (min=%.1f%%) | brand_poll=%d | verdict=%s",
                        domain, part_id, num_parts, sc_early["available_field_accuracy_pct"],
                        args.early_abort_acc, sc_early["brand_pollution_count"], sc_early["verdict"],
                    )
                    if sc_early["brand_pollution_count"] > 0 or sc_early["available_field_accuracy_pct"] < args.early_abort_acc:
                        stop_reason = "EARLY_ABORT_LOW_ACCURACY"
                        logger.warning("[%s] Early-abort triggered! Halting before wasting runner hours.", domain)
                        break

                if len(batch_buf) >= args.batch_size:
                    ins = upsert_batch(conn, batch_buf, [])
                    shard_count += ins
                    run_ingested += ins
                    batch_buf.clear()
                    elapsed = max(1.0, time.time() - start_ts)
                    logger.info("[%s][p%d/%d] v5.1 WAL commit | shard=%d | run_total=%d | rate=%.1f items/sec",
                                domain, part_id, num_parts, shard_count, run_ingested, run_ingested / elapsed)
                if shard_count >= args.shard_size:
                    if batch_buf:
                        ins = upsert_batch(conn, batch_buf, [])
                        shard_count += ins
                        run_ingested += ins
                        batch_buf.clear()
                    conn.close()
                    upload_futures.append(uploader.submit(
                        _flush_v5_shard_bg, db_path, work_dir, domain, cc, shard_index,
                        shard_prefix, args.rclone_dest, ckpt_filename, totals_filename, ckpt_lock, checkpoint,
                    ))
                    shard_index += 1
                    db_path = work_dir / f"active_{shard_prefix}{shard_index:04d}.sqlite"
                    conn = init_shard_db(db_path)
                    shard_count = 0
                if args.max_items > 0 and (run_ingested + len(batch_buf)) >= args.max_items:
                    stop_reason = "MAX_ITEMS_TEST"
                    break
                if part_cap > 0 and (prev_extracted + run_ingested + len(batch_buf)) >= part_cap:
                    stop_reason = "CAPACITY_CAP_REVIEW"
                    break
            if stop_reason or time.time() >= deadline_ts:
                for f in list(in_flight.keys()):
                    f.cancel()
                break
            refill()

    if batch_buf and stop_reason != "EARLY_ABORT_LOW_ACCURACY":
        ins = upsert_batch(conn, batch_buf, [])
        shard_count += ins
        run_ingested += ins
        batch_buf.clear()

    with ckpt_lock:
        if stop_reason == "EARLY_ABORT_LOW_ACCURACY":
            checkpoint["status"] = "EARLY_ABORT_LOW_ACCURACY"
        elif stop_reason and stop_reason != "MAX_ITEMS_TEST":
            checkpoint["status"] = stop_reason
        elif time.time() >= deadline_ts:
            checkpoint["status"] = "IN_PROGRESS"
        else:
            checkpoint["status"] = "COMPLETED"

    if shard_count > 0 and stop_reason != "EARLY_ABORT_LOW_ACCURACY":
        conn.close()
        upload_futures.append(uploader.submit(
            _flush_v5_shard_bg, db_path, work_dir, domain, cc, shard_index,
            shard_prefix, args.rclone_dest, ckpt_filename, totals_filename, ckpt_lock, checkpoint,
        ))
    else:
        conn.close()
        for ext in ("", "-wal", "-shm"):
            Path(f"{db_path}{ext}").unlink(missing_ok=True)

    for uf in upload_futures:
        uf.result()
    uploader.shutdown(wait=True)

    elapsed = max(1.0, time.time() - start_ts)
    logger.info("[%s][p%d/%d] Finished v5.1 (%s) | status=%s | run_ingested=%d | slices_done=%d/%d | avg_rate=%.1f items/sec",
                domain, part_id, num_parts, args.adapter, checkpoint["status"], run_ingested,
                len(done_slices), len(part_tasks), run_ingested / elapsed)


if __name__ == "__main__":
    main()
