import re
import threading
from urllib.parse import urljoin, urlparse
from curl_cffi import requests as cffi_requests

_TLS = threading.local()

def get_session():
    sess = getattr(_TLS, "session", None)
    if sess is None:
        sess = cffi_requests.Session(impersonate="chrome124")
        _TLS.session = sess
    return sess

# Official portal new-projects / off-plan URL patterns (no generic web search)
PORTAL_NEW_PROJECT_PATTERNS = {
    "United Arab Emirates": [
        "https://www.propertyfinder.ae/en/new-projects/search?q={q}",
        "https://www.bayut.com/new-projects/uae/?q={q}",
    ],
    "Saudi Arabia": [
        "https://www.propertyfinder.sa/en/new-projects?q={q}",
        "https://www.bayut.sa/en/new-projects/?q={q}",
    ],
    "Egypt": [
        "https://www.propertyfinder.eg/en/new-projects?q={q}",
        "https://www.nawy.com/search?q={q}",
    ],
    "Qatar": [
        "https://www.propertyfinder.qa/en/new-projects?q={q}",
    ],
    "Bahrain": [
        "https://www.propertyfinder.bh/en/new-projects?q={q}",
    ],
    "United Kingdom": [
        "https://www.rightmove.co.uk/new-homes-for-sale/find.html?searchLocation={q}",
    ],
    "Pakistan": [
        "https://www.zameen.com/new-projects/?q={q}",
    ],
    "India": [
        "https://www.99acres.com/new-projects-in-india?keyword={q}",
    ],
    "Singapore": [
        "https://www.propertyguru.com.sg/new-project-launch?freetext={q}",
    ],
    "Malaysia": [
        "https://www.propertyguru.com.my/new-property-launch?freetext={q}",
    ],
    "Vietnam": [
        "https://batdongsan.com.vn/du-an-bat-dong-san?k={q}",
    ],
    "United States": [
        "https://www.realtor.com/newhomes?q={q}",
    ],
    "Canada": [
        "https://www.realtor.ca/map#Keyword={q}",
    ],
    "Spain": [
        "https://www.idealista.com/obra-nueva/",
    ],
    "France": [
        "https://www.bienici.com/recherche/achat/france/programme-neuf?q={q}",
    ],
}

PDF_URL_RE = re.compile(
    r"""(?:https?:\\?/\\?/[^"'<>\s\\)]+?\.pdf(?:\?[^"'<>\s\\)]*)?|/[^"'<>\s\\)]+?\.pdf(?:\?[^"'<>\s\\)]*)?)""",
    re.IGNORECASE,
)
LEAD_GATE_RE = re.compile(
    r"(?:download\s+brochure|get\s+brochure|register\s+your\s+interest|request\s+brochure|unlock\s+floor\s*plans?)",
    re.IGNORECASE,
)
BROCHURE_HINT_RE = re.compile(
    r"(?:brochure|floor[-_ ]?plan|fact[-_ ]?sheet|master[-_ ]?plan|payment[-_ ]?plan|catalogue|catalog|ebook|e-brochure|leaflet|presentation)",
    re.IGNORECASE,
)
REJECT_PDF_RE = re.compile(
    r"(?:privacy|terms|cookie|policy|annual[-_ ]?report|financial[-_ ]?statement|sustainability|esg|csr|press[-_ ]?release|investor[-_ ]?relations|governance|career|invoice|receipt)",
    re.IGNORECASE,
)

def classify_doc_type(url: str) -> str:
    ul = url.lower()
    if "floor" in ul or "layout" in ul or "unit" in ul:
        return "floor_plans"
    if "payment" in ul or "price" in ul:
        return "payment_plan"
    if "fact" in ul or "sheet" in ul or "spec" in ul:
        return "fact_sheet"
    if "master" in ul:
        return "master_plan"
    return "master_brochure"

def norm_tokens(s: str) -> list[str]:
    return [t for t in re.split(r"[^a-z0-9]+", (s or "").lower()) if len(t) >= 3]

def score_pdf_relevance(pdf_url: str, project_name: str, developer_name: str) -> int:
    ul = pdf_url.lower()
    if REJECT_PDF_RE.search(ul):
        return -100
    score = 0
    ptoks = norm_tokens(project_name)
    dtoks = norm_tokens(developer_name)
    matched_p = sum(1 for t in ptoks if t in ul)
    if ptoks and matched_p == len(ptoks):
        score += 50
    elif matched_p > 0:
        score += 20 * matched_p
    if any(t in ul for t in dtoks):
        score += 10
    if BROCHURE_HINT_RE.search(ul):
        score += 15
    return score

def fetch_html(url: str, timeout: int = 18) -> tuple[int, str, str]:
    sess = get_session()
    try:
        r = sess.get(url, timeout=timeout, allow_redirects=True)
        ct = (r.headers.get("content-type") or "").lower()
        if "application/pdf" in ct:
            return r.status_code, "__DIRECT_PDF__", str(r.url)
        return r.status_code, r.text or "", str(r.url)
    except Exception:
        return 0, "", url

def extract_pdfs_from_html(html: str, base_url: str, project_name: str, developer_name: str) -> tuple[list[dict], bool]:
    if not html:
        return [], False
    if html == "__DIRECT_PDF__":
        return [{"url": base_url, "doc_type": classify_doc_type(base_url), "score": 100}], False

    lead_gated = bool(LEAD_GATE_RE.search(html))
    raw_matches = PDF_URL_RE.findall(html)
    seen = set()
    results = []
    for m in raw_matches:
        u = m.replace("\\/", "/").strip()
        if u.startswith("/"):
            u = urljoin(base_url, u)
        if not u.startswith(("http://", "https://")):
            continue
        if u in seen:
            continue
        seen.add(u)
        sc = score_pdf_relevance(u, project_name, developer_name)
        if sc >= 10:
            results.append({"url": u, "doc_type": classify_doc_type(u), "score": sc})

    results.sort(key=lambda x: -x["score"])
    return results[:8], lead_gated

def discover_project_pdfs(
    project_name: str,
    developer_name: str,
    country: str,
    official_portal_url: str = "",
    official_developer_url: str = "",
) -> dict:
    """
    Strictly official sources only:
    1. Official portal project URL (e.g. propertyfinder.ae/en/new-projects/...)
    2. Official developer website (direct project slug + /brochures + /downloads + sitemap PDFs)
    3. Official portal New-Projects directory lookup (no generic web search)
    """
    found_pdfs = []
    seen_urls = set()
    lead_gated_urls = []
    checked_urls = []

    def scan_page(u: str, source_label: str):
        if not u or u in checked_urls:
            return
        checked_urls.append(u)
        code, html, final_u = fetch_html(u)
        if code != 200 or not html:
            return
        pdfs, gated = extract_pdfs_from_html(html, final_u, project_name, developer_name)
        if gated and not pdfs:
            lead_gated_urls.append(final_u)
        for p in pdfs:
            if p["url"] not in seen_urls:
                seen_urls.add(p["url"])
                p["source_label"] = source_label
                p["discovered_on"] = final_u
                found_pdfs.append(p)

    # 1. Official portal project page (highest precision)
    if official_portal_url:
        scan_page(official_portal_url, "official_portal_page")

    # 2. Official developer website (project slug guesses + brochure pages)
    if official_developer_url and not found_pdfs:
        base = official_developer_url.rstrip("/")
        slug = re.sub(r"[^a-z0-9]+", "-", project_name.lower()).strip("-")
        candidates = [
            f"{base}/{slug}/",
            f"{base}/projects/{slug}/",
            f"{base}/communities/{slug}/",
            f"{base}/en/projects/{slug}/",
            f"{base}/brochures/",
            f"{base}/downloads/",
            base,
        ]
        for cu in candidates:
            scan_page(cu, "official_developer_site")
            if len(found_pdfs) >= 3:
                break

    # 3. Official portal New-Projects directory (if still no PDF found)
    if not found_pdfs:
        patterns = PORTAL_NEW_PROJECT_PATTERNS.get(country, [])
        q = re.sub(r"\s+", "+", project_name.strip())
        for pat in patterns[:2]:
            dir_url = pat.format(q=q)
            scan_page(dir_url, "official_portal_directory")
            if found_pdfs:
                break

    found_pdfs.sort(key=lambda x: -x["score"])
    status = "found" if found_pdfs else ("lead_gated" if lead_gated_urls else "no_public_pdf")
    return {
        "status": status,
        "pdfs": found_pdfs[:5],
        "lead_gated_urls": lead_gated_urls[:5],
        "checked_urls_count": len(checked_urls),
    }
