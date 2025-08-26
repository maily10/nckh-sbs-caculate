# sbs_ingest.py
from __future__ import annotations

import os
import re
import io
import sys
import json
import time
import asyncio
from typing import List, Dict, Any, Iterable
from datetime import date
from pathlib import Path
from collections import Counter

import aiohttp
from tqdm import tqdm
import trafilatura
from bs4 import BeautifulSoup
from pdfminer.high_level import extract_text as pdf_extract_text

from dateutil import parser as dateparser
from psycopg import connect
from psycopg.types.json import Json
from dotenv import load_dotenv

# =======================
# 0) ENV + LOG CƠ BẢN
# =======================
ENV_PATH = Path(__file__).parent / ".env"
load_dotenv(ENV_PATH)

tqdm.write(f">>> Python: {sys.executable}")
DB_URL = os.getenv("DATABASE_URL")
tqdm.write(f">>> DATABASE_URL: {DB_URL}")
assert DB_URL, "Thiếu biến môi trường DATABASE_URL trong .env"

# =======================
# 1) CẤU HÌNH & INPUT
# =======================
URLS: List[str] = [
    "https://www.vietnam.vn/en/viettel-post-doanh-thu-hop-nhat-6-thang-dau-nam-2025-dat-10-066-ty-dong",
    "https://asemconnectvietnam.gov.vn/default.aspx?ZID1=6&ID1=2&ID8=138785",
    "https://viettelfamily.com/news/nhung-con-so-biet-noi-ve-viettel-nam-2024",
    "https://vietnamnews.vn/economy/1662078/viettel-global-posts-historical-revenue-in-q2.html",
    "https://viettelfamily.com/news/diem-lai-10-tin-tuc-duoc-quan-tam-don-doc-nhieu-nhat-trong-thang-6",
    "https://viettelglobal.com.vn/storage/annual-report-of-vtg-21.pdf",
    "https://iide.co/case-studies/marketing-strategy-of-viettel/",
    "https://maludesign.vn/en/news/analyzing-the-business-strategy-of-viettel-a-famous-telecommunications-and-technology-group/",
    "https://brandcreativity.com.vn/projects/tap-doan-viettel-du-an-tai-dinh-vi-thuong-hieu.html",
    "https://brandfinance.com/press-releases/viettel-leads-vietnam-brands-with-highest-sustainability-perceptions-value",
    "https://thitruongtaichinhtiente.vn/cong-nghe-viet-nhan-dien-chu-viet-tay-cua-viettel-ai-nhan-giai-thuong-vifotec-68018.html",
    "https://vnexpress.net/viet-nam-se-cung-cap-he-thong-giam-sat-an-ninh-giao-thong-cho-canh-sat-dubai-4919119.html",
    "https://vovworld.vn/en-US/news/viettel-named-worlds-2nd-strongest-telecoms-brand-brand-finance-1282063.vov",
    "https://ads.viettel.vn/blog",
    "https://en.qdnd.vn/economy/military-businesses/viettel-continues-to-grow-stronger-viettel-s-chairman-general-director-581192",
    "https://www.msn.com/en-sg/news/other/viettel-global-posts-q2-net-profit-of-91-14-million/ar-AA1Jub0J",
    "https://www.ecofinagency.com/news-digital/2507-47860-vietnam-eyes-opportunities-in-senegal-s-growing-digital-market",
    "https://e.vnexpress.net/news/tech/tech-news/vietnam-s-viettel-among-world-s-3-fastest-mobile-networks-4923413.html",
    "https://www.latterly.org/viettel-marketing-strategy/",
    "https://brandfinance.com/press-releases/viettel-vinpearl-vinamilk-are-among-leading-brands-in-asean",
    "https://viettelhightech.com/en/vht-presents-three-scientific-papers-in-south-korea-wins-outstanding-paper-award",
    "https://international.viettel.vn/news-detail/viettel-is-the-only-vietnamese-brand-in-the-global-top-500-valued-at-nearly-9-billion-usd",
    "https://theinvestor.vn/telecom-giant-viettel-crowned-most-valuable-vietnamese-brand-for-9th-consecutive-year-d12805.html",
    "https://www.docsity.com/en/docs/viettel-s-strengths-weaknesses-opportunities-and-threats-a-swot-analysis-prof-danh/11333812/",
    "https://www.telecomsinfrastructure.com/2025/06/viettels-growing-influence-in-5g.html",
    "https://finance.vietstock.vn/VGI-tong-cong-ty-co-phan-dau-tu-quoc-te-viettel.htm",
    "https://www.multiresearchjournal.com/admin/uploads/archives/archive-1679649580.pdf",
    "https://www.jisem-journal.com/index.php/journal/article/view/4600",
    "https://mge.vn/learn/case-study-ve-van-hoa-doanh-nghiep-viettel-thay-doi-la-yeu-to-tien-quyet/",
    "https://www.brandsvietnam.com/campaign/575-viettel-tet-de-dang-voi-viettelpay",
    "https://viettel.com.vn/en/news-events/news/2023-impressive-growth-achieved-by-viettel-reaching-success-continuing-ambitious-goals-in-2024/",
    "https://www.academia.edu/5544955/Learning_Upgrading_and_Innovation_in_the_Telecommunications_Industry_in_Vietnam_A_Rent_Management_Analysis",
    "https://www.theseus.fi/bitstream/handle/10024/58002/Hanh.Nguyen.pdf?sequence=1",
    "https://icact.org/upload/2025/0076/20250076_biography.pdf",
    "https://viettelhightech.com/en/vht-presents-three-scientific-papers-in-south-korea-wins-outstanding-paper-award",
]

# chặn tạm các domain khó (JS-heavy) để có dữ liệu trước
BLOCKED = ("tiktok.com", "threads.com", "reddit.com", "msn.com")
URLS = [u for u in URLS if not any(b in u for b in BLOCKED)]
tqdm.write(f">>> Crawl {len(URLS)} URLs (đã lọc domain khó)")

CONCURRENCY = 8
TIMEOUT = 45  # giây
RETRIES = 2
HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) "
                   "Chrome/124.0.0.0 Safari/537.36"),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "vi,vi-VN;q=0.9,en-US;q=0.8,en;q=0.7",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}

BRAND_LEXICON = [
    "viettel", "vnpt", "mobifone", "5g", "ai", "iot",
    "viettelpay", "viettel money", "viettel global", "vgi"
]

# =======================
# 2) TIỆN ÍCH TRÍCH XUẤT
# =======================
def is_pdf_url(u: str) -> bool:
    return bool(re.search(r"\.pdf($|\?)", u, re.I))

def parse_date_safe(value) -> date | None:
    if not value:
        return None
    try:
        return dateparser.parse(str(value)).date()
    except Exception:
        return None

def bs_meta_summary(html: str):
    soup = BeautifulSoup(html, "html.parser")
    title = soup.title.string.strip() if soup.title and soup.title.string else None

    desc = None
    for prop in ["og:description", "description", "twitter:description"]:
        tag = soup.find("meta", attrs={"property": prop}) or soup.find("meta", attrs={"name": prop})
        if tag and tag.get("content"):
            desc = tag["content"].strip()
            break
    if not desc:
        ps = [p.get_text(" ", strip=True) for p in soup.find_all("p")]
        desc = " ".join(ps[:5])[:2000] if ps else None

    sitename = None
    tag = soup.find("meta", attrs={"property": "og:site_name"})
    if tag and tag.get("content"):
        sitename = tag["content"].strip()
    return title, desc, sitename

def extract_html_content(html: str, url: str) -> Dict[str, Any]:
    """
    Trích HTML ưu tiên JSON; tương thích cả trafilatura cũ và 2.x.
    Thứ tự thử:
      1) output_format="json" (2.x)
      2) plain text
      3) meta fallback
    """
    # 1) Thử API mới: output_format
    try:
        result = trafilatura.extract(
            html, url=url,
            include_comments=False, include_links=False, include_images=False,
            favor_recall=True, output_format="json"
        )
        if result:
            data = json.loads(result)
            return {
                "title": data.get("title"),
                "author": data.get("author"),
                "date": data.get("date"),
                "language": data.get("language"),
                "url_final": data.get("source", url),
                "text": data.get("text"),
                "source": data.get("sitename"),
                "extraction": "trafilatura-json-of",
            }
    except TypeError:
        pass  # chuyển sang thử API khác
    except Exception:
        pass

    # 2) Plain text
    text_only = trafilatura.extract(
        html, url=url,
        include_comments=False, include_links=False, include_images=False,
        favor_recall=True
    )
    if text_only and text_only.strip():
        title, _, sitename = bs_meta_summary(html)
        return {
            "title": title, "author": None, "date": None,
            "language": None, "url_final": url,
            "text": text_only, "source": sitename,
            "extraction": "trafilatura-plain",
        }

    # 3) Meta fallback
    title, desc, sitename = bs_meta_summary(html)
    return {
        "title": title, "author": None, "date": None, "language": None,
        "url_final": url, "text": desc, "source": sitename,
        "extraction": "meta",
    }


def extract_pdf_content(pdf_bytes: bytes, url: str = None) -> Dict[str, Any]:
    try:
        text = pdf_extract_text(io.BytesIO(pdf_bytes))
        title = None
        if url:
            # Lấy tên file từ URL nếu không có title
            import os
            title = os.path.basename(url)
        return {"text": text, "extraction": "pdfminer", "title": title}
    except Exception as e:
        return {"text": None, "extraction": f"pdf_error:{e}", "title": None}

# =======================
# 3) FETCH SONG SONG
# =======================
async def fetch(session: aiohttp.ClientSession, url: str) -> Dict[str, Any]:
    err = None
    for attempt in range(RETRIES + 1):
        try:
            async with asyncio.timeout(TIMEOUT):
                async with session.get(url, headers=HEADERS | {"Referer": url}, allow_redirects=True) as resp:
                    status = resp.status
                    ctype = (resp.headers.get("Content-Type") or "").lower()
                    final_url = str(resp.url)
                    if "pdf" in ctype or is_pdf_url(final_url):
                        data = await resp.read()
                        return {"ok": True, "status": status, "kind": "pdf", "payload": data, "final_url": final_url}
                    else:
                        html = await resp.text(errors="ignore")
                        return {"ok": True, "status": status, "kind": "html", "payload": html, "final_url": final_url}
        except Exception as e:
            err = str(e)
            if attempt < RETRIES:
                await asyncio.sleep(1.5 * (attempt + 1))
    return {"ok": False, "status": None, "error": err, "kind": None, "payload": None, "final_url": None}

async def worker(url: str, session: aiohttp.ClientSession) -> Dict[str, Any]:
    res = await fetch(session, url)
    if not res["ok"] or (res["status"] and res["status"] >= 400):
        tqdm.write(f"[FAIL] {url} | status={res.get('status')} | error={res.get('error')}")
        return {
            "url": url, "final_url": res.get("final_url"), "ok": False,
            "status": res.get("status"), "error": res.get("error") or f"http {res.get('status')}",
            "title": None, "text": None, "source": None, "language": None, "date": None
        }
    try:
        if res["kind"] == "pdf":
            content = extract_pdf_content(res["payload"], res["final_url"])
            if not content.get("text"):
                tqdm.write(f"[PDF_FAIL] {url} | Không trích xuất được nội dung PDF")
            return {
                "url": url, "final_url": res["final_url"], "ok": True, "status": res["status"],
                "title": content.get("title"), "author": None, "date": None, "language": None,
                "source": None, "text": content.get("text")
            }
        else:
            content = extract_html_content(res["payload"], res["final_url"] or url)
            if not content.get("text"):
                tqdm.write(f"[HTML_FAIL] {url} | Không trích xuất được nội dung HTML")
            return {
                "url": url, "final_url": res["final_url"], "ok": True, "status": res["status"],
                "title": content.get("title"), "author": content.get("author"),
                "date": content.get("date"), "language": content.get("language"),
                "source": content.get("source"), "text": content.get("text")
            }
    except Exception as e:
        tqdm.write(f"[EXTRACT_FAIL] {url} | Lỗi: {e}")
        return {"url": url, "final_url": res.get("final_url"), "ok": False, "status": res.get("status"),
                "error": str(e), "title": None, "text": None, "source": None,
                "language": None, "date": None}

async def crawl(urls: List[str]) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    conn = aiohttp.TCPConnector(limit_per_host=CONCURRENCY, ssl=False, ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=None, connect=TIMEOUT, sock_read=TIMEOUT, sock_connect=TIMEOUT)
    async with aiohttp.ClientSession(
            connector=conn,
            timeout=timeout,
            trust_env=True,                 # <- dùng proxy hệ thống nếu có
            headers=HEADERS
    ) as session:
        tasks = [worker(u, session) for u in urls]
        for fut in tqdm(asyncio.as_completed(tasks), total=len(tasks)):
            results.append(await fut)
    return results

# =======================
# 4) POSTGRES SCHEMA + UPSERT
# =======================
DDL = """
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS unaccent;

CREATE TABLE IF NOT EXISTS documents (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  url             TEXT NOT NULL UNIQUE,
  source          TEXT,
  date            DATE,
  title           TEXT,
  text            TEXT,
  lang            TEXT,
  brand_mentions  JSONB
);

-- reset & tạo lại generated column an toàn (không dùng unaccent)
ALTER TABLE documents DROP COLUMN IF EXISTS content_tsv;
ALTER TABLE documents
ADD COLUMN content_tsv tsvector
GENERATED ALWAYS AS (
  to_tsvector('simple'::regconfig, coalesce(title,'') || ' ' || coalesce(text,''))
) STORED;

DROP INDEX IF EXISTS idx_documents_content_tsv;
CREATE INDEX IF NOT EXISTS idx_documents_date            ON documents(date);
CREATE INDEX IF NOT EXISTS idx_documents_content_tsv     ON documents USING GIN (content_tsv);
CREATE INDEX IF NOT EXISTS idx_documents_brand_mentions  ON documents USING GIN (brand_mentions);
CREATE INDEX IF NOT EXISTS idx_documents_url_trgm        ON documents USING GIN (url gin_trgm_ops);
"""

UPSERT_SQL = """
INSERT INTO documents (url, source, date, title, text, lang, brand_mentions)
VALUES (%(url)s, %(source)s, %(date)s, %(title)s, %(text)s, %(lang)s, %(brand_mentions)s)
ON CONFLICT (url) DO UPDATE SET
  source = EXCLUDED.source,
  date   = EXCLUDED.date,
  title  = EXCLUDED.title,
  text   = EXCLUDED.text,
  lang   = EXCLUDED.lang,
  brand_mentions = EXCLUDED.brand_mentions
RETURNING id;
"""

def find_brand_mentions(title: str | None, text: str | None) -> list[str]:
    content = f"{title or ''} {text or ''}".lower()
    hits = [kw for kw in BRAND_LEXICON if kw in content]
    return sorted(set(hits))

def normalize_for_db(rec: Dict[str, Any]) -> Dict[str, Any]:
    # xác định source từ sitename hoặc domain
    src = rec.get("source")
    if not src and rec.get("final_url"):
        import urllib.parse as up
        try:
            src = up.urlparse(rec["final_url"]).netloc
        except Exception:
            src = None
    return {
        "url": rec.get("final_url") or rec.get("url"),
        "source": src,
        "date": parse_date_safe(rec.get("date")),
        "title": rec.get("title"),
        "text": rec.get("text"),
        "lang": rec.get("language"),
        "brand_mentions": Json(find_brand_mentions(rec.get("title"), rec.get("text"))),
    }

def save_to_postgres(records: Iterable[Dict[str, Any]], db_url: str) -> int:
    """Trả về số row upsert được (đếm bằng RETURNING id)."""
    rows = [normalize_for_db(r) for r in records if r.get("final_url") or r.get("url")]
    inserted = 0
    with connect(db_url) as conn, conn.cursor() as cur:
        cur.execute(DDL)  # đảm bảo schema
        for r in rows:
            cur.execute(UPSERT_SQL, r)
            cur.fetchone()  # cần fetch để hoàn tất RETURNING
            inserted += 1
        conn.commit()
    return inserted

# =======================
# 5) MAIN
# =======================
def main():
    t0 = time.time()
    data = asyncio.run(crawl(URLS))
    ok = sum(1 for x in data if x.get("ok"))
    err_counter = Counter((d.get("error") or f"http {d.get('status')}") for d in data if not d.get("ok"))
    print(f"[STAT] total={len(data)} ok={ok} fail={len(data)-ok}", flush=True)
    if err_counter:
        print("[STAT] top_errors:", ", ".join(f"{k}:{v}" for k,v in err_counter.most_common(8)), flush=True)

    ok = sum(1 for x in data if x.get("ok"))
    err_counter = Counter((d.get("error") or f"http {d.get('status')}") for d in data if not d.get("ok"))
    tqdm.write(f"Crawled {len(data)} URLs, ok={ok}, fail={len(data)-ok}, time={time.time()-t0:.1f}s")
    if err_counter:
        tqdm.write("Top errors: " + ", ".join(f"{k}:{v}" for k, v in err_counter.most_common(5)))

    # log raw để debug
    with open("crawl_raw.jsonl", "w", encoding="utf-8") as f:
        for row in data:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")

    # push DB
    n = save_to_postgres([r for r in data if r.get("ok")], DB_URL)
    tqdm.write(f"Upserted rows: {n}")

if __name__ == "__main__":
    main()
