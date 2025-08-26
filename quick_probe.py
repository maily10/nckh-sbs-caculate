import asyncio, aiohttp

URLS = [
    "https://vnexpress.net/viet-nam-se-cung-cap-he-thong-giam-sat-an-ninh-giao-thong-cho-canh-sat-dubai-4919119.html",
    "https://vietnamnews.vn/economy/1662078/viettel-global-posts-historical-revenue-in-q2.html",
    "https://brandfinance.com/press-releases/viettel-vinpearl-vinamilk-are-among-leading-brands-in-asean",
]

HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) "
                   "Chrome/124.0.0.0 Safari/537.36"),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "vi,vi-VN;q=0.9,en-US;q=0.8,en;q=0.7",
    "Connection": "keep-alive",
}

async def main():
    conn = aiohttp.TCPConnector(ssl=False)
    async with aiohttp.ClientSession(connector=conn, trust_env=True, headers=HEADERS) as s:
        for u in URLS:
            try:
                async with s.get(u, allow_redirects=True, timeout=30) as r:
                    text = await r.text(errors="ignore")
                    print(u, "=>", r.status, "len=", len(text))
            except Exception as e:
                print(u, "=> ERROR:", e)

asyncio.run(main())
