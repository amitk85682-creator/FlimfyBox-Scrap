"""
=========================================================================
 sites/filmyzilla.py — FilmyZilla Site Plugin
=========================================================================
 Scraping rules for filmyzilla63.com (or whichever current mirror).

 URL Discovery : XML Sitemap parsing (fast, no browser needed)
 Data Extract  : JS evaluation for title, poster, metadata, quality links
 Bypass Logic  : Navigate to server selection pages, extract server URLs
=========================================================================
"""

import asyncio
import re
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urljoin, urlparse
import requests
import xml.etree.ElementTree as ET
from sites.base import BaseSitePlugin


class SitePlugin(BaseSitePlugin):
    SITE_NAME = "FilmyZilla"
    TARGET_WEBSITE = "https://www.filmyzilla63.com"
    WATCHDOG_LIMIT = 80

    HEADERS = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/122.0.0.0 Safari/537.36"
        )
    }

    # ==================================================================
    # 1. URL DISCOVERY — XML Sitemap
    # ==================================================================
    async def get_all_urls(self, context=None, watchdog_mode=False):
        """
        Fetch all movie URLs from the XML sitemap.
        Does NOT need a browser context — uses requests internally.
        """
        print(f"📥 Fetching {self.SITE_NAME} sitemap...", flush=True)
        movie_links = []
        urls_with_meta = []   # list of (lastmod_str, url) for newest-first sort

        try:
            # Try the main sitemap index first
            sitemap_url = f"{self.TARGET_WEBSITE}/sitemap.xml"
            resp = requests.get(sitemap_url, headers=self.HEADERS, timeout=20)

            # Some mirrors redirect sitemap.xml to HTML; try post-sitemap
            if resp.status_code != 200 or "<html" in resp.text.lower():
                sitemap_url = f"{self.TARGET_WEBSITE}/post-sitemap.xml"
                resp = requests.get(
                    sitemap_url, headers=self.HEADERS, timeout=20
                )

            if resp.status_code != 200 or "<html" in resp.text.lower():
                print("❌ Could not fetch sitemap XML.", flush=True)
                return []

            root = ET.fromstring(resp.content)
            ns = {"ns": "http://www.sitemaps.org/schemas/sitemap/0.9"}

            urls_found = set()
            sitemaps = root.findall("ns:sitemap", ns)

            if sitemaps:
                # ── Sitemap Index: fetch each sub-sitemap ────────────
                for sm in sitemaps:
                    loc_elem = sm.find("ns:loc", ns)
                    if loc_elem is None or not loc_elem.text:
                        continue
                    loc = loc_elem.text

                    # Only process post / movie sub-sitemaps
                    if not any(kw in loc for kw in ["post", "movie", "sitemap"]):
                        continue

                    try:
                        sub_resp = requests.get(
                            loc, headers=self.HEADERS, timeout=15
                        )
                        if (
                            sub_resp.status_code == 200
                            and "<html" not in sub_resp.text.lower()
                        ):
                            sub_root = ET.fromstring(sub_resp.content)
                            for url_elem in sub_root.findall("ns:url", ns):
                                url_loc = url_elem.find("ns:loc", ns)
                                if (
                                    url_loc is not None
                                    and url_loc.text
                                    and "/movie/" in url_loc.text
                                    and url_loc.text not in urls_found
                                ):
                                    urls_found.add(url_loc.text)
                                    lm_elem = url_elem.find("ns:lastmod", ns)
                                    lm = lm_elem.text if (lm_elem is not None and lm_elem.text) else ""
                                    urls_with_meta.append((lm, url_loc.text))
                    except Exception as e:
                        print(
                            f"   ⚠️ Sub-sitemap error ({loc}): {e}",
                            flush=True,
                        )
            else:
                # ── Flat sitemap: extract <url> entries directly ─────
                for url_elem in root.findall("ns:url", ns):
                    url_loc = url_elem.find("ns:loc", ns)
                    if (
                        url_loc is not None
                        and url_loc.text
                        and "/movie/" in url_loc.text
                        and url_loc.text not in urls_found
                    ):
                        urls_found.add(url_loc.text)
                        lm_elem = url_elem.find("ns:lastmod", ns)
                        lm = lm_elem.text if (lm_elem is not None and lm_elem.text) else ""
                        urls_with_meta.append((lm, url_loc.text))

            # Sort newest first: ISO lastmod if present, then numeric /movie/<id>/ descending.
            # (FilmyZilla sitemaps omit <lastmod>, so URL string sort alone put /movie/998 before /movie/22577.)
            def _sort_key(item):
                lm, url = item
                m = re.search(r"/movie/(\d+)/", url)
                movie_id = int(m.group(1)) if m else 0
                return (lm, movie_id, url)

            urls_with_meta.sort(key=_sort_key, reverse=True)
            movie_links = [url for _, url in urls_with_meta]
            print(
                f"✅ Discovered {len(movie_links)} movie URLs from sitemap!",
                flush=True,
            )

            # Deep full-site discovery: crawl every category & paginated page
            # so older/non-sitemap movies across the entire site are covered too.
            if not watchdog_mode:
                cat_urls = await asyncio.to_thread(
                    self._discover_category_movies, urls_found
                )
                if cat_urls:
                    movie_links.extend(cat_urls)
                    print(
                        f"✅ {self.SITE_NAME} Full Catalog Discovery: {len(movie_links)} total movie URLs (+{len(cat_urls)} from categories)!",
                        flush=True,
                    )

        except Exception as e:
            print(f"❌ Sitemap fetch error: {e}", flush=True)

        return movie_links

    def _discover_category_movies(self, seen_urls):
        """Crawl all FilmyZilla category trees and pagination pages concurrently."""
        try:
            home_resp = requests.get(f"{self.TARGET_WEBSITE}/", headers=self.HEADERS, timeout=20)
            if home_resp.status_code != 200:
                return []
            base_url = getattr(home_resp, "url", None) or self.TARGET_WEBSITE
            parsed_base = urlparse(base_url)
            root_base = f"{parsed_base.scheme}://{parsed_base.netloc}" if parsed_base.scheme and parsed_base.netloc else self.TARGET_WEBSITE

            cat_seed = set()
            for href in re.findall(r'href=["\']([^"\']*/category/\d+/[^"\']+)["\']', home_resp.text, re.I):
                cat_seed.add(urljoin(root_base, href))

            if not cat_seed:
                return []

            print(
                f"🔍 {self.SITE_NAME}: Crawling {len(cat_seed)} category trees across all pages...",
                flush=True,
            )

            def _fetch_html(target):
                try:
                    r = requests.get(target, headers=self.HEADERS, timeout=15)
                    return target, r.text if r.status_code == 200 else ""
                except Exception:
                    return target, ""

            page_urls_to_fetch = []
            visited_cats = set(cat_seed)
            extra_movies = set()

            def _extract_movies(html):
                for m_href in re.findall(r'href=["\']([^"\']*/movie/\d+/[^"\']+\.html)["\']', html, re.I):
                    full = urljoin(root_base, m_href)
                    if full not in seen_urls:
                        extra_movies.add(full)

            # Pass 1: inspect page 1 of every category for total pages + child subcategories
            with ThreadPoolExecutor(max_workers=12) as pool:
                for cat_url, html in pool.map(_fetch_html, sorted(cat_seed)):
                    if not html:
                        continue
                    _extract_movies(html)
                    for sub_href in re.findall(r'href=["\']([^"\']*/category/\d+/[^"\']+)["\']', html, re.I):
                        sub_full = urljoin(root_base, sub_href)
                        if sub_full not in visited_cats:
                            visited_cats.add(sub_full)

                    nums = [int(n) for n in re.findall(r'/default/(\d+)\.html', html)]
                    max_p = min(max(nums) if nums else 1, 300)
                    base_cat = re.sub(r'/default/\d+\.html$', '', cat_url)
                    for p_num in range(2, max_p + 1):
                        page_urls_to_fetch.append(f"{base_cat}/default/{p_num}.html")

                # Fetch child categories discovered on pass 1 (their page 1 + pagination)
                new_subs = sorted(visited_cats - cat_seed)
                for sub_url, html in pool.map(_fetch_html, new_subs):
                    if not html:
                        continue
                    _extract_movies(html)
                    nums = [int(n) for n in re.findall(r'/default/(\d+)\.html', html)]
                    max_p = min(max(nums) if nums else 1, 300)
                    base_cat = re.sub(r'/default/\d+\.html$', '', sub_url)
                    for p_num in range(2, max_p + 1):
                        page_urls_to_fetch.append(f"{base_cat}/default/{p_num}.html")

                # Dedupe page URLs and fetch all remaining pagination pages concurrently
                unique_pages = list(dict.fromkeys(page_urls_to_fetch))
                for _, html in pool.map(_fetch_html, unique_pages):
                    if html:
                        _extract_movies(html)

            # Sort extra movies newest-first by numeric ID
            def _id_key(u):
                m = re.search(r"/movie/(\d+)/", u)
                return int(m.group(1)) if m else 0

            return sorted(extra_movies, key=_id_key, reverse=True)
        except Exception as e:
            print(f"   ⚠️ Category crawl warning: {e}", flush=True)
            return []

    # ==================================================================
    # 2. MOVIE DATA EXTRACTION
    # ==================================================================
    async def extract_movie_data(self, page):
        """
        Extract metadata + download quality links from a FilmyZilla
        movie page via in-page JS evaluation.
        """
        try:
            data = await page.evaluate(
                r"""() => {
                let details = {
                    Raw_Title: '', Stars: 'N/A', Genre: 'N/A',
                    Language: 'Hindi', Description: 'N/A', Poster: '',
                    IMDb: 'N/A', Director: 'N/A', Creator: 'N/A',
                    Type: 'Movies', QualityLinks: []
                };

                let fullText = document.body.innerText;

                // ── Title ───────────────────────────────────────────
                let titleMatch = fullText.match(
                    /Movie Name\s*:\s*([^\n]+)/i
                );
                if (titleMatch) {
                    details.Raw_Title = titleMatch[1].trim();
                } else {
                    let tag = document.querySelector('title');
                    if (tag) {
                        details.Raw_Title = tag.innerText
                            .split('|')[0]
                            .replace(/FilmyZilla/ig, '')
                            .trim();
                    }
                }

                // ── Poster ──────────────────────────────────────────
                let imgs = Array.from(document.querySelectorAll('img'));
                let valid = imgs.find(img =>
                    !img.src.toLowerCase().includes('logo') &&
                    !img.src.toLowerCase().includes('icon') &&
                    img.naturalWidth > 100
                );
                if (valid) details.Poster = valid.src;

                // ── Metadata fields ─────────────────────────────────
                let sm = fullText.match(/Starcast\s*:\s*([^\n]+)/i);
                if (sm) details.Stars = sm[1].trim();

                let gm = fullText.match(/Genres?\s*:\s*([^\n]+)/i);
                if (gm) details.Genre = gm[1].trim();

                let lm = fullText.match(/Language\s*:\s*([^\n]+)/i);
                if (lm) details.Language = lm[1].trim();

                let dm = fullText.match(
                    /(?:Storyline|Story|Movie Story)\s*:\s*([^\n]+)/i
                );
                if (dm) details.Description = dm[1].trim();

                let im = fullText.match(/iMDB Rating\s*:\s*([^\n]+)/i);
                if (im) details.IMDb = im[1].trim();

                // ── Series detection ────────────────────────────────
                let pageUrlLower = (window.location.href || '').toLowerCase();
                if (
                    /web[\s\-]*series/i.test(details.Raw_Title) ||
                    /\bseason\s*\d+/i.test(details.Raw_Title) ||
                    /\bs\d{1,2}\b/i.test(details.Raw_Title) ||
                    pageUrlLower.includes('web-series') ||
                    /\/movie\/\d+\/.*?-s\d{1,2}-/i.test(pageUrlLower)
                ) {
                    details.Type = 'Web Series';
                }

                // ── Download quality links ──────────────────────────
                let allLinks = Array.from(
                    document.querySelectorAll('a')
                );
                allLinks.forEach(a => {
                    let href = a.href;
                    let text = a.innerText.trim();

                    if (
                        href.includes('/server/') ||
                        href.includes('.html')
                    ) {
                        if (
                            text.toLowerCase().includes('.mkv') ||
                            text.toLowerCase().includes('.mp4') ||
                            /(480p|720p|1080p|2160p)/i.test(text)
                        ) {
                            let pt = a.parentElement
                                ? a.parentElement.innerText
                                : text;
                            let szMatch = pt.match(
                                /(\d+(?:\.\d+)?\s*(?:MB|GB))/i
                            );
                            let size = szMatch ? szMatch[1].trim() : '';

                            details.QualityLinks.push({
                                quality: text,
                                size: size,
                                url: href
                            });
                        }
                    }
                });

                return details;
            }"""
            )

            if not data:
                return None

            # Reshape for engine compatibility
            quality_links = data.pop("QualityLinks", [])
            data["raw_download_links"] = quality_links
            return data

        except Exception as e:
            print(f"   ⚠️ Extract error: {e}", flush=True)
            return None

    # ==================================================================
    # 3. BYPASS LOGIC — Server Selection Pages
    # ==================================================================
    async def bypass_links(self, context, browser, raw_links):
        """
        For FilmyZilla, each raw link points to a server selection page.
        Navigate there and extract the actual server download URLs.
        """

        async def _extract_servers(item):
            """Scrape a single FilmyZilla server page."""
            server_url = item["url"]
            quality = item["quality"]
            size = item["size"]
            servers = []
            page = await context.new_page()

            try:
                await page.goto(
                    server_url,
                    timeout=45000,
                    wait_until="domcontentloaded",
                )

                servers = await page.evaluate(
                    r"""() => {
                    let links = Array.from(
                        document.querySelectorAll('a')
                    );
                    let out = [];
                    links.forEach(a => {
                        let text = a.innerText.trim();
                        let href = a.href;
                        if (
                            text.toLowerCase().includes('server') ||
                            href.includes('/verified/')
                        ) {
                            let name = text
                                .replace(/start download/i, '')
                                .replace(/now/i, '')
                                .replace(/[-:]/g, '')
                                .trim();
                            if (!name) name = 'Server';
                            out.push({
                                server_name: name,
                                url: href
                            });
                        }
                    });
                    return out;
                }"""
                )
            except Exception as e:
                print(
                    f"   ⚠️ Server page error ({server_url}): {e}",
                    flush=True,
                )
            finally:
                try:
                    await asyncio.wait_for(page.close(), timeout=15.0)
                except Exception:
                    pass

            return {
                "quality": quality,
                "size": size,
                "direct_links": servers,
            }

        # Fire all server-page extractions concurrently
        tasks = [_extract_servers(item) for item in raw_links]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        valid = []
        for r in results:
            if isinstance(r, Exception):
                continue
            if r and r.get("direct_links"):
                valid.append(r)
        return valid
