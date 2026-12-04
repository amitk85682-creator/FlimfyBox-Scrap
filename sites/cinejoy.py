"""
=========================================================================
 sites/cinejoy.py — CineJoy Site Plugin
=========================================================================
 Scraping rules for CineJoy (cinejoy.to).

 URL Discovery : Page crawling on homepage to extract /movie/ and /series/
 Data Extract  : Navigates to movie/series page, clicks download modal,
                 extracts download entries for movies or iterates season/
                 episode dropdowns for series.
 Bypass Logic  : Directly uses raw URLs (no intermediate servers needed),
                 parsing raw text into quality, size, and server name.
=========================================================================
"""

import asyncio
import re
from urllib.parse import urlparse
from sites.base import BaseSitePlugin

class SitePlugin(BaseSitePlugin):
    SITE_NAME = "CineJoy"
    TARGET_WEBSITE = "https://cinejoy.to"
    FALLBACK_WEBSITES = ["https://cinejoy.pk"]
    WATCHDOG_LIMIT = 150
    MAX_CONCURRENCY = 1

    _FULL_CRAWL_PATHS = (
        "/",
        "/movies",
        "/series",
        "/category/movie/trending",
        "/category/movie/popular",
        "/category/movie/top_rated",
        "/category/movie/now_playing",
        "/category/tv/trending",
        "/category/tv/top_rated",
        "/category/tv/popular",
        "/category/tv/on_the_air",
    )

    @staticmethod
    async def _safe_close(resource, timeout=15.0):
        if resource is None:
            return
        try:
            await asyncio.wait_for(resource.close(), timeout=timeout)
        except Exception:
            pass

    # ==================================================================
    # 1. URL DISCOVERY
    # ==================================================================
    async def get_all_urls(self, context=None, watchdog_mode=False):
        """
        Discover /movie/ and /series/ links from CineJoy.
        Watchdog mode scans the homepage; full mode crawls homepage, movies,
        series, categories, and providers with infinite-scroll expansion.
        """
        if context is None:
            print("❌ CineJoy requires a browser context for URL discovery.", flush=True)
            return []

        print(f"📥 Fetching {self.SITE_NAME} catalog...", flush=True)
        page = None
        try:
            page = await context.new_page()

            # Block ads and unnecessary resources
            async def block_ads(route):
                if route.request.resource_type in ["image", "media", "font"]:
                    await route.abort()
                else:
                    await route.continue_()
            await page.route("**/*", block_ads)

            extract_links_js = '''() => {
                let links = Array.from(document.querySelectorAll('a'));
                let out = [];
                let seen = new Set();
                links.forEach(a => {
                    let href = a.href || '';
                    if ((href.includes('/series/') || href.includes('/movie/')) &&
                        !href.includes('/category/') &&
                        !href.includes('/genre/') &&
                        href.split('/').pop().length > 2 &&
                        !seen.has(href)) {
                        seen.add(href);
                        out.push(href);
                    }
                });
                return out;
            }'''

            async def _collect_page_urls(target_url, scroll_steps=2):
                resp = await page.goto(target_url, wait_until="domcontentloaded", timeout=30000)
                try:
                    await page.wait_for_load_state("networkidle", timeout=8000)
                except Exception:
                    pass
                try:
                    await page.locator('a[href*="/movie/"], a[href*="/series/"]').first.wait_for(
                        state="attached", timeout=12000
                    )
                except Exception:
                    pass

                prev_count = 0
                stagnant = 0
                for _ in range(scroll_steps):
                    await page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                    await page.wait_for_timeout(1500)
                    cur_count = await page.evaluate(
                        "() => document.querySelectorAll('a[href*=\"/movie/\"], a[href*=\"/series/\"]').length"
                    )
                    if cur_count <= prev_count:
                        stagnant += 1
                        if stagnant >= 2:
                            break
                    else:
                        stagnant = 0
                        prev_count = cur_count

                found = await page.evaluate(extract_links_js)
                if not found:
                    try:
                        title = await page.title()
                    except Exception:
                        title = ""
                    print(
                        f"   ⚠️ 0 links on {page.url} (status={getattr(resp, 'status', None)}, title={title!r})",
                        flush=True,
                    )
                return found

            bases = [self.TARGET_WEBSITE.rstrip("/")] + [
                fb.rstrip("/") for fb in getattr(self, "FALLBACK_WEBSITES", [])
            ]

            if watchdog_mode:
                urls = []
                for base in bases:
                    try:
                        urls = await _collect_page_urls(base, scroll_steps=2)
                        if urls:
                            break
                    except Exception as base_err:
                        print(f"   ⚠️ Base error ({base}): {base_err}", flush=True)
                urls = urls[: self.WATCHDOG_LIMIT]
                print(f"✅ Discovered {len(urls)} URLs (watchdog)!", flush=True)
                return urls

            # Full deep discovery across homepage, categories, movies/series, and providers
            base = bases[0]
            home_urls = []
            for candidate_base in bases:
                base = candidate_base
                try:
                    home_urls = await _collect_page_urls(candidate_base, scroll_steps=3)
                    if home_urls:
                        break
                except Exception as base_err:
                    print(f"   ⚠️ Base error ({candidate_base}): {base_err}", flush=True)

            discovered_routes = [f"{base}{p}" if p != "/" else base for p in self._FULL_CRAWL_PATHS]
            seen_routes = set(discovered_routes)
            all_urls = []
            seen_urls = set()

            for u in home_urls:
                if u not in seen_urls:
                    seen_urls.add(u)
                    all_urls.append(u)

            resolved_origin = base
            try:
                parsed_cur = urlparse(page.url or "")
                if parsed_cur.scheme and parsed_cur.netloc:
                    resolved_origin = f"{parsed_cur.scheme}://{parsed_cur.netloc}"
            except Exception:
                pass

            extra_routes = await page.evaluate('''() => {
                return Array.from(document.querySelectorAll('a[href]'))
                    .map(a => a.href || '')
                    .filter(h => (h.includes('/category/') || h.includes('/provider/')) && !h.includes('#'));
            }''')
            for r in extra_routes:
                if r not in seen_routes:
                    seen_routes.add(r)
                    discovered_routes.append(r)

            print(
                f"🔍 {self.SITE_NAME}: Sweeping {len(discovered_routes)} sections on {resolved_origin}...",
                flush=True,
            )

            for route_url in discovered_routes[1:]:
                try:
                    # Normalize route host to resolved origin if site redirected (e.g. cinejoy.to -> cinejoy.pk)
                    if route_url.startswith(base):
                        route_url = resolved_origin + route_url[len(base):]
                    route_urls = await _collect_page_urls(route_url, scroll_steps=10)
                    added = 0
                    for u in route_urls:
                        if u not in seen_urls:
                            seen_urls.add(u)
                            all_urls.append(u)
                            added += 1
                    print(f"   📄 {route_url}: +{added} new (Total: {len(all_urls)})", flush=True)
                except Exception as route_err:
                    print(f"   ⚠️ Route error ({route_url}): {route_err}", flush=True)

            print(f"✅ Discovered {len(all_urls)} total {self.SITE_NAME} URLs!", flush=True)
            return all_urls

        except Exception as e:
            print(f"❌ CineJoy discovery error: {e}", flush=True)
            return []
        finally:
            await self._safe_close(page)

    def _get_clean_title_from_url(self, url, is_movie):
        """
        CineJoy specific logic to clean numeric IDs from the title slug.
        e.g. 940721-godzilla-minus-one-2023 -> godzilla minus one (2023)
        """
        import re
        slug = url.rstrip('/').split('/')[-1]
        slug_parts = slug.split('-')
        
        clean_words = []
        year = ""
        
        for p in slug_parts:
            # Skip the numeric TMDB/CineJoy ID at the start (usually > 3 digits)
            if p.isdigit() and len(p) > 3 and p != slug_parts[-1]: 
                continue
            # Extract year
            if re.match(r'^\d{4}$', p):
                year = p
                continue
            clean_words.append(p)
            
        exact_title = " ".join(clean_words).title()
        
        # We will format this nicely so main.py's fix_movie_details can extract the year and type
        # If it's a series, just appending the title is fine, Type will be set correctly.
        if year:
            return f"{exact_title} ({year})"
        return exact_title

    # ==================================================================
    # 2. MOVIE DATA EXTRACTION
    # ==================================================================
    async def extract_movie_data(self, page):
        """
        Click the Download button to open the modal, then extract links
        using the tested JavaScript logic.
        """
        url = page.url
        is_movie = '/movie/' in url
        page_type = 'Movies' if is_movie else 'Web Series'

        try:
            print(f"   ⏳ Waiting for CineJoy page {url} to stabilize...", flush=True)
            try:
                await page.wait_for_load_state("networkidle", timeout=10000)
            except Exception:
                # SPAs with analytics/keepalive often never hit networkidle despite full load
                pass

            dl_btn = page.locator('button[aria-label="Download"]:visible').first
            try:
                await dl_btn.wait_for(state="visible", timeout=20000)
            except Exception:
                pass
            await page.wait_for_timeout(1500)
            print("   ✅ CineJoy page ready", flush=True)

            print("🎯 Locating the VISIBLE Download button...", flush=True)
            
            if await dl_btn.count() == 0:
                print("   ❌ CineJoy extraction failed: Download button not found on page.", flush=True)
                return None

            print("   ✅ Download button found. Attempting to click...", flush=True)

            modal_opened = False
            for i in range(5):
                try:
                    await dl_btn.click(force=True)
                    await page.wait_for_timeout(2000)

                    html_content = await page.content()
                    if "Downloads for" in html_content or "Season 1" in html_content:
                        modal_opened = True
                        break
                except Exception:
                    pass

            if not modal_opened:
                raise Exception("CineJoy extraction failed: download modal did not open")
            
            print("   ✅ Download modal opened", flush=True)
            await page.wait_for_timeout(1000)
            
            # Run the tested JS logic (supports both legacy 'Download' text buttons and new icon-only external <a> rows)
            raw_cinejoy_data = await page.evaluate(r'''async (isMovie) => {
                const sleep = ms => new Promise(r => setTimeout(r, ms));
                const results = [];

                const modal = Array.from(document.querySelectorAll('[role="dialog"], div'))
                    .find(d => d.innerText && d.innerText.includes('Downloads for'));
                if(!modal) return {error: "Modal container not found"};

                const collectLinks = (excludeBtns = []) => {
                    const epLinks = [];
                    const seenUrls = new Set();
                    const originHost = window.location.hostname;
                    const candidates = Array.from(modal.querySelectorAll('a[href], button, [role="button"]'))
                        .filter(b => {
                            if (excludeBtns.includes(b)) return false;
                            const href = b.href || '';
                            if (!href || !href.startsWith('http')) return false;
                            try {
                                const h = new URL(href).hostname;
                                if (h === originHost) return false;
                            } catch (_) {}
                            const txt = (b.innerText || '').trim();
                            return b.tagName === 'A' || txt.includes('Download');
                        });

                    candidates.forEach(btn => {
                        if (seenUrls.has(btn.href)) return;
                        seenUrls.add(btn.href);

                        const row = btn.closest('li') || btn.parentElement?.parentElement || btn.parentElement;
                        const titleEl = row ? row.querySelector('[title]') : null;
                        const titleHint = titleEl ? titleEl.getAttribute('title') : '';

                        let rawInfoText = "";
                        if (row && row.innerText && row.innerText.trim().length > 3) {
                            rawInfoText = row.innerText.replace(/Download/ig, '').replace(/\n+/g, ' | ').trim();
                        } else {
                            let el = btn;
                            rawInfoText = "Unknown Quality";
                            for(let i=0; i<4; i++) {
                                el = el.parentElement;
                                if(el && el.innerText && el.innerText.length > 10) {
                                    rawInfoText = el.innerText.replace(/Download/ig, '').replace(/\n+/g, ' | ').trim();
                                    break;
                                }
                            }
                        }
                        if (titleHint && !rawInfoText.includes(titleHint)) {
                            rawInfoText = `${rawInfoText} | ${titleHint}`;
                        }
                        epLinks.push({ raw_info: rawInfoText, url: btn.href });
                    });
                    return epLinks;
                };

                if(isMovie) {
                    await sleep(2000);
                    const epLinks = collectLinks();
                    if(epLinks.length > 0) {
                        results.push({ season: "Movie", episodes: [{ episode: "Full Movie", links: epLinks }] });
                    }
                    return results;
                }

                const triggers = Array.from(modal.querySelectorAll('[role="combobox"], [aria-expanded], [aria-haspopup="listbox"], button'));
                let seasonBtn = triggers.find(b => b.innerText && b.innerText.match(/Season|Specials/i)) || triggers[0];
                let episodeBtn = triggers.find(b => b.innerText && b.innerText.match(/Episode/i)) || triggers[1];

                if(!seasonBtn || !episodeBtn) return {error: "Dropdown buttons missing"};

                seasonBtn.click();
                await sleep(1000); 
                const sBox = document.querySelector('[role="listbox"], [role="menu"], [data-radix-popper-content-wrapper], .absolute.z-50');
                const sOptionsCount = sBox ? sBox.querySelectorAll('[role="option"], li, button').length : 1;
                document.body.click(); 
                await sleep(500);

                const limitSeasons = sOptionsCount; 

                for(let s = 0; s < limitSeasons; s++) {
                    seasonBtn.click(); 
                    await sleep(800);
                    
                    const currentSBox = document.querySelector('[role="listbox"], [role="menu"], [data-radix-popper-content-wrapper], .absolute.z-50');
                    if(!currentSBox) continue;
                    
                    const currentSOpts = Array.from(currentSBox.querySelectorAll('[role="option"], li, button'));
                    if(!currentSOpts[s]) continue;
                    
                    const seasonName = currentSOpts[s].innerText.trim();
                    
                    currentSOpts[s].click(); 
                    await sleep(2500); 

                    episodeBtn.click();
                    await sleep(800);
                    
                    const eBox = document.querySelector('[role="listbox"], [role="menu"], [data-radix-popper-content-wrapper], .absolute.z-50');
                    if(!eBox) { document.body.click(); continue; }
                    
                    const epOptionsCount = eBox.querySelectorAll('[role="option"], li, button').length;
                    document.body.click(); 
                    await sleep(500);

                    const seasonData = { season: seasonName, episodes: [] };
                    const limitEps = epOptionsCount; 

                    for(let e = 0; e < limitEps; e++) {
                        episodeBtn.click(); 
                        await sleep(800);
                        
                        const currentEBox = document.querySelector('[role="listbox"], [role="menu"], [data-radix-popper-content-wrapper], .absolute.z-50');
                        if(!currentEBox) continue;
                        
                        const currentEOpts = Array.from(currentEBox.querySelectorAll('[role="option"], li, button'));
                        if(!currentEOpts[e]) continue;
                        
                        const epName = currentEOpts[e].innerText.trim();
                        
                        currentEOpts[e].click(); 
                        await sleep(2500); 

                        const epLinks = collectLinks([seasonBtn, episodeBtn]);

                        if (epLinks.length > 0) {
                            seasonData.episodes.push({ episode: epName, links: epLinks });
                        }
                    }
                    if (seasonData.episodes.length > 0) {
                        results.push(seasonData);
                    }
                }
                return results;
            }''', is_movie)

            if not isinstance(raw_cinejoy_data, list):
                raise Exception(f"Invalid data returned from evaluation: {raw_cinejoy_data}")

            raw_links = []
            for s_data in raw_cinejoy_data:
                s_name = s_data.get('season', '')
                for e_data in s_data.get('episodes', []):
                    e_name = e_data.get('episode', '')
                    for link in e_data.get('links', []):
                        raw_links.append({
                            "season": s_name,
                            "episode": e_name,
                            "raw_info": link['raw_info'],
                            "url": link['url']
                        })

            print(f"   ✅ Raw download entries found: {len(raw_links)}", flush=True)

            if not raw_links:
                raise Exception("CineJoy extraction failed: modal opened but zero download links found")

            # Use CineJoy specific URL title parser
            clean_raw_title = self._get_clean_title_from_url(url, is_movie)

            return {
                "Raw_Title": clean_raw_title,
                "Type": page_type,
                "raw_download_links": raw_links
            }

        except Exception as e:
            print(f"   ⚠️ Extract error: {e}", flush=True)
            return None

    # ==================================================================
    # 3. DOWNLOAD LINK BYPASS
    # ==================================================================
    async def bypass_links(self, context, browser, raw_links):
        """
        No intermediate navigation needed. Parse raw_info and format it.
        """
        valid = []
        seen_server_keys = {}
        for item in raw_links:
            try:
                s_name = item.get("season", "")
                e_name = item.get("episode", "")
                raw_info = item.get("raw_info", "")
                url = item.get("url", "")

                parsed_info = self._parse_cinejoy_raw_info(raw_info, s_name, e_name, url=url)
                
                # If Movie, leave extra_info blank. If Series, use parsed SxxEyy
                is_movie = (s_name == "Movie")
                extra_tag = "" if is_movie else parsed_info["extra_info"]

                # Disambiguate multiple distinct variants sharing the same (quality, server, ep)
                srv_name = parsed_info["server_name"]
                dedup_key = (parsed_info["quality"], srv_name, extra_tag)
                count = seen_server_keys.get(dedup_key, 0) + 1
                seen_server_keys[dedup_key] = count
                if count > 1:
                    srv_name = f"{srv_name} #{count}"
                
                # Add it to the final array
                valid.append({
                    "quality": parsed_info["quality"],
                    "size": parsed_info["size"],
                    "extra_info": extra_tag,
                    "direct_links": [
                        {
                            "server_name": srv_name,
                            "url": url
                        }
                    ]
                })
            except Exception as e:
                print(f"   ⚠️ Bypass parsing error: {e}", flush=True)
        
        return valid

    def _parse_cinejoy_raw_info(self, raw_info, season_text, episode_text, url=""):
        """Internal helper to parse CineJoy's pipe-delimited button/row text."""
        parts = [p.strip() for p in raw_info.split('|') if p.strip()]
        size_re = re.compile(r'^\d+(?:\.\d+)?\s*(?:TB|GB|MB)$', re.IGNORECASE)
        res_re = re.compile(r'\b(2160p|4K|1080p|720p|480p|360p)\b', re.IGNORECASE)
        spec_starts = {"web-dl", "webrip", "bluray", "hdrip", "hdtc", "camrip", "hdts"}

        is_spec_card = (
            len(parts) > 4
            or (parts and parts[0].lower() in spec_starts)
            or (len(parts) > 2 and parts[2] and not size_re.match(parts[2]) and any(size_re.match(p) for p in parts))
        )

        if is_spec_card:
            size = next((p for p in parts if size_re.match(p)), "")
            if not size:
                m_sz = re.search(r'(\d+(?:\.\d+)?\s*(?:TB|GB|MB))', raw_info, re.IGNORECASE)
                size = m_sz.group(1) if m_sz else ""

            m_res = res_re.search(f"{raw_info} {url}")
            resolution = m_res.group(1) if m_res else "HD"

            host = urlparse(url).hostname or "" if url else ""
            if "r2.cloudflarestorage.com" in host:
                path_seg = urlparse(url).path.strip("/").split("/")[0]
                server_name = f"R2 ({path_seg})" if path_seg else "R2"
            elif host:
                server_name = host
            else:
                server_name = parts[0] if parts else "Direct"

            # Preserve spec tokens & release title hint so main.py detects WEB-DL / audio / codec
            tag_parts = [p for p in parts if not size_re.match(p)]
            quality_tag = f"{resolution} {' '.join(tag_parts)}".strip()
        else:
            server_name = parts[0] if len(parts) > 0 else "Unknown Server"
            resolution = parts[1] if len(parts) > 1 else "HD"
            size = parts[2] if len(parts) > 2 else ""
            extra_tags = parts[3] if len(parts) > 3 else ""
            quality_tag = f"{resolution} {extra_tags}".strip()

        s_num = ''.join(filter(str.isdigit, season_text))
        e_num = ''.join(filter(str.isdigit, episode_text))
        
        s_str = f"S{int(s_num):02d}" if s_num else "S01"
        if "special" in season_text.lower():
            s_str = "S00"
            
        ep_str = f"{s_str}E{int(e_num):02d}" if e_num else ""
        
        return {
            "quality": quality_tag,
            "size": size,
            "server_name": server_name,
            "extra_info": ep_str
        }
