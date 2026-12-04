import asyncio
from unittest.mock import AsyncMock, MagicMock, patch
from sites.hdhub4u import SitePlugin
import sites.hdhub4u as hdhub_mod


def test_hdhub4u_target_website():
    plugin = SitePlugin()
    assert plugin.TARGET_WEBSITE == "https://new15.hdhub4u.cl"


def test_hdhub4u_discovery_retries_destroyed_context_and_closes_hanging_page():
    async def run():
        plugin = SitePlugin()
        mock_page = MagicMock()
        mock_page.route = AsyncMock()
        mock_page.url = "https://new17.hdhub4u.cl/"
        mock_page.wait_for_load_state = AsyncMock()
        mock_page.wait_for_timeout = AsyncMock()

        resp = MagicMock()
        resp.status = 200
        mock_page.goto = AsyncMock(return_value=resp)

        # Page 1 succeeds, Page 2 hits Execution context destroyed once then succeeds
        mock_page.evaluate = AsyncMock(
            side_effect=[
                ["https://new17.hdhub4u.cl/movie-one/"],
                RuntimeError("Page.evaluate: Execution context was destroyed, most likely because of a navigation"),
                ["https://new17.hdhub4u.cl/movie-two/"],
            ]
        )

        async def slow_close():
            await asyncio.sleep(60)

        mock_page.close = slow_close

        mock_ctx = MagicMock()
        mock_ctx.new_page = AsyncMock(return_value=mock_page)

        orig_wait_for = asyncio.wait_for

        async def fast_wait_for(coro, timeout=None):
            return await orig_wait_for(coro, timeout=0.05)

        with patch.object(hdhub_mod.asyncio, "wait_for", side_effect=fast_wait_for):
            urls = await plugin.get_all_urls(mock_ctx, watchdog_mode=True)

        assert urls == [
            "https://new17.hdhub4u.cl/movie-one/",
            "https://new17.hdhub4u.cl/movie-two/",
        ]
        assert mock_page.goto.call_args_list[0].args[0] == "https://new15.hdhub4u.cl/"
        assert mock_page.goto.call_args_list[1].args[0] == "https://new17.hdhub4u.cl/page/2/"

    asyncio.run(run())


def test_hdhub4u_discovery_falls_back_on_primary_error():
    async def run():
        plugin = SitePlugin()
        mock_page = MagicMock()
        mock_page.route = AsyncMock()
        mock_page.url = "https://new17.hdhub4u.cl/"
        mock_page.close = AsyncMock()

        resp_ok = MagicMock()
        resp_ok.status = 200
        mock_page.goto = AsyncMock(
            side_effect=[
                RuntimeError("net::ERR_NAME_NOT_RESOLVED"),
                resp_ok,
                resp_ok,
            ]
        )
        mock_page.evaluate = AsyncMock(
            side_effect=[
                ["https://new17.hdhub4u.cl/movie-a/"],
                ["https://new17.hdhub4u.cl/movie-b/"],
            ]
        )

        mock_ctx = MagicMock()
        mock_ctx.new_page = AsyncMock(return_value=mock_page)

        urls = await plugin.get_all_urls(mock_ctx, watchdog_mode=True)
        assert urls == [
            "https://new17.hdhub4u.cl/movie-a/",
            "https://new17.hdhub4u.cl/movie-b/",
        ]
        assert mock_page.goto.call_args_list[0].args[0] == "https://new15.hdhub4u.cl/"
        assert mock_page.goto.call_args_list[1].args[0] == "https://new17.hdhub4u.cl/"
        assert mock_page.goto.call_args_list[2].args[0] == "https://new17.hdhub4u.cl/page/2/"

    asyncio.run(run())


def test_hdhub4u_filters_apk_and_utility_urls_and_supports_greenmotors():
    assert SitePlugin._is_valid_post_url("https://new17.hdhub4u.cl/dark-season-1-hindi/")
    assert not SitePlugin._is_valid_post_url("https://new17.hdhub4u.cl/HDHub4u-v2.2.apk")
    assert not SitePlugin._is_valid_post_url("https://new17.hdhub4u.cl/disclaimer/")

    with open("sites/hdhub4u.py", "r", encoding="utf-8") as f:
        src = f.read()
    assert "'greenmotors'" in src
    assert '"greenmotors"' in src


def test_hdhub4u_full_discovery_uses_post_sitemaps():
    async def run():
        plugin = SitePlugin()
        mock_req = MagicMock()

        idx_resp = MagicMock(status=200)
        idx_resp.text = AsyncMock(
            return_value="<sitemapindex><sitemap><loc>https://new17.hdhub4u.cl/post-sitemap.xml</loc></sitemap><sitemap><loc>https://new17.hdhub4u.cl/post-sitemap2.xml</loc></sitemap></sitemapindex>"
        )
        pm2_resp = MagicMock(status=200)
        pm2_resp.text = AsyncMock(
            return_value="<urlset><url><loc>https://new17.hdhub4u.cl/new-movie-2026/</loc><lastmod>2026-12-04T10:00:00Z</lastmod></url></urlset>"
        )
        pm1_resp = MagicMock(status=200)
        pm1_resp.text = AsyncMock(
            return_value="<urlset><url><loc>https://new17.hdhub4u.cl/old-movie-2022/</loc><lastmod>2022-01-01T10:00:00Z</lastmod></url></urlset>"
        )

        mock_req.get = AsyncMock(side_effect=[idx_resp, pm2_resp, pm1_resp])

        mock_page = MagicMock()
        mock_page.route = AsyncMock()
        mock_page.url = "https://new17.hdhub4u.cl/"
        mock_page.close = AsyncMock()
        mock_page.goto = AsyncMock(return_value=MagicMock(status=200))
        mock_page.evaluate = AsyncMock(side_effect=[["https://new17.hdhub4u.cl/fresh-home/"], []])

        mock_ctx = MagicMock()
        mock_ctx.request = mock_req
        mock_ctx.new_page = AsyncMock(return_value=mock_page)

        urls = await plugin.get_all_urls(mock_ctx, watchdog_mode=False)
        assert urls == [
            "https://new17.hdhub4u.cl/fresh-home/",
            "https://new17.hdhub4u.cl/new-movie-2026/",
            "https://new17.hdhub4u.cl/old-movie-2022/",
        ]

    asyncio.run(run())
