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
