import asyncio
import os
from unittest.mock import AsyncMock, MagicMock
import main
import dead_link_cleaner


class _HangingResource:
    async def close(self):
        await asyncio.sleep(60)


def test_main_safe_close_returns_quickly_on_hang():
    async def run():
        await main._safe_close(_HangingResource(), timeout=0.05)

    asyncio.run(run())


def test_cleaner_safe_close_returns_quickly_on_hang():
    async def run():
        await dead_link_cleaner._safe_close(_HangingResource(), timeout=0.05)

    asyncio.run(run())


def test_cleaner_keeps_link_on_transient_timeout():
    async def run():
        mock_session = MagicMock()
        mock_session.get.side_effect = RuntimeError("network blip")

        mock_page = MagicMock()
        mock_page.goto = AsyncMock(side_effect=TimeoutError("30000ms exceeded"))
        mock_page.close = AsyncMock()

        mock_context = MagicMock()
        mock_context.new_page = AsyncMock(return_value=mock_page)

        dead_ids = []
        sem = asyncio.Semaphore(1)
        await dead_link_cleaner.check_link(
            mock_session, mock_context, 42, "https://example.com/file", "Test Movie", sem, dead_ids
        )
        assert dead_ids == []
        assert mock_page.goto.await_count == 2

    asyncio.run(run())


def test_cleaner_deletes_link_on_dead_text():
    async def run():
        mock_session = MagicMock()
        mock_session.get.side_effect = RuntimeError("html page")

        mock_resp = MagicMock()
        mock_resp.status = 200

        mock_page = MagicMock()
        mock_page.goto = AsyncMock(return_value=mock_resp)
        mock_page.evaluate = AsyncMock(return_value="error: file not found on server")
        mock_page.close = AsyncMock()

        mock_context = MagicMock()
        mock_context.new_page = AsyncMock(return_value=mock_page)

        dead_ids = []
        sem = asyncio.Semaphore(1)
        await dead_link_cleaner.check_link(
            mock_session, mock_context, 99, "https://example.com/dead", "Dead Movie", sem, dead_ids
        )
        assert dead_ids == [99]

    asyncio.run(run())


def test_workflows_updated_and_broken_fix_db_removed():
    assert not os.path.exists(".github/workflows/fix_db.yml")

    with open(".github/workflows/scraper_cluster.yml", "r", encoding="utf-8") as f:
        cluster = f.read()
    assert "actions/checkout@v6" in cluster
    assert "actions/setup-python@v6" in cluster
    assert "actions/checkout@v4" not in cluster
    assert "actions/setup-python@v5" not in cluster
    assert 'if [ "$MODE" == "watchdog" ] || [ "$MODE" == "worker" ] || { [ "$MODE" == "discovery" ] && [ "$DISC_WD" == "true" ]; }; then' in cluster
    assert "timeout-minutes: ${{ fromJSON(needs.setup.outputs.timeout_minutes) }}" in cluster
    assert 'echo \'site_matrix=["filmyzilla","hdhub4u"]\'' in cluster

    with open(".github/workflows/dead_link_cleaner.yml", "r", encoding="utf-8") as f:
        cleaner = f.read()
    assert "actions/checkout@v6" in cleaner
    assert "actions/setup-python@v6" in cleaner
    assert "actions/checkout@v3" not in cleaner
    assert "actions/setup-python@v4" not in cleaner
    assert "timeout-minutes: 90" in cleaner
