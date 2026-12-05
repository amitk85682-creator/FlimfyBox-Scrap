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


import job_queue


def test_fix_movie_details_preserves_numeric_titles():
    res_1917 = main.fix_movie_details(
        {"Raw_Title": "1917 (2019) Hindi Dubbed Full Movie", "Type": "Movies"}
    )
    assert res_1917["Search_Query"] == "1917"
    assert res_1917["Year"] == "2019"

    res_inc = main.fix_movie_details(
        {"Raw_Title": "Inception 2010 (2010) Hindi", "Type": "Movies"}
    )
    assert res_inc["Search_Query"] == "Inception"
    assert res_inc["Year"] == "2010"


def test_enqueue_jobs_bulk_batches_with_execute_values(monkeypatch):
    captured = []

    def fake_execute_values(cur, sql, argslist, page_size=500, fetch=True):
        captured.append((list(argslist), page_size, fetch))
        return [(i + 1,) for i in range(len(argslist))]

    monkeypatch.setattr(job_queue, "execute_values", fake_execute_values)
    conn = MagicMock()
    jobs = [("FilmyZilla", f"https://example.com/m/{i}") for i in range(600)]
    # Inject a duplicate URL to verify Python-side deduplication
    jobs.append(("FilmyZilla", "https://example.com/m/0"))

    inserted = job_queue.enqueue_jobs_bulk(conn, jobs, priority=100)
    assert inserted == 600
    assert len(captured) == 2
    assert len(captured[0][0]) == 500
    assert len(captured[1][0]) == 100
    conn.commit.assert_called_once()


def test_mirror_agnostic_scraped_url_dedup(monkeypatch):
    fake_cur = MagicMock()
    fake_cur.fetchall.return_value = [
        ("https://www.filmyzilla09.com/movie/22541/Sundaram.html", "hash123"),
        ("https://cinejoy.to/movie/940721-godzilla-2023", None),
    ]
    fake_conn = MagicMock()
    fake_conn.cursor.return_value = fake_cur

    monkeypatch.setattr(main, "get_db_connection", lambda: fake_conn)
    monkeypatch.setattr(main, "release_db_connection", lambda c: None)

    queried = [
        "https://www.filmyzilla94.com/movie/22541/Sundaram.html",
        "https://cinejoy.pk/movie/940721-godzilla-2023",
        "https://www.filmyzilla94.com/movie/99999/Brand-New.html",
    ]
    res = main.get_already_scraped_urls_bulk("FilmyZilla", queried)
    assert res == {
        "https://www.filmyzilla94.com/movie/22541/Sundaram.html": "hash123",
        "https://cinejoy.pk/movie/940721-godzilla-2023": None,
    }


def test_workflows_updated_and_broken_fix_db_removed():
    assert not os.path.exists(".github/workflows/fix_db.yml")

    with open(".github/workflows/scraper_cluster.yml", "r", encoding="utf-8") as f:
        cluster = f.read()
    assert "actions/checkout@v6" in cluster
    assert "actions/setup-python@v6" in cluster
    assert "actions/checkout@v4" not in cluster
    assert "actions/setup-python@v5" not in cluster
    assert 'cron: "23 1 * * *"' in cluster
    assert 'if [ "$MODE" == "discovery" ]; then' in cluster
    assert "timeout-minutes: ${{ fromJSON(needs.setup.outputs.timeout_minutes) }}" in cluster
    assert 'echo \'site_matrix=["filmyzilla","hdhub4u","cinejoy"]\'' in cluster

    with open(".github/workflows/dead_link_cleaner.yml", "r", encoding="utf-8") as f:
        cleaner = f.read()
    assert "actions/checkout@v6" in cleaner
    assert "actions/setup-python@v6" in cleaner
    assert "actions/checkout@v3" not in cleaner
    assert "actions/setup-python@v4" not in cleaner
    assert "timeout-minutes: 90" in cleaner
