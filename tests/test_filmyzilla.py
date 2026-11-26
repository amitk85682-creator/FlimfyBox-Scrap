import asyncio
from unittest.mock import MagicMock, patch
from sites.filmyzilla import SitePlugin


def test_filmyzilla_sitemap_sort_prefers_numeric_id_when_no_lastmod():
    sitemap_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://www.filmyzilla90.com/movie/998/Old-Movie-(2001).html</loc></url>
      <url><loc>https://www.filmyzilla90.com/movie/22577/New-Movie-(2026).html</loc></url>
      <url><loc>https://www.filmyzilla90.com/movie/22576/Another-New-(2026).html</loc></url>
      <url><loc>https://www.filmyzilla90.com/movie/8999/Mid-Movie-(2022).html</loc></url>
    </urlset>"""

    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.content = sitemap_xml
    mock_resp.text = sitemap_xml.decode("utf-8")

    plugin = SitePlugin()
    with patch("sites.filmyzilla.requests.get", return_value=mock_resp):
        urls = asyncio.run(plugin.get_all_urls())

    assert urls == [
        "https://www.filmyzilla90.com/movie/22577/New-Movie-(2026).html",
        "https://www.filmyzilla90.com/movie/22576/Another-New-(2026).html",
        "https://www.filmyzilla90.com/movie/8999/Mid-Movie-(2022).html",
        "https://www.filmyzilla90.com/movie/998/Old-Movie-(2001).html",
    ]


def test_filmyzilla_sitemap_sort_respects_lastmod_first():
    sitemap_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url>
        <loc>https://www.filmyzilla90.com/movie/500/Updated-2026.html</loc>
        <lastmod>2026-11-26T00:00:00+00:00</lastmod>
      </url>
      <url>
        <loc>https://www.filmyzilla90.com/movie/22577/Older-2025.html</loc>
        <lastmod>2025-01-01T00:00:00+00:00</lastmod>
      </url>
    </urlset>"""

    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.content = sitemap_xml
    mock_resp.text = sitemap_xml.decode("utf-8")

    plugin = SitePlugin()
    with patch("sites.filmyzilla.requests.get", return_value=mock_resp):
        urls = asyncio.run(plugin.get_all_urls())

    assert urls[0] == "https://www.filmyzilla90.com/movie/500/Updated-2026.html"
