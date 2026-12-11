import os

os.environ["MAX_LATENCY_MS"] = "0"
os.environ["SLOW_SECONDS"] = "0"

from fastapi.testclient import TestClient  # noqa: E402

from crawler_testsite import main  # noqa: E402

client = TestClient(main.app)


def test_page_is_deterministic_and_keeps_query():
    first = client.get("/page/5?run=abc")
    assert first.status_code == 200
    assert "<title>Test page 5</title>" in first.text
    assert first.text.count('<a href="/page/') == main.LINKS_PER_PAGE
    assert "?run=abc" in first.text
    assert client.get("/page/5?run=abc").text == first.text


def test_failure_routes():
    assert client.get("/broken/1").status_code == 500
    assert client.get("/notfound/1").status_code == 404
    assert client.get("/slow/1").status_code == 200
    redirect = client.get("/redirect/3?run=x", follow_redirects=False)
    assert redirect.status_code == 302 and redirect.headers["location"] == "/page/3?run=x"


def test_robots_disallows_private():
    assert "Disallow: /private/" in client.get("/robots.txt").text


def test_flaky_rate(monkeypatch):
    monkeypatch.setattr(main, "FLAKY_RATE", 1.0)
    assert client.get("/flaky/1").status_code == 503
    monkeypatch.setattr(main, "FLAKY_RATE", 0.0)
    assert client.get("/flaky/1").status_code == 200
