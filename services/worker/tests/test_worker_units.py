from uuid import uuid4

import httpx
import pytest
import respx

from crawler_common.jobs import Claim
from crawler_worker.extract import extract
from crawler_worker.fetcher import Fetcher, FetchError, FetchResult, guard
from crawler_worker.processor import backoff_seconds, decide
from crawler_worker.settings import WorkerSettings

HTML = """<!doctype html><html lang="en-GB"><head>
<title>  Hello
 World </title>
<META NAME="Description" content="A page">
<meta property="og:title" content="OG">
<meta name="robots" content="index, nofollow">
<link rel="Canonical" href="/canon?b=2&a=1">
</head><body><h1>Head</h1>
<a href="/a">A</a> <a href="b?utm_source=x">B</a> <a href="/a#frag">dup</a>
<a href="javascript:void(0)">js</a> <a href="mailto:x@y.z">mail</a> <a href="http://other.org/">ext</a>
</body></html>"""


def test_extract():
    page = extract(HTML, "http://site.test/dir/page")
    assert page["title"] == "Hello World"
    assert page["meta_description"] == "A page"
    assert page["language"] == "en-GB"
    assert page["canonical_url"] == "http://site.test/canon?a=1&b=2"
    assert page["meta"]["og:title"] == "OG" and page["meta"]["h1"] == "Head"
    assert page["links"] == ["http://site.test/a", "http://site.test/dir/b", "http://other.org/"]
    assert page["nofollow"] is True


def test_extract_respects_base_and_cap():
    html = '<html><head><base href="http://cdn.test/x/"></head><body>' + "".join(
        f'<a href="p{i}">l</a>' for i in range(20)) + "</body></html>"
    page = extract(html, "http://site.test/", max_links=5)
    assert page["links"][0] == "http://cdn.test/x/p0"
    assert len(page["links"]) == 5 and page["links_count"] == 20


def _claim(attempts=1, max_attempts=3):
    return Claim(job_id=1, lease_token=uuid4(), attempts=attempts, max_attempts=max_attempts, url="http://a/",
                 normalized_url="http://a/", domain="a", depth=0, max_depth=0, submission_id=None)


def _fetched(status):
    return FetchResult("http://a/", status, "text/html", b"<html></html>", 10, False)


@pytest.mark.parametrize(
    ("attempts", "status", "error", "expected"),
    [
        (1, 200, None, "COMPLETED"),
        (1, 404, None, "COMPLETED"),
        (1, 503, None, "RETRY"),
        (3, 503, None, "FAILED"),
        (1, 429, None, "RETRY"),
        (1, None, FetchError("timeout", "x", retryable=True), "RETRY"),
        (3, None, FetchError("timeout", "x", retryable=True), "FAILED"),
        (1, None, FetchError("blocked_address", "x", retryable=False), "FAILED"),
    ],
)
def test_decide(attempts, status, error, expected):
    fetched = _fetched(status) if status else None
    assert decide(_claim(attempts), fetched, error).status == expected


def test_backoff_grows():
    assert 4 <= backoff_seconds(1, 5) <= 6
    assert 16 <= backoff_seconds(3, 5) <= 24


def test_domain_policies(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "x")
    s = WorkerSettings(domain_overrides="testsite:0:4, slow.test:5000:1", crawl_allowlist="testsite")
    assert s.policy_for("testsite").crawl_delay_ms == 0 and s.policy_for("testsite").concurrency == 4
    assert s.policy_for("testsite").overridden
    assert s.policy_for("example.com").crawl_delay_ms == 1000 and not s.policy_for("example.com").overridden
    assert s.allowlist() == {"testsite"}


@pytest.mark.parametrize("url", ["http://127.0.0.1/", "http://10.1.2.3/", "http://169.254.169.254/latest", "http://localhost/"])
async def test_guard_blocks_internal(url):
    with pytest.raises(FetchError) as exc:
        await guard(url, allowlist=set())
    assert exc.value.kind == "blocked_address" and not exc.value.retryable


async def test_guard_allowlist():
    await guard("http://127.0.0.1/", allowlist={"127.0.0.1"})


@respx.mock
async def test_fetch_follows_redirects_and_caps_body():
    respx.get("http://127.0.0.1/start").mock(return_value=httpx.Response(302, headers={"location": "/end"}))
    respx.get("http://127.0.0.1/end").mock(return_value=httpx.Response(
        200, headers={"content-type": "text/html; charset=utf-8"}, content=b"x" * 5000))
    f = Fetcher(user_agent="t", timeout_s=5, max_bytes=1000, max_redirects=3, allowlist={"127.0.0.1"})
    result = await f.fetch("http://127.0.0.1/start")
    await f.close()
    assert result.final_url == "http://127.0.0.1/end" and result.status == 200
    assert len(result.body) == 1000 and result.truncated and result.is_html


@respx.mock
async def test_fetch_redirect_loop():
    respx.get("http://127.0.0.1/loop").mock(return_value=httpx.Response(301, headers={"location": "/loop"}))
    f = Fetcher(user_agent="t", timeout_s=5, max_bytes=1000, max_redirects=3, allowlist={"127.0.0.1"})
    with pytest.raises(FetchError) as exc:
        await f.fetch("http://127.0.0.1/loop")
    await f.close()
    assert exc.value.kind == "too_many_redirects"


@respx.mock
async def test_fetch_timeout_is_retryable():
    respx.get("http://127.0.0.1/slow").mock(side_effect=httpx.ReadTimeout("slow"))
    f = Fetcher(user_agent="t", timeout_s=5, max_bytes=1000, max_redirects=3, allowlist={"127.0.0.1"})
    with pytest.raises(FetchError) as exc:
        await f.fetch("http://127.0.0.1/slow")
    await f.close()
    assert exc.value.kind == "timeout" and exc.value.retryable
