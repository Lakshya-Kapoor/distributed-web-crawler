import os

os.environ.setdefault("POSTGRES_PASSWORD", "unit-test")
os.environ.setdefault("APP_VERSION", "test-1")

from fastapi.testclient import TestClient  # noqa: E402

from crawler_api.main import app  # noqa: E402
from crawler_api.submissions import chunked, loadgen_urls, split_valid  # noqa: E402

# Without the context manager the lifespan (DB/Kafka connections) doesn't run;
# these tests only touch code paths that don't need them.
client = TestClient(app)


def test_split_valid():
    valid, invalid = split_valid(["http://a.com", " https://b.com/x ", "ftp://c", "nope", ""])
    assert valid == ["http://a.com", "https://b.com/x"]
    assert invalid == ["ftp://c", "nope", ""]


def test_chunked():
    assert [len(c) for c in chunked(list(map(str, range(1201))), 500)] == [500, 500, 201]
    assert chunked([], 500) == []


def test_loadgen_urls_unique_and_tagged():
    run, urls = loadgen_urls("http://testsite:8000/", 300, include_failures=False)
    assert len(set(urls)) == 300
    assert all(u.startswith("http://testsite:8000/page/") and u.endswith(f"?run={run}") for u in urls)
    _, mixed = loadgen_urls("http://testsite:8000", 2000, include_failures=True)
    assert any("/broken/" in u for u in mixed) and any("/page/" in u for u in mixed)


def test_health_and_version():
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/api/v1/version").json()["version"] == "test-1"


def test_submission_validation():
    assert client.post("/api/v1/submissions", json={"urls": []}).status_code == 422
    assert client.post("/api/v1/submissions", json={"urls": ["http://a"], "max_depth": -1}).status_code == 422
    assert client.get("/api/v1/jobs?status=BOGUS").status_code == 422
    assert client.get("/api/v1/jobs?size=1000").status_code == 422


def test_loadgen_disabled_by_default():
    assert client.post("/api/v1/loadgen", json={"count": 10}).status_code == 404
