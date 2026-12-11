from uuid import uuid4

from crawler_common.messages import DiscoveredLinks
from crawler_scheduler.registration import normalize_all, select_discovered


def test_normalize_all_counts_invalid():
    pairs, invalid = normalize_all(["http://a.com/x", "ftp://a.com", "not a url", " HTTP://A.com/x#f "])
    assert invalid == 2
    assert [n for _, n in pairs] == ["http://a.com/x", "http://a.com/x"]
    assert pairs[1][0] == "HTTP://A.com/x#f"


def _msg(urls):
    return DiscoveredLinks(parent_job_id=1, submission_id=uuid4(), domain="site.test", depth=1, max_depth=2, urls=urls)


def test_discovered_stay_on_domain_by_default():
    msg = _msg(["http://site.test/a", "http://other.test/b", "https://site.test:8443/c"])
    assert [n for _, n in select_discovered(msg, follow_external=False, limit=50)] == [
        "http://site.test/a", "https://site.test:8443/c"]
    assert len(select_discovered(msg, follow_external=True, limit=50)) == 3


def test_discovered_capped():
    msg = _msg([f"http://site.test/{i}" for i in range(100)])
    assert len(select_discovered(msg, follow_external=False, limit=10)) == 10
