import pytest

from crawler_common.urls import InvalidURL, domain_of, is_valid, normalize_url, url_hash


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("http://Example.COM", "http://example.com/"),
        ("HTTP://example.com:80/", "http://example.com/"),
        ("https://example.com:443/a", "https://example.com/a"),
        ("https://example.com:8443/a", "https://example.com:8443/a"),
        ("http://example.com/a/b/../c/./d", "http://example.com/a/c/d"),
        ("http://example.com/a/b/", "http://example.com/a/b/"),
        ("http://example.com/..", "http://example.com/"),
        ("http://example.com/page#section", "http://example.com/page"),
        ("http://example.com/?b=2&a=1", "http://example.com/?a=1&b=2"),
        ("http://example.com/?utm_source=x&id=7&fbclid=abc&gclid=z", "http://example.com/?id=7"),
        ("http://example.com/?UTM_Medium=x", "http://example.com/"),
        ("http://example.com/%7Euser/%2f", "http://example.com/~user/%2F"),
        ("http://example.com/a b", "http://example.com/a%20b"),
        ("http://example.com/café", "http://example.com/caf%C3%A9"),
        ("http://user:pw@example.com/", "http://example.com/"),
        ("http://example.com./x", "http://example.com/x"),
        ("http://bücher.de/", "http://xn--bcher-kva.de/"),
        ("  http://example.com/trim  ", "http://example.com/trim"),
        ("http://example.com/100%", "http://example.com/100%25"),
        ("http://[::1]:8080/x", "http://[::1]:8080/x"),
    ],
)
def test_normalize(raw, expected):
    assert normalize_url(raw) == expected


def test_relative_resolution():
    assert normalize_url("../x?q=1#f", base="http://example.com/a/b/c") == "http://example.com/a/x?q=1"
    assert normalize_url("//other.org/p", base="https://example.com/") == "https://other.org/p"


@pytest.mark.parametrize(
    "raw",
    ["", "   ", "ftp://example.com/", "mailto:a@b.c", "javascript:alert(1)", "http://", "example.com",
     "http://exa mple.com/", "http://example.com:99999/", "http://" + "a" * 2050 + ".com/"],
)
def test_invalid(raw):
    with pytest.raises(InvalidURL):
        normalize_url(raw)
    assert not is_valid(raw)


def test_spellings_share_hash():
    spellings = [
        "http://example.com/a?x=1&y=2",
        "HTTP://EXAMPLE.com:80/a?y=2&x=1",
        "http://example.com/./a?x=1&y=2#top",
        "http://example.com/b/../a?utm_campaign=c&x=1&y=2",
        "http://example.com/%61?x=1&y=2",
    ]
    hashes = {url_hash(normalize_url(s)) for s in spellings}
    assert len(hashes) == 1


def test_domain_of():
    assert domain_of("http://testsite:8000/page/1") == "testsite"
    assert domain_of("https://example.com/") == "example.com"
