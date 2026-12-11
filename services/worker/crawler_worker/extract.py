"""HTML -> structured page data."""

from selectolax.lexbor import LexborHTMLParser as HTMLParser

from crawler_common.urls import InvalidURL, normalize_url

_SKIP_SCHEMES = ("javascript:", "mailto:", "tel:", "data:", "#")


def _clip(text: str | None, limit: int) -> str | None:
    if text is None:
        return None
    text = " ".join(text.split())
    return text[:limit] or None


def extract(html: str, page_url: str, max_links: int = 500) -> dict:
    tree = HTMLParser(html)

    base = page_url
    base_tag = tree.css_first("base[href]")
    if base_tag:
        try:
            base = normalize_url(base_tag.attributes.get("href") or "", base=page_url)
        except InvalidURL:
            pass

    title_node = tree.css_first("title")
    meta: dict[str, str] = {}
    description = None
    for node in tree.css("meta"):
        attrs = {k.lower(): (v or "") for k, v in node.attributes.items()}
        key = (attrs.get("name") or attrs.get("property") or "").lower()
        content = attrs.get("content", "")
        if not key or not content:
            continue
        if key == "description":
            description = content
        elif key.startswith("og:") or key in ("robots", "keywords", "author", "generator"):
            meta[key] = _clip(content, 500) or ""

    h1 = tree.css_first("h1")
    if h1:
        meta["h1"] = _clip(h1.text(), 500) or ""

    canonical = None
    for node in tree.css("link[rel]"):
        if (node.attributes.get("rel") or "").lower() == "canonical" and node.attributes.get("href"):
            try:
                canonical = normalize_url(node.attributes["href"], base=base)
            except InvalidURL:
                pass
            break

    html_node = tree.css_first("html")
    language = _clip(html_node.attributes.get("lang"), 20) if html_node else None

    links: list[str] = []
    seen: set[str] = set()
    for node in tree.css("a[href]"):
        href = (node.attributes.get("href") or "").strip()
        if not href or href.lower().startswith(_SKIP_SCHEMES):
            continue
        try:
            url = normalize_url(href, base=base)
        except InvalidURL:
            continue
        if url not in seen:
            seen.add(url)
            links.append(url)

    return {
        "title": _clip(title_node.text(), 1000) if title_node else None,
        "meta_description": _clip(description, 2000),
        "canonical_url": canonical,
        "language": language,
        "meta": meta,
        "links": links[:max_links],
        "links_count": len(links),
        "nofollow": "nofollow" in meta.get("robots", "").lower(),
    }
