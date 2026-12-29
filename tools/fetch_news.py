#!/usr/bin/env python3
"""World News 24 — server-side headline collector (Python stdlib only).

Fetches public publisher RSS feeds + Google News country editions,
keeps only stories from the last 24 hours, dedupes, and writes news.json
next to index.html. Run by GitHub Actions every 30 minutes; also runnable
locally:  python3 tools/fetch_news.py
No API keys, no secrets, no paid service.
"""
import concurrent.futures
import datetime
import email.utils
import html
import json
import os
import re
import sys
import urllib.request
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "news.json")
UA = "Mozilla/5.0 (compatible; WorldNews24/1.0; +https://desihasidaily.github.io/world-news-24/)"
TIMEOUT = 15
CAP = 40  # max stories per section

# (source, country, url) — same feeds the page uses in its live fallback.
CATEGORY_FEEDS = {
    "world": [
        ("BBC News", "United Kingdom", "https://feeds.bbci.co.uk/news/world/rss.xml"),
        ("Al Jazeera", "Qatar", "https://www.aljazeera.com/xml/rss/all.xml"),
        ("The Guardian", "United Kingdom", "https://www.theguardian.com/world/rss"),
        ("DW News", "Germany", "https://rss.dw.com/rdf/rss-en-world"),
        ("NPR", "United States", "https://feeds.npr.org/1001/rss.xml"),
    ],
    "india": [
        ("The Hindu", "India", "https://www.thehindu.com/news/national/feeder/default.rss"),
        ("The Indian Express", "India", "https://indianexpress.com/section/india/feed/"),
        ("BBC News", "India", "https://feeds.bbci.co.uk/news/world/asia/india/rss.xml"),
    ],
    "politics": [
        ("BBC News", "United Kingdom", "https://feeds.bbci.co.uk/news/politics/rss.xml"),
        ("The Guardian", "United Kingdom", "https://www.theguardian.com/politics/rss"),
    ],
    "business": [
        ("BBC News", "United Kingdom", "https://feeds.bbci.co.uk/news/business/rss.xml"),
        ("The Guardian", "United Kingdom", "https://www.theguardian.com/business/rss"),
    ],
    "technology": [
        ("BBC News", "United Kingdom", "https://feeds.bbci.co.uk/news/technology/rss.xml"),
        ("The Guardian", "United Kingdom", "https://www.theguardian.com/technology/rss"),
    ],
    "sports": [
        ("BBC Sport", "United Kingdom", "https://feeds.bbci.co.uk/sport/rss.xml"),
        ("The Guardian", "United Kingdom", "https://www.theguardian.com/sport/rss"),
    ],
    "health": [
        ("BBC News", "United Kingdom", "https://feeds.bbci.co.uk/news/health/rss.xml"),
        ("The Guardian", "United Kingdom", "https://www.theguardian.com/society/health/rss"),
    ],
    "entertainment": [
        ("BBC News", "United Kingdom", "https://feeds.bbci.co.uk/news/entertainment_and_arts/rss.xml"),
        ("The Guardian", "United Kingdom", "https://www.theguardian.com/culture/rss"),
    ],
}

COUNTRY_NAMES = {
    "IN": "India", "US": "United States", "GB": "United Kingdom", "PK": "Pakistan",
    "BD": "Bangladesh", "NP": "Nepal", "LK": "Sri Lanka", "AE": "UAE",
    "SA": "Saudi Arabia", "AU": "Australia", "CA": "Canada", "DE": "Germany",
    "FR": "France", "JP": "Japan", "SG": "Singapore", "ZA": "South Africa",
    "NG": "Nigeria", "BR": "Brazil",
}

COUNTRY_FEEDS = {
    "IN": [("The Hindu", "https://www.thehindu.com/news/national/feeder/default.rss"),
           ("BBC News", "https://feeds.bbci.co.uk/news/world/asia/india/rss.xml"),
           ("The Indian Express", "https://indianexpress.com/section/india/feed/")],
    "US": [("ABC News", "https://abcnews.go.com/abcnews/topstories"),
           ("NPR", "https://feeds.npr.org/1001/rss.xml")],
    "GB": [("BBC News", "https://feeds.bbci.co.uk/news/uk/rss.xml"),
           ("The Guardian", "https://www.theguardian.com/uk/rss")],
    "PK": [("Dawn", "https://www.dawn.com/feeds/home")],
    "BD": [("The Daily Star", "https://www.thedailystar.net/frontpage/rss.xml")],
    "NP": [("OnlineKhabar", "https://english.onlinekhabar.com/feed"),
           ("Nepali Times", "https://nepalitimes.com/feed")],
    "LK": [("Ada Derana", "https://www.adaderana.lk/rss.php")],
    "AE": [("The National", "https://www.thenationalnews.com/arc/outboundfeeds/rss/?outputType=xml")],
    "SA": [("Arab News", "https://www.arabnews.com/rss.xml")],
    "AU": [("ABC News Australia", "https://www.abc.net.au/news/feed/51120/rss.xml")],
    "CA": [("CBC News", "https://www.cbc.ca/webfeed/rss/rss-topstories")],
    "DE": [("DW News", "https://rss.dw.com/rdf/rss-en-all")],
    "FR": [("France 24", "https://www.france24.com/en/rss")],
    "JP": [("The Japan Times", "https://www.japantimes.co.jp/feed/")],
    "SG": [("CNA", "https://www.channelnewsasia.com/api/v1/rss-outbound-feed?_format=xml&category=10416")],
    "ZA": [("IOL", "https://www.iol.co.za/rss")],
    "NG": [("Premium Times", "https://www.premiumtimesng.com/feed")],
    "BR": [("The Rio Times", "https://www.riotimesonline.com/feed/")],
}


def strip_html(s):
    s = re.sub(r"<[^>]+>", " ", s or "")
    return re.sub(r"\s+", " ", html.unescape(s)).strip()


def parse_date(s):
    if not s:
        return None
    s = s.strip()
    try:
        dt = email.utils.parsedate_to_datetime(s)
    except (TypeError, ValueError):
        dt = None
    if dt is None:
        try:
            dt = datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt.astimezone(datetime.timezone.utc)


def local(tag):
    return tag.rsplit("}", 1)[-1].lower()


def child_text(item, names):
    for ch in item:
        if local(ch.tag) in names and ch.text and ch.text.strip():
            return ch.text.strip()
    return ""


def find_image(item, desc_html):
    best = ""
    for ch in item.iter():
        name = local(ch.tag)
        if name in ("thumbnail", "content") and ch.get("url"):
            # media:content may be video; prefer explicit image type/medium
            if ch.get("medium") == "image" or (ch.get("type") or "").startswith("image") or name == "thumbnail":
                return ch.get("url")
            best = best or ch.get("url")
        if name == "enclosure" and ch.get("url") and (ch.get("type") or "image").startswith("image"):
            best = best or ch.get("url")
    if best:
        return best
    m = re.search(r'<img[^>]+src=["\']([^"\']+)', desc_html or "", re.I)
    return m.group(1) if m else ""


def parse_feed(xml_bytes, src, country, cat, google_news=False):
    stories = []
    root = ET.fromstring(xml_bytes)
    items = [el for el in root.iter() if local(el.tag) in ("item", "entry")]
    for it in items[:30]:
        title = strip_html(child_text(it, ("title",)))
        link = child_text(it, ("link",))
        if not link:  # Atom: <link href="...">
            for ch in it:
                if local(ch.tag) == "link" and ch.get("href"):
                    link = ch.get("href")
                    break
        raw_date = child_text(it, ("pubdate", "published", "updated", "date"))
        dt = parse_date(raw_date)
        desc_html = child_text(it, ("description", "summary", "content"))
        if not title or not link or dt is None:
            continue
        story_src, summary = src, strip_html(desc_html)[:220]
        if google_news:
            parts = title.split(" - ")
            if len(parts) > 1:
                story_src = parts.pop().strip()
                title = " - ".join(parts).strip()
            summary = ""
        stories.append({
            "title": title,
            "link": link,
            "source": story_src,
            "country": country,
            "category": cat,
            "published": dt.isoformat().replace("+00:00", "Z"),
            "image": find_image(it, desc_html),
            "summary": summary,
            "_dt": dt,
        })
    return stories


def fetch(job):
    """job = (src, country, url, cat, google_news). Never raises."""
    src, country, url, cat, gn = job
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/rss+xml, application/xml, text/xml, */*"})
        with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
            data = r.read()
        stories = parse_feed(data, src, country, cat, gn)
        return job, stories, None
    except Exception as e:  # per-feed failure isolation
        return job, [], "%s: %s" % (type(e).__name__, e)


def clean(stories, now):
    seen, out = set(), []
    for s in sorted(stories, key=lambda x: x["_dt"], reverse=True):
        age = (now - s["_dt"]).total_seconds()
        if age > 24 * 3600 or age < -3600:  # last 24 hours only
            continue
        key = re.sub(r"[^a-z0-9]+", " ", s["title"].lower()).strip()[:70]
        if key in seen:
            continue
        seen.add(key)
        out.append({k: v for k, v in s.items() if k != "_dt"})
        if len(out) >= CAP:
            break
    return out


def main():
    now = datetime.datetime.now(datetime.timezone.utc)
    jobs = {}  # url+cat -> job, plus section routing
    routes = []  # (job, section_kind, section_key)

    for cat, feeds in CATEGORY_FEEDS.items():
        for src, country, url in feeds:
            job = (src, country, url, cat, False)
            routes.append((job, "category", cat))
    for code, feeds in COUNTRY_FEEDS.items():
        name = COUNTRY_NAMES[code]
        for src, url in feeds:
            job = (src, name, url, "Top in " + name, False)
            routes.append((job, "country", code))
        gn_url = "https://news.google.com/rss?hl=en-%s&gl=%s&ceid=%s:en" % (code, code, code)
        job = ("Google News · " + name, name, gn_url, "Top in " + name, True)
        routes.append((job, "country", code))

    # Fetch each unique (url, cat, gn) once, in parallel.
    unique = {}
    for job, _, _ in routes:
        unique.setdefault((job[2], job[3], job[4]), job)
    results = {}
    failures = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        for job, stories, err in ex.map(fetch, list(unique.values())):
            results[(job[2], job[3], job[4])] = stories
            status = "ok %d" % len(stories) if err is None else "FAIL " + err
            print("%-28s %-12s %s" % (job[0], job[3], status))
            if err:
                failures.append("%s (%s): %s" % (job[0], job[2], err))

    cat_stories = {c: [] for c in CATEGORY_FEEDS}
    country_stories = {c: [] for c in COUNTRY_FEEDS}
    for job, kind, key in routes:
        stories = results.get((job[2], job[3], job[4]), [])
        if kind == "category":
            cat_stories[key].extend(stories)
        else:
            country_stories[key].extend(stories)

    data = {
        "generatedAt": now.isoformat().replace("+00:00", "Z"),
        "world": clean(cat_stories.pop("world"), now),
        "india": clean(cat_stories.pop("india"), now),
        "categories": {c: clean(s, now) for c, s in cat_stories.items()},
        "countries": {c: clean(s, now) for c, s in country_stories.items()},
        "failedFeeds": failures,
    }
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
        f.write("\n")

    print("\nnews.json written: %.0f KB" % (os.path.getsize(OUT) / 1024))
    print("world=%d india=%d" % (len(data["world"]), len(data["india"])))
    for c, s in data["categories"].items():
        print("category %-14s %d" % (c, len(s)))
    for c in sorted(data["countries"]):
        print("country %-3s %d" % (c, len(data["countries"][c])))
    if not data["world"] and not data["india"]:
        print("ERROR: no world/india stories at all", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
