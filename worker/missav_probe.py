#!/usr/bin/env python3
"""Live MissAV listing probe. It only reads listing pages; it never downloads media."""
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
from urllib.parse import urlsplit

from M3U8Sites.SiteMissAV import MissAVBrowser

TARGETS = [
    ("home", "https://missav.ws/dm265/en"),
    ("actresses", "https://missav.ws/en/actresses"),
    ("genres", "https://missav.ws/en/genres"),
    ("makers", "https://missav.ws/en/makers"),
    ("actress_listing", "https://missav.ws/dm289/en/actresses/%E6%B3%A2%E5%A4%9A%E9%87%8E%E7%B5%90%E8%A1%A3"),
    ("genre_listing", "https://missav.ws/dm96/en/genres/Hd"),
    ("maker_listing", "https://missav.ws/dm825/en/makers/Moody%27s"),
]

def main():
    failures = []
    for name, url in TARGETS:
        try:
            videos = MissAVBrowser.fetch_page(url)
            result = {"target": name, "host": urlsplit(url).hostname,
                      "video_cards": len(videos),
                      "sample": [{"url": v.get("url"), "title": v.get("title", "")[:100]}
                                 for v in videos[:3]]}
            if name.endswith("_listing") and not videos:
                failures.append(name + ": no video cards parsed")
            if name.endswith("_listing"):
                page2 = MissAVBrowser.fetch_page(MissAVBrowser.page_url(url, 2))
                result["page_2_video_cards"] = len(page2)
                if not page2:
                    failures.append(name + ": page 2 returned no video cards")
            print(json.dumps(result, ensure_ascii=False))
        except Exception as exc:
            failures.append(name + ": " + str(exc))
            print(json.dumps({"target": name, "error": str(exc)}, ensure_ascii=False))
    if failures:
        print("PROBE_FAILED: " + " | ".join(failures), file=sys.stderr)
        raise SystemExit(1)
    print("PROBE_OK: all sample MissAV listing pages returned video cards")

if __name__ == "__main__":
    main()
