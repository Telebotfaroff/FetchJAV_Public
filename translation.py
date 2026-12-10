"""Lightweight cached title translation to English.

Uses Google's public web translation endpoint without an API key. Translation is
only attempted for CJK titles; on network/provider failure the original title is
returned so scraping and downloads never fail because translation is unavailable.
"""
import html
import re
import threading
from urllib.parse import urlencode

import requests

_CACHE = {}
_LOCK = threading.Lock()
_SESSION = requests.Session()
_CJK_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]")
_CODE_RE = re.compile(r"^([A-Za-z]{2,12}[-_ ]?\d{2,6})(?:\s+|$)")


def translate_to_english(value, timeout=8):
    original = html.unescape(str(value or "")).strip()
    if not original or not _CJK_RE.search(original):
        return original

    with _LOCK:
        cached = _CACHE.get(original)
    if cached:
        return cached

    code_match = _CODE_RE.match(original)
    prefix = code_match.group(1) if code_match else ""
    text = original[code_match.end():].strip() if code_match else original
    if not text:
        return original

    try:
        params = urlencode({
            "client": "gtx",
            "sl": "auto",
            "tl": "en",
            "dt": "t",
            "q": text,
        })
        response = _SESSION.get(
            "https://translate.googleapis.com/translate_a/single?" + params,
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=timeout,
        )
        response.raise_for_status()
        payload = response.json()
        translated = "".join(
            part[0] for part in (payload[0] or [])
            if part and part[0]
        ).strip()
        if not translated or _CJK_RE.search(translated):
            return original
        result = (prefix + " " + translated).strip() if prefix else translated
        with _LOCK:
            _CACHE[original] = result
        return result
    except Exception:
        return original
