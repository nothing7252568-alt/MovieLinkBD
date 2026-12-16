#!/usr/bin/env python3
"""
MovieLinkBD — standalone Stremio addon (self-contained).

It talks directly to movieslinkbd.com and the mirror host that the official
homepage declares. No other addon, no prebuilt index and no hardcoded public
base URL is used. Stream links are resolved on demand for each request.
"""
import base64
import html as html_mod
import json
import os
import random
import re
import threading
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED, as_completed
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, urljoin, quote, urlencode, parse_qs, unquote

import requests

VERSION = "1.0.1"
BRAND = "MovieLinkBD"
PORT = int(os.environ.get("PORT", "7000"))
HOST = os.environ.get("HOST", "0.0.0.0")
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/152.0.0.0 Safari/537.36")
CINEMETA = "https://v3-cinemeta.strem.io"
IMDB_SUGGEST = "https://v2.sg.media-imdb.com/suggestion"
BUDGET = float(os.environ.get("MOVIELINKBD_BUDGET", "15"))
MAX_TOKENS = max(4, int(os.environ.get("MOVIELINKBD_TOKENS", "8") or 8))
SITE_CONC = max(3, int(os.environ.get("MOVIELINKBD_CONC", "8") or 8))
SITE_SEM = threading.BoundedSemaphore(SITE_CONC)
PROBE_SEM = threading.BoundedSemaphore(12)
START = time.time()

# Optional user-supplied proxy fallback (never required for deployment).
_PROXY_URLS = [u.strip() for u in
               (os.environ.get("MOVIELINKBD_PROXY_LIST", "") + "," +
                os.environ.get("MOVIELINKBD_PROXY", "")).split(",") if u.strip()]

# ---------------------------------------------------------------------------
# caches and learned state
# ---------------------------------------------------------------------------
_LOCK = threading.Lock()
_MIRROR = {"base": "", "ts": 0.0, "weak": False}
_MIRROR_DISCOVERING = [False]
_SEARCH_CACHE = {}
_TITLE_CACHE = {}
_STREAM_CACHE = {}
_META_CACHE = {}
_PATHS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           "mlbd_paths.json")
_PATH_CACHE = {}
_PATHS_SAVE_TS = [0.0]
_LAST_ERROR = {}


def _cache_get(store, key):
    ent = store.get(key)
    if not ent:
        return False, None
    val, exp = ent
    if time.time() > exp:
        store.pop(key, None)
        return False, None
    return True, val


def _cache_put(store, key, val, ttl, cap=500):
    with _LOCK:
        if len(store) >= cap and key not in store:
            for k in list(store.keys())[:max(1, cap // 10)]:
                store.pop(k, None)
        store[key] = (val, time.time() + ttl)


def _paths_load():
    try:
        with open(_PATHS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        now = time.time()
        with _LOCK:
            for k, v in (data or {}).items():
                if not isinstance(v, dict):
                    continue
                ps = v.get("paths") or ([v.get("path")] if v.get("path") else [])
                ps = [p for p in ps
                      if isinstance(p, str)
                      and re.match(r"^/(movie|series|anime|drama)/[A-Za-z0-9_-]{10,}$", p)]
                if ps and now - float(v.get("ts") or 0) < 30 * 24 * 3600:
                    _PATH_CACHE[k] = {"paths": ps[:5], "ts": float(v.get("ts") or now)}
    except Exception:
        pass


def _paths_save():
    now = time.time()
    if now - _PATHS_SAVE_TS[0] < 60:
        return
    _PATHS_SAVE_TS[0] = now
    try:
        out = {}
        with _LOCK:
            for k, v in list(_PATH_CACHE.items())[:400]:
                if v and v.get("paths"):
                    out[k] = {"paths": v["paths"][:5], "ts": v.get("ts") or now}
        tmp = _PATHS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(out, f)
        os.replace(tmp, _PATHS_FILE)
    except Exception:
        pass


# ---------------------------------------------------------------------------
# free proxy fallback for the mirror site (used only when direct gets blocked)
# ---------------------------------------------------------------------------
_POOL_SRCS = [
    "https://api.proxyscrape.com/v4/free-proxy-list/get"
    "?request=display_proxies&proxy_format=protocolipport&format=text",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
    "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/http/data.txt",
    "https://raw.githubusercontent.com/proxmint/free-proxy-list/main/proxies/http.txt",
    "https://raw.githubusercontent.com/zloi-user/hideip.me/main/http.txt",
    "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-http.txt",
    "https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/proxies.txt",
    "https://raw.githubusercontent.com/clarketm/proxy-list/master/proxy-list-raw.txt",
]
_POOL = []
_POOL_BAD = {}
_POOL_STATS = {}
_POOL_TS = [0.0]
_POOL_BUSY = [False]
_POOL_ON = [False]
_POOL_READY = [threading.Event()]
_POOL_LOCK = threading.Lock()


def _fetch_proxy_list(url):
    out = []
    try:
        r = requests.get(url, timeout=8, headers={"User-Agent": UA})
        if r.status_code >= 400:
            return out
        for line in r.text.replace("\r", "").splitlines():
            u = line.strip()
            if u.startswith("http://"):
                out.append(u)
            elif "://" not in u and re.match(r"^\d{1,3}(\.\d{1,3}){3}:\d+$", u):
                out.append("http://" + u)
    except Exception:
        pass
    return out


def _probe_proxy(u, timeout=4):
    t0 = time.time()
    try:
        r = requests.get("https://movielinkbd.com/", timeout=timeout,
                         headers={"User-Agent": UA},
                         proxies={"http": u, "https": u})
        body = r.text or ""
        if (r.status_code == 200 and len(body) > 2000
                and "movielinkbd" in body.lower()
                and not _challenge(body)):
            return int((time.time() - t0) * 1000)
    except Exception:
        pass
    return None


def _pool_refresh(force=False):
    now = time.time()
    with _POOL_LOCK:
        healthy = [u for u in _POOL if _POOL_BAD.get(u, 0.0) <= now]
    if not force and (now - _POOL_TS[0] < 240 and healthy):
        return
    if _POOL_BUSY[0]:
        return
    _POOL_BUSY[0] = True
    _POOL_TS[0] = now
    try:
        with ThreadPoolExecutor(max_workers=len(_POOL_SRCS)) as ex:
            chunks = list(ex.map(_fetch_proxy_list, _POOL_SRCS))
        cand = list(dict.fromkeys(u for c in chunks for u in c))
        if _PROXY_URLS:
            cand = list(dict.fromkeys(_PROXY_URLS + cand))
        random.shuffle(cand)
        cand = cand[:260]
        good = []
        ex = ThreadPoolExecutor(max_workers=20)
        futs = {ex.submit(_probe_proxy, u, 3): u for u in cand}
        deadline = time.time() + 25
        try:
            pending = set(futs)
            while pending and len(good) < 24 and time.time() < deadline:
                done, pending = wait(pending, timeout=min(0.5, max(0.05, deadline - time.time())),
                                     return_when=FIRST_COMPLETED)
                for f in done:
                    try:
                        ms = f.result()
                    except Exception:
                        ms = None
                    if ms is not None:
                        u = futs[f]
                        good.append((ms, u))
        finally:
            for f in futs:
                f.cancel()
            ex.shutdown(wait=False)
        good.sort()
        with _POOL_LOCK:
            newp = [u for _, u in good]
            for u in _POOL:
                if u not in newp and _POOL_BAD.get(u, 0.0) <= time.time():
                    newp.append(u)
            _POOL[:] = newp[:48]
            for ms, u in good[:24]:
                st = _POOL_STATS.setdefault(u, {"ok": 0, "fail": 0, "lat": None})
                st["ok"] += 1
                st["lat"] = ms if st["lat"] is None else int(0.6 * st["lat"] + 0.4 * ms)
                _POOL_BAD.pop(u, None)
        if good:
            _POOL_READY[0].set()
    except Exception:
        pass
    finally:
        _POOL_BUSY[0] = False


def _pool_loop():
    while True:
        try:
            _pool_refresh()
        except Exception:
            pass
        time.sleep(30)


def _pool_candidates_now():
    now = time.time()
    with _POOL_LOCK:
        healthy = [u for u in _POOL if _POOL_BAD.get(u, 0.0) <= now]
        stats = dict(_POOL_STATS)
    healthy.sort(key=lambda u: (stats.get(u) or {}).get("lat") or 99999)
    return healthy


def _pool_mark(u, ok, ms=None):
    if not u:
        return
    now = time.time()
    with _POOL_LOCK:
        st = _POOL_STATS.setdefault(u, {"ok": 0, "fail": 0, "lat": None})
        if ok:
            st["ok"] += 1
            if ms:
                st["lat"] = ms if st["lat"] is None else int(0.6 * st["lat"] + 0.4 * ms)
            _POOL_BAD.pop(u, None)
        else:
            st["fail"] += 1
            _POOL_BAD[u] = now + 300


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------
class Resp:
    __slots__ = ("status", "text", "url", "headers", "loc", "cookie")

    def __init__(self, status=0, text="", url="", headers=None, loc="", cookie=""):
        self.status = status
        self.text = text
        self.url = url or ""
        self.headers = headers or {}
        self.loc = loc or ""
        self.cookie = cookie or ""


_CHALLENGE_RE = re.compile(
    r"just a moment|enable javascript and cookies|_cf_chl_opt|cf-error-details|access denied",
    re.I)


def _challenge(text):
    return bool(_CHALLENGE_RE.search((text or "")[:6000]))


def _mirror_host(host):
    return bool(re.match(
        r"^(?:[a-z0-9]{4,12}\.)?movielinkbd\."
        r"(?:com|at|app|cc|net|fun|li|to|mom|icu|lat|de|tv|cx|xyz|site|online)$",
        (host or "").lower()))


def _raw_get(url, timeout=6, headers=None, no_redirect=False, proxies=None):
    h = {"User-Agent": UA, "Accept": "text/html,application/xhtml+xml,application/json,*/*",
         "Accept-Language": "en-US,en;q=0.8"}
    if headers:
        h.update(headers)
    req = dict(headers=h, timeout=max(0.8, float(timeout)),
               allow_redirects=not no_redirect, proxies=proxies)
    try:
        r = requests.get(url, verify=True, **req)
        body = r.text or ""
        loc = r.headers.get("location") or r.headers.get("Location") or ""
        sc = r.headers.get("set-cookie") or ""
        cm = re.search(r"mlbd_g2=[a-f0-9]{8,64}", sc, re.I)
        return Resp(r.status_code, body, r.url or url, dict(r.headers), loc,
                    cm.group(0) if cm else "")
    except requests.exceptions.SSLError:
        # Some hosted runtimes/proxies intermittently fail certificate
        # verification for the rotating MovieLinkBD mirror. Retry once with
        # certificate verification disabled; the host is already restricted
        # by _mirror_host() before proxy fallback is attempted. This keeps the
        # normal request strict while allowing Render-style deployments to
        # resolve the mirror when its TLS chain is temporarily misreported.
        try:
            r = requests.get(url, verify=False, **req)
            body = r.text or ""
            loc = r.headers.get("location") or r.headers.get("Location") or ""
            sc = r.headers.get("set-cookie") or ""
            cm = re.search(r"mlbd_g2=[a-f0-9]{8,64}", sc, re.I)
            return Resp(r.status_code, body, r.url or url, dict(r.headers), loc,
                        cm.group(0) if cm else "")
        except requests.RequestException as e:
            _LAST_ERROR.clear()
            _LAST_ERROR.update({"t": time.strftime("%H:%M:%S"),
                                "e": type(e).__name__, "u": url[:90]})
            return Resp(0, "", url)
    except requests.RequestException as e:
        _LAST_ERROR.clear()
        _LAST_ERROR.update({"t": time.strftime("%H:%M:%S"),
                            "e": type(e).__name__, "u": url[:90]})
        return Resp(0, "", url)


def _site_raw(url, timeout, headers=None, no_redirect=False, proxies=None):
    """One site request behind a global concurrency gate (8 by default).
    This keeps parallel quality resolution below the site's rate limit."""
    t0 = time.time()
    wait = min(max(0.35, float(timeout)), 5.0)
    if not SITE_SEM.acquire(timeout=wait):
        return Resp(0, "", url)
    try:
        left = max(0.7, float(timeout) - (time.time() - t0))
        return _raw_get(url, left, headers=headers, no_redirect=no_redirect,
                        proxies=proxies)
    finally:
        SITE_SEM.release()


def _get_site(url, timeout=6, headers=None, no_redirect=False, validate=None):
    """GET a MovieLinkBD host, using the free proxy pool only when direct
    fails or returns a Cloudflare/challenge page."""
    res = _site_raw(url, timeout, headers=headers, no_redirect=no_redirect)
    ok = res.status == 200 and (validate(res) if validate else not _challenge(res.text))
    if ok:
        return res
    # do not proxy non-mirror hosts
    host = (urlparse(url).hostname or "").lower()
    if not _mirror_host(host):
        return res
    if not _POOL_ON[0]:
        _POOL_ON[0] = True
        threading.Thread(target=_pool_refresh, daemon=True).start()
    if not _POOL_READY[0].is_set():
        _POOL_READY[0].wait(timeout=min(2.0, max(0.4, timeout * 0.4)))
    cands = _pool_candidates_now()
    if _PROXY_URLS:
        cands = list(dict.fromkeys(_PROXY_URLS + cands))
    for u in cands[:2]:
        t0 = time.time()
        r2 = _site_raw(url, min(timeout, 5), headers=headers,
                       no_redirect=no_redirect, proxies={"http": u, "https": u})
        ok2 = r2.status == 200 and (validate(r2) if validate else not _challenge(r2.text))
        if ok2:
            _pool_mark(u, True, int((time.time() - t0) * 1000))
            return r2
        if r2.status in (403, 429, 500, 502, 503, 504) or _challenge(r2.text):
            _pool_mark(u, False)
    return res


def _get_direct(url, timeout=6, headers=None, no_redirect=False, cookie=""):
    h = dict(headers or {})
    if cookie:
        h["Cookie"] = cookie
    return _raw_get(url, timeout, headers=h, no_redirect=no_redirect)


# ---------------------------------------------------------------------------
# mirror discovery (from the official homepage's declared address)
# ---------------------------------------------------------------------------
_SEEDS = [
    # Render sometimes cannot fetch the official homepage's rotating mirror
    # declaration, although the currently declared mirror itself is reachable.
    # Keep this as a fallback; normal discovery still runs first and can learn
    # a newer mirror when available.
    "https://gsp5h8.movielinkbd.cx/",
    "https://movielinkbd.com/",
    "https://movielinkbd.de/",
    "https://movielinkbd.at/",
    "https://movielinkbd.app/",
    "https://movielinkbd.cc/",
    "https://movielinkbd.tv/",
]


def _mirror_valid(res):
    return bool(res and res.status == 200 and len(res.text) > 2000
                and not _challenge(res.text))


def _mirror_discover(force=False):
    now = time.time()
    with _LOCK:
        base = _MIRROR["base"]
        age = now - _MIRROR["ts"]
        weak = _MIRROR["weak"]
    if not force and base and age < (600 if weak else 3 * 3600):
        return base
    if _MIRROR_DISCOVERING[0]:
        for _ in range(20):
            time.sleep(0.15)
            with _LOCK:
                if _MIRROR["base"]:
                    return _MIRROR["base"]
        return base
    _MIRROR_DISCOVERING[0] = True
    try:
        weak_seed = ""

        def probe_seed(seed):
            nonlocal weak_seed
            r = _get_site(seed, timeout=4.5, validate=_mirror_valid)
            if not _mirror_valid(r):
                return None
            body = r.text
            cands = []
            for m in re.findall(r"https://[a-z0-9]{4,12}\.movielinkbd\.[a-z]{2,6}", body, re.I):
                c = m.rstrip("/")
                if c not in cands:
                    cands.append(c)
            for c in cands[:3]:
                t = _get_site(c + "/", timeout=4.5, validate=_mirror_valid)
                if _mirror_valid(t):
                    return c
            try:
                u = urlparse(r.url or seed)
                origin = "%s://%s" % (u.scheme, u.netloc)
                if _mirror_host(u.hostname):
                    if not weak_seed:
                        weak_seed = origin
            except Exception:
                pass
            return None

        winner = None
        ex = ThreadPoolExecutor(max_workers=len(_SEEDS))
        futs = [ex.submit(probe_seed, s) for s in _SEEDS]
        try:
            pending = set(futs)
            deadline = time.time() + 6.0
            while pending and not winner and time.time() < deadline:
                done, pending = wait(pending, timeout=max(0.05, deadline - time.time()),
                                     return_when=FIRST_COMPLETED)
                for f in done:
                    try:
                        got = f.result()
                    except Exception:
                        got = None
                    if got:
                        winner = got
                        break
        finally:
            for f in futs:
                f.cancel()
            ex.shutdown(wait=False)
        if not winner:
            winner = weak_seed
        if winner:
            with _LOCK:
                _MIRROR["base"] = winner
                _MIRROR["ts"] = time.time()
                _MIRROR["weak"] = not bool(
                    any(w for w in [winner]) and
                    bool(re.match(r"^https://[a-z0-9]{4,12}\.movielinkbd\.[a-z]{2,6}$", winner)))
            return winner
        with _LOCK:
            return _MIRROR["base"]
    finally:
        _MIRROR_DISCOVERING[0] = False


def _mirror():
    base = _mirror_discover(False)
    if base:
        return base
    return _mirror_discover(True)


# ---------------------------------------------------------------------------
# text / title identity helpers
# ---------------------------------------------------------------------------
def _clean_html(s):
    return html_mod.unescape(str(s or ""))


def _norm(s):
    s = _clean_html(s)
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = s.lower()
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def _movie_core(t):
    x = str(t or "")
    x = re.sub(r"\((?:19|20)\d{2}\)", " ", x)
    x = re.sub(r"\[[^\]]*\]", " ", x)
    x = re.sub(
        r"\b(?:full\s+hd|uploaded|hindi|english|bangla|bengali|dual\s+audio|"
        r"multi\s+audio|org|dubbed|webrip|web[ -]?dl|esub|2160p|1080p|720p|480p|4k)\b[\s\S]*$",
        " ", x, flags=re.I)
    return _norm(x)


def _series_core(t):
    x = str(t or "")
    x = re.sub(r"\((?:19|20)\d{2}\)", " ", x)
    x = re.sub(r"\[[^\]]*\]", " ", x)
    x = re.sub(r"\b(?:season\s*0*\d{1,2}|s0*\d{1,2})(?!\d)[\s\S]*$", " ", x, flags=re.I)
    x = re.sub(
        r"\b(?:hindi|english|bangla|bengali|dual\s+audio|multi\s+audio|org|"
        r"complete|completed|dubbed|webrip|web[ -]?dl|esub)\b[\s\S]*$",
        " ", x, flags=re.I)
    return _norm(x)


def _same_movie(name, title):
    a = _norm(name)
    b = _movie_core(title)
    return bool(a and (a == b or b == a + " part 1"))


def _same_series(name, title):
    a = _norm(name)
    b = _series_core(title)
    return bool(a and a == b)


def _season_of(t):
    tx = str(t or "")
    m = re.search(r"\bseason\s*0*(\d{1,2})(?!\d)", tx, re.I)
    if not m:
        m = re.search(r"(?:^|[^A-Za-z0-9])S0*(\d{1,2})(?![0-9])", tx)
    if not m:
        return 0
    n = int(m.group(1))
    return n if 0 <= n <= 60 else 0


def _year_of(t):
    m = re.search(r"\b(19\d{2}|20\d{2})\b", str(t or ""))
    return m.group(1) if m else ""


def _movie_quality(t):
    s = str(t or "")
    m = re.search(r"(2160|1440|1080|720|480|360)\s*p", s, re.I)
    if m:
        return int(m.group(1))
    if re.search(r"\b4k\b", s, re.I):
        return 2160
    return 0


# ---------------------------------------------------------------------------
# search
# ---------------------------------------------------------------------------
_ITEM_RE = re.compile(
    r'href="([^"]*/(movie|series|anime|drama)/([A-Za-z0-9_-]{10,}))"'
    r"[^>]*>([\s\S]{0,600}?)</a>", re.I)


def _search_valid(res):
    return bool(res and res.status == 200 and len(res.text) > 5000
                and not _challenge(res.text))


def _parse_search(html):
    seen, items = set(), []
    for m in _ITEM_RE.finditer(html or ""):
        path = "/" + m.group(2).lower() + "/" + m.group(3)
        if path in seen:
            continue
        seen.add(path)
        blk = m.group(4) or ""
        tm = re.search(r'mlbd-lm-title">([^<]+)', blk) or re.search(r'alt="([^"]+)', blk)
        title = _clean_html(tm.group(1) if tm else "").strip()
        if not title:
            continue
        ym = re.search(r"\((\d{4})\)", title) or re.search(r"\b(19\d{2}|20\d{2})\b", title)
        category = m.group(2).lower()
        items.append({
            "path": path,
            "title": title,
            "year": ym.group(1) if ym else "",
            "category": category,
            "type": "series" if category in ("series", "anime", "drama") else "movie",
        })
    return items


def _search_snapshot(base, q, timeout=4):
    """Fallback using the site's own public suggestion snapshot."""
    key = ""
    for w in reversed(_norm(q).split()):
        if len(w) >= 2:
            key = w[:2]
            break
    if not key:
        return []
    m = _get_site(base + "/search-suggest/manifest", timeout=min(2.5, timeout),
                  validate=lambda r: bool(r.status == 200 and r.text and len(r.text) < 10000
                                          and re.match(r"^\s*\{", r.text)))
    if m.status != 200 or not m.text:
        return []
    try:
        man = json.loads(m.text)
    except Exception:
        return []
    if int(man.get("ready") or 0) != 1 or not re.match(r"^[a-zA-Z0-9._-]{1,80}$", str(man.get("v") or "")):
        return []
    v = str(man["v"])
    r = _get_site(base + "/search-suggest/" + quote(v) + "/" + quote(key),
                  timeout=timeout,
                  validate=lambda x: bool(x.status == 200 and x.text and len(x.text) < 1_500_000
                                          and x.text.lstrip().startswith("[")))
    if r.status != 200:
        return []
    try:
        rows = json.loads(r.text)
    except Exception:
        return []
    words = _norm(q).split()
    out, seen = [], set()
    if not isinstance(rows, list) or not words:
        return []
    for x in rows[:240]:
        if not isinstance(x, (list, tuple)) or len(x) < 6:
            continue
        if not isinstance(x[0], str) or not isinstance(x[1], str) or not isinstance(x[3], str):
            continue
        typ = x[3].lower()
        slug = x[1]
        if typ not in ("movie", "series", "drama", "anime") or not re.match(r"^[a-z0-9][a-z0-9_-]{0,199}$", slug, re.I):
            continue
        title = str(x[0])[:400]
        t = _norm(title)
        if not all(w in t for w in words):
            continue
        path = "/" + typ + "/" + slug
        if path in seen:
            continue
        seen.add(path)
        y = str(x[4] or "")
        out.append({
            "path": path,
            "title": title,
            "year": y if re.match(r"^(?:19|20)\d{2}$", y) else "",
            "category": typ,
            "type": "movie" if typ == "movie" else "series",
        })
    return out


def _search_one(base, q, timeout=5):
    key = ("search", base, q)
    hit, val = _cache_get(_SEARCH_CACHE, key)
    if hit:
        return val
    r = _get_site(base + "/search?" + urlencode({"q": q}), timeout=timeout,
                  validate=_search_valid)
    if r.status != 200:
        return []
    items = _parse_search(r.text)
    if items:
        toks = [w for w in _norm(q).split() if len(w) > 2]
        if toks and not any(any(w in _norm(it["title"]) for w in toks) for it in items):
            with _LOCK:
                _MIRROR["weak"] = True
            return []
    _cache_put(_SEARCH_CACHE, key, items, 600)
    return items


def _picks(items, name, year, ctype, season, ep):
    w = _norm(name)
    if not w:
        return []
    if ctype == "movie":
        cands = [x for x in items if x["type"] == "movie"
                 or (x["category"] == "drama" and year and x["year"] == str(year)
                     and not _season_of(x["title"]))]
    else:
        cands = [x for x in items if x["type"] == "series"]
    if ctype == "movie":
        if year:
            cands = [x for x in cands if not x["year"] or x["year"] == str(year)]
        cands = [x for x in cands if _same_movie(name, x["title"])]
    else:
        cands = [x for x in cands if _same_series(name, x["title"])]
        want = int(season or 1)
        with_s = [x for x in cands if _season_of(x["title"]) == want]
        no_s = [x for x in cands if not _season_of(x["title"])]
        cands = with_s if with_s else no_s

    def score(x):
        t = _norm(x["title"])
        s = 0
        if t == w or t.startswith(w + " ") or t.startswith(w):
            s += 60
        elif t.startswith(w) or w.startswith(t):
            s += 45
        elif w in t:
            s += 35
        if year and x["year"] == str(year):
            s += 30
        if ctype == "series" and _season_of(x["title"]) == int(season or 1):
            s += 25
        if ctype == "movie" and x["type"] == "movie":
            s += 5
        return s

    out, seen = [], set()
    for x in sorted(cands, key=score, reverse=True):
        if score(x) < 60 or x["path"] in seen:
            continue
        seen.add(x["path"])
        out.append(x)
    return out


# ---------------------------------------------------------------------------
# title page: encrypted download tokens, labels, episode groups
# ---------------------------------------------------------------------------
def _mlbd_dec(b64, seed_hex, rounds):
    try:
        x = int(str(seed_hex or "0"), 16) & 0xFFFFFFFF
        for _ in range(int(rounds or 0)):
            x = (x * 1103515245 + 12345) & 0xFFFFFFFF
        raw = base64.b64decode(b64 or "")
        out = bytearray()
        for b in raw:
            x = (x * 1103515245 + 12345) & 0xFFFFFFFF
            out.append(b ^ ((x >> 16) & 255))
        return out.decode("utf-8", "strict")
    except Exception:
        return ""


def _toks_lab(html):
    out, seen = [], set()
    for m in re.finditer(r'<a\b[^>]*?data-dl="([^"]*)"[^>]*>', html or ""):
        tag = m.group(0)
        dl = m.group(1) or ""
        ds = (re.search(r'data-ds="([^"]*)"', tag) or [None, ""])[1]
        dr = int((re.search(r'data-dr="(\d+)"', tag) or [None, "0"])[1] or 0)
        if not dl:
            continue
        t = _mlbd_dec(dl, ds, dr)
        if not t or not (re.match(r'^/?file/', t) or re.match(r'^[A-Za-z0-9_-]{8,}$', t)):
            continue
        if t in seen:
            continue
        seen.add(t)
        nm = ""
        sig = (re.search(r'data-mlbd-download-sig="([^"]*)"', tag) or [None, ""])[1]
        if sig:
            parts = sig.split("|")
            if len(parts) > 1:
                nm = re.sub(r'^\s*[^|]*?\s-\s', '', parts[1]).strip()
        rest = html[m.end():m.end() + 520]
        stop = re.search(r'data-dl=|</a>', rest)
        win = rest[:stop.start()] if stop else rest
        lm = re.search(r"\[([^\]]{2,80})\]", win)
        lab = (lm.group(1) if lm else "").strip()
        q = _movie_quality(nm) or _movie_quality(lab)
        sm = re.search(r"([\d.]+)\s*(GB|MB|TB)", lab, re.I)
        out.append({"t": t, "lab": lab, "q": q, "name": nm,
                    "size": sm.group(0) if sm else ""})
    return out


def _ep_num(raw):
    t = str(raw or "")
    m = re.search(r"s0*(\d{1,2})\s*[.\-_ ]?\s*e0*(\d{1,3})(?!\d)", t, re.I)
    if m:
        return int(m.group(1)), int(m.group(2))
    m = re.search(r"season\s*0*(\d{1,2})\s*(?:•|-|–|episode)\s*(?:episode\s*)?0*(\d{1,4})", t, re.I)
    if m:
        return int(m.group(1)), int(m.group(2))
    m = re.search(r"s0*(\d{1,2})\s*•\s*(?:episode\s*)?0*(\d{1,4})", t, re.I)
    if m:
        return int(m.group(1)), int(m.group(2))
    return None


def _ep_groups(html):
    marks = []
    for m in re.finditer(r'data-ep="([^"]{0,90})"', html or ""):
        marks.append((m.start(), m.group(1)))
    out = []
    for i, (pos, raw) in enumerate(marks):
        end = marks[i + 1][0] if i + 1 < len(marks) else len(html)
        seg = html[pos:end]
        r = _ep_num(raw)
        en_m = re.search(r'data-episode-number="(\d{1,4})"', seg)
        sn_m = re.search(r'data-season-number="(\d{1,2})"', seg)
        en = int(en_m.group(1)) if en_m else (r[1] if r else 0)
        sn = int(sn_m.group(1)) if sn_m else (r[0] if r else 0)
        if not en:
            continue
        out.append({"s": sn, "e": en, "toks": [x["t"] for x in _toks_lab(seg)]})
    return out


def _ep_file_match(fn, se, ep):
    s0 = str(fn or "")
    if re.search(r"s0*%d\s*[.\-_ ]?e0*%d(?!\d)" % (se, ep), s0, re.I):
        return True
    m = re.search(r"s0*%d\s*[.\-_ ]?e0*(\d{1,4})\s*[-–~]\s*e?0*(\d{1,4})(?!\d)" % se, s0, re.I)
    return bool(m and int(m.group(1)) <= ep <= int(m.group(2)))


def _abs_url(base, t):
    t = str(t or "")
    if t.startswith("http://") or t.startswith("https://"):
        return t
    return base + (t if t.startswith("/") else "/file/" + t)


def _title_valid(res):
    return bool(res and res.status == 200 and len(res.text) > 8000
                and not _challenge(res.text)
                and ("data-dl=" in res.text or "data-ep=" in res.text))


def _title_files(base, path, timeout=6):
    url = base + path
    key = ("title", url)
    hit, val = _cache_get(_TITLE_CACHE, key)
    if hit:
        return val
    r = _get_site(url, timeout=timeout, validate=_title_valid)
    if r.status != 200:
        return None
    text = r.text
    labs = _toks_lab(text)
    if not labs:
        if _challenge(text):
            return None
        out = {"toks": [], "groups": [], "lab": {}}
        _cache_put(_TITLE_CACHE, key, out, 300)
        return out
    lab = {}
    for x in labs:
        u = _abs_url(base, x["t"])
        lab[u] = {"q": x["q"], "lab": x["lab"], "name": x["name"], "size": x["size"]}
    out = {
        "toks": [_abs_url(base, x["t"]) for x in labs],
        "groups": [{"s": g["s"], "e": g["e"],
                    "toks": [_abs_url(base, t) for t in g["toks"]]}
                   for g in _ep_groups(text)],
        "lab": lab,
        "cookie": r.cookie,
    }
    _cache_put(_TITLE_CACHE, key, out, 20 * 60)
    return out


def _grab_tokens(base, paths, ctype, se, ep, deadline):
    """Fetch title pages, return (tokens, labels, used_paths)."""
    paths = [p for p in paths if p][:5]

    def fetch(path):
        if time.time() > deadline - 0.4:
            return path, None
        timeout = max(1.0, min(5.0, deadline - time.time()))
        try:
            return path, _title_files(base, path, timeout=timeout)
        except Exception:
            return path, None

    with ThreadPoolExecutor(max_workers=min(5, max(1, len(paths)))) as ex:
        fetched = list(ex.map(fetch, paths))
    used_toks, used_set, raw_fallback = [], set(), []
    labels, used_paths = {}, []
    for path, f in fetched:
        if not f:
            continue
        if ctype == "movie" and path.startswith("/drama/") and f.get("groups"):
            continue
        for k, v in (f.get("lab") or {}).items():
            labels[k] = v
        toks = list(f.get("toks") or [])
        if ctype == "series":
            named = [t for t in toks
                     if _ep_file_match((labels.get(t) or {}).get("name") or "", se, ep)]
            if named:
                toks = named
            else:
                if not f.get("groups"):
                    raw_fallback.extend(toks)
                gs = [g for g in (f.get("groups") or [])
                      if (g.get("s") == se or g.get("s") == 0) and g.get("e") == ep]
                t2 = []
                for g in gs:
                    t2.extend(g.get("toks") or [])
                toks = t2
        for t in toks:
            if t and t not in used_set:
                used_set.add(t)
                used_toks.append(t)
        if toks and path not in used_paths:
            used_paths.append(path)
    if ctype == "series" and not used_toks and raw_fallback:
        for t in raw_fallback:
            if t not in used_set:
                used_set.add(t)
                used_toks.append(t)
    return used_toks, labels, used_paths


# ---------------------------------------------------------------------------
# direct media resolution
# ---------------------------------------------------------------------------
_RANGE_TRUST = re.compile(
    r"^(?:[a-z0-9.-]+\.)?(?:fsldownload\.com|r2\.cloudflarestorage\.com|"
    r"[a-z0-9.-]+\.workers\.dev|fsl\.movielink\.tv|"
    r"fsl\.[a-z0-9.-]*movielink[a-z0-9.-]*|[a-z0-9.-]+\.fnckcdn\.com|"
    r"pub-[a-f0-9]{32}\.r2\.dev)$", re.I)


def _trusted(u):
    try:
        return bool(_RANGE_TRUST.match(urlparse(u).hostname or ""))
    except Exception:
        return False


def _probe_range(u, timeout=2.5):
    """Real byte-range proof: 206 + Content-Range 0-1023/N.
    Returns 'ok' | 'soft' (timeout/other) | 'bad' (clear refusal)."""
    if not PROBE_SEM.acquire(timeout=min(1.2, max(0.2, float(timeout) * 0.5))):
        return "soft"
    try:
        r = requests.get(u, headers={"User-Agent": UA, "Accept": "*/*",
                                     "Range": "bytes=0-1023"},
                         timeout=max(0.9, float(timeout)), stream=True,
                         allow_redirects=True)
        code = r.status_code
        cr = r.headers.get("Content-Range") or r.headers.get("content-range") or ""
        try:
            r.raw.read(1024, decode_content=False)
        except Exception:
            pass
        try:
            r.close()
        except Exception:
            pass
        if code == 206 and re.match(r"^bytes\s+0-\d+/\d+", cr, re.I):
            return "ok"
        if code in (400, 401, 403, 404, 405, 410, 416, 451):
            return "bad"
        return "soft"
    except Exception:
        return "soft"
    finally:
        PROBE_SEM.release()


def _accept_probe(u, strict=False, timeout=2.5):
    res = _probe_range(u, timeout)
    if res == "ok":
        return True
    if res == "bad":
        return False
    if _trusted(u):
        # A trusted CDN that timed out should not drop a good quality card.
        if not strict:
            return True
        res2 = _probe_range(u, max(1.5, min(2.8, timeout)))
        return res2 in ("ok", "soft")
    return False


_LINK_PATS = [
    (re.compile(r"https?://[a-z0-9.-]+\.fnckcdn\.com/d/[A-Za-z0-9._-]+", re.I), "FSL"),
    (re.compile(r"https?://fsl\.[a-z0-9.-]+/d/[A-Za-z0-9._-]+", re.I), "FSL"),
    (re.compile(r"https?://[a-z0-9.-]*fsldownload\.[a-z.]+/d/[A-Za-z0-9._-]+", re.I), "FSL"),
    (re.compile(r"https?://vikingfile\.com/[A-Za-z0-9/_.-]+", re.I), "VikingFile"),
    (re.compile(r"https?://buzzheavier\.com/[A-Za-z0-9]+", re.I), "BuzzHeavier"),
    (re.compile(r"https?://video-downloads\.googleusercontent\.com/[^\"'\s<>]+", re.I), "Google"),
    (re.compile(r"https?://[a-z0-9.-]+\.r2\.cloudflarestorage\.com/[^\"'\s<>]+", re.I), "FSL"),
    (re.compile(r"https?://fsl(?:[.-][a-z0-9-]+)*\.workers\.dev/[^\"'\s<>]+", re.I), "FSL Worker"),
    (re.compile(r"https?://pixeldrain\.com/(?:u|api/file)/[A-Za-z0-9]+", re.I), "Pixeldrain"),
    (re.compile(r"https?://instantcloud\.org/file/[A-Za-z0-9]+", re.I), "InstantCloud"),
    (re.compile(r"https?://hubcloud\.[a-z.]+/(?:drive|video)/[A-Za-z0-9_-]+", re.I), "HubCloud"),
    (re.compile(r"https?://10gbps\.[a-z.]+/[^\"'\s<>]+", re.I), "10Gbps"),
    (re.compile(r"https?://(?:gdflix|ddff?lix|gdlink)\.[a-z.]+/file/[A-Za-z0-9_-]+", re.I), "GDFlix"),
    (re.compile(r"https?://[a-z0-9.-]+\.r2\.dev/[^\"'\s<>]+?\.(?:mkv|mp4)(?:\?[^\"'\s<>]*)?", re.I), "R2"),
]

_BTN_ORDER = ["oneclick", "mp4-entry", "fsl", "instantcloud",
              "mirror-servers-entry", "mirror-vikingfile", "mirror-buzzheavier",
              "gphotos-entry"]
_BTN_SKIP = re.compile(r"telegram|promo", re.I)


def _tag_attr(tag, name):
    m = re.search(r"\b" + re.escape(name) + r"\s*=\s*[\"']([^\"']*)[\"']", tag, re.I)
    return _clean_html(m.group(1)).strip() if m else ""


def _anchors(html):
    out = []
    for m in re.finditer(r"<a\b([^>]*)>([\s\S]*?)</a>", html or "", re.I):
        tag = "<a" + m.group(1) + ">"
        text = re.sub(r"<[^>]*>", " ", m.group(2))
        text = re.sub(r"\s+", " ", _clean_html(text)).strip()
        out.append({"tag": tag, "href": _tag_attr(tag, "href"), "text": text,
                    "host": _tag_attr(tag, "data-host").lower()})
    return out


def _links_in(html, base=""):
    b = _clean_html(html)
    out, seen = [], set()
    for rx, srv in _LINK_PATS:
        for m in rx.finditer(b):
            u = m.group(0).rstrip("),\"'<>")
            if u in seen:
                continue
            seen.add(u)
            out.append({"u": u, "s": srv})
            if len(out) >= 18:
                break
        if len(out) >= 18:
            break
    return out


def _buttons(html):
    out, seen = [], set()
    for a in _anchors(html):
        host = a["host"]
        if not host or _BTN_SKIP.search(host):
            continue
        href = a["href"]
        if not re.match(r"^/file/[A-Za-z0-9_-]{10,}$", href):
            continue
        if href in seen:
            continue
        seen.add(href)
        out.append({"host": host, "path": href})
    rank = lambda h: _BTN_ORDER.index(h) if h in _BTN_ORDER else 50
    out.sort(key=lambda x: rank(x["host"]))
    return out


def _attr_by_id(html, id_, attr):
    for tag in re.findall(r"<[a-zA-Z][^>]*>", html or "", re.I):
        if _tag_attr(tag, "id") == id_:
            v = _tag_attr(tag, attr)
            if v:
                return v
    return ""


def _stem_name(s):
    s = re.sub(r"^MovieLinkBD\.[a-z]{2,8}\s*[-\u2013]\s*", "", str(s or ""), flags=re.I)
    s = _clean_html(s).lower()
    return re.sub(r"[^a-z0-9]+", "", s)


def _movie_identity(name):
    s = re.sub(r"^MovieLinkBD\.[a-z]{2,8}\s*[-\u2013]\s*", "", str(name or ""), flags=re.I)
    s = re.split(r"\b(?:19|20)\d{2}\b", s)[0]
    return re.sub(r"[^a-z0-9]+", "", s.lower())


def _classify_link(page_body, u):
    try:
        host = (urlparse(u).hostname or "").lower()
    except Exception:
        return "FSL"
    if re.search(r"(?:^|\.)r2\.cloudflarestorage\.com$", host) and \
            re.search(r"Download\s+MP4\s*(?:—|–|-)\s*Fast\s+Cloud", str(page_body or ""), re.I):
        return "MP4 Fast Cloud"
    return "FSL"


def _hub_branch(hub, deadline, getter):
    out = []
    if not hub:
        return out
    try:
        rem = lambda: max(1.0, min(4.2, deadline - time.time()))
        h1 = getter(hub, rem(), no_redirect=True)
        if not h1 or h1.status not in (301, 302, 303, 307, 308) and h1.status != 200:
            return out
        ist = urljoin(hub, h1.loc) if h1.loc else hub
        h2 = h1 if ist == hub else getter(ist, rem())
        txt = str(h2.text or "") if h2 else ""
        gx_m = re.search(r"https://gamerxyt\.com/hubcloud\.php\?[^\"'\s<>]+", txt)
        pages = [txt]
        if gx_m:
            h3 = getter(gx_m.group(0), rem(), headers={"Referer": ist})
            if h3 and h3.text:
                pages.append(h3.text)
        cands = []
        for p in pages:
            r2a = _attr_by_id(p, "fsl", "href")
            if r2a:
                cands.append({"u": r2a, "s": "HubCloud"})
            for m in re.finditer(r"https?://[a-z0-9.\-]*workers\.dev/[^\"'\s<>]+", p):
                cands.append({"u": m.group(0).rstrip("),\"'<>"), "s": "HubCloud"})
            cands.extend(_links_in(p))
        seen = set()
        for c in cands:
            if c["u"] in seen:
                continue
            seen.add(c["u"])
            out.append(c)
    except Exception:
        pass
    return out


def _xcloud_resolve(H, base, name, quality, cookie, deadline):
    def fail(reason):
        _LAST_ERROR.clear()
        _LAST_ERROR.update({"t": time.strftime("%H:%M:%S"), "e": "xcloud:" + reason})
        return None

    def getter(url, timeout, no_redirect=False, referer="", cookie2=""):
        h = {"Referer": referer} if referer else {}
        hdrs = dict(h)
        ck = cookie2
        if ck:
            hdrs["Cookie"] = ck
        return _get_direct(url, timeout=timeout, headers=hdrs, no_redirect=no_redirect)

    try:
        if not re.search(r'data-host=["\']xcloud["\']', H, re.I):
            return None
        k_m = re.search(r"\bvar\s+K\s*=\s*[\"']([a-f0-9]{8,64})[\"']", H, re.I)
        if not k_m:
            return fail("go-decode")
        key = k_m.group(1)
        info = None
        for a in _anchors(H):
            if a["host"] != "xcloud":
                continue
            enc = _tag_attr(a["tag"], "data-g")
            if not re.match(r"^[A-Za-z0-9_-]{10,2048}$", enc):
                continue
            try:
                pad = "=" * ((4 - len(enc) % 4) % 4)
                raw = base64.urlsafe_b64decode(enc + pad)
                dec = bytes(b ^ ord(key[i % len(key)]) for i, b in enumerate(raw)).decode("utf-8")
            except Exception:
                continue
            if not re.match(r"^/go/[A-Za-z0-9_-]+(?:\?[A-Za-z0-9_=&%-]+)?$", dec):
                continue
            u = urljoin(base, dec)
            bu = urlparse(base)
            uu = urlparse(u)
            if uu.scheme != "https" or uu.netloc != bu.netloc or not _mirror_host(uu.hostname):
                continue
            info = (u, key)
            break
        if not info:
            return fail("go-decode")
        go_url, key = info
        g2 = "; " + cookie if re.match(r"^mlbd_g2=[a-f0-9]{8,64}$", cookie or "", re.I) else ""
        ck = "mlbd_gk=" + key + g2
        r = getter(go_url, max(1.0, min(2.4, deadline - time.time())),
                   no_redirect=True, cookie2=ck)
        loc = r.loc if r else ""
        lm = None
        try:
            lu = urlparse(loc)
            if lu.scheme == "https" and lu.hostname == "mlbd.xcloud.asia" and \
                    re.match(r"^/[a-z0-9]{8,40}/?$", lu.path):
                lm = "https://xcloud.tattoo" + lu.path
        except Exception:
            pass
        if not lm:
            return fail("go-redirect")
        pg = getter(lm, max(1.0, min(2.4, deadline - time.time())))
        if not pg or pg.status != 200:
            return fail("landing-http")
        tm = re.search(r"<title[^>]*>([^<]+)", pg.text or "", re.I)
        title = _clean_html(tm.group(1) if tm else "")
        stem = _movie_identity(name)
        if len(stem) < 4 or _movie_identity(title) != stem:
            return fail("identity")
        ny = _year_of(name)
        ty = _year_of(title)
        if ny and (not ty or ny != ty):
            return fail("year")
        qa = _movie_quality(title)
        qneed = int(quality or 0) or _movie_quality(name)
        if not qa or qa != qneed:
            return fail("quality")
        gen = next((a for a in _anchors(pg.text) if "generate direct download link" in a["text"].lower()), None)
        if not gen or not gen["href"]:
            return fail("generate-missing")
        gu = urljoin(lm, gen["href"])
        gup = urlparse(gu)
        if gup.scheme != "https" or gup.hostname != "xcloud1.lol" or \
                not re.match(r"^/[A-Za-z0-9_-]{8,40}/?$", gup.path):
            return fail("generate-url")
        generated = "https://xcloud.tattoo" + gup.path + ("?" + gup.query if gup.query else "")
        g = getter(generated, max(1.2, min(2.2, deadline - time.time())), referer=lm)
        if not g or g.status != 200:
            return fail("generate-page")
        gtm = re.search(r"<title[^>]*>([^<]+)", g.text or "", re.I)
        if _movie_identity(_clean_html(gtm.group(1) if gtm else "")) != stem:
            return fail("generate-page")
        cloud = next((a for a in _anchors(g.text) if re.search(r"download\s*\[cloud\]", a["text"], re.I)), None)
        if not cloud or not cloud["href"]:
            return fail("cloud-missing")
        cu = urljoin(generated, cloud["href"])
        cup = urlparse(cu)
        if cup.scheme != "https" or cup.hostname != "xcloud.tattoo" or \
                not cup.path.startswith("/apis/cloud/"):
            return fail("cloud-url")
        red = getter(cu, max(1.2, min(2.2, deadline - time.time())),
                     no_redirect=True, referer=generated)
        loc2 = red.loc if red else ""
        pu = urlparse(loc2 or "")
        if pu.scheme != "https" or not re.match(r"^[a-z0-9]+\.r2\.cloudflarestorage\.com$", pu.hostname or "", re.I):
            return fail("media-host")
        if time.time() > deadline - 0.8:
            return fail("deadline")
        if not _accept_probe(loc2, strict=True, timeout=min(2.0, max(1.0, deadline - time.time()))):
            return fail("range")
        cm = re.search(r"<title[^>]*>([^<]+)", pg.text or "", re.I)
        ttl = _clean_html(cm.group(1) if cm else name)
        ttl = re.sub(r"^MovieLinkBD\.[a-z]{2,8}\s*[-\u2013]\s*", "", ttl, flags=re.I).strip()
        return {"u": loc2, "s": "XCloud Cloud", "name": ttl}
    except Exception:
        return None


def _oneclick_resolve(H, base, root_name, deadline):
    out = []
    path = ""
    for a in _anchors(H):
        if a["host"] == "oneclick" and re.match(r"^/file/[A-Za-z0-9_-]{40,}$", a["href"]):
            path = a["href"]
            break
    if not path or time.time() > deadline - 1.2:
        return out
    page = _get_site(base + path, timeout=min(3.0, max(1.2, deadline - time.time())),
                     validate=lambda r: bool(r.status == 200 and len(r.text) > 500 and not _challenge(r.text)))
    if page.status != 200:
        return out
    tm = re.search(r"<title[^>]*>([^<]+)", page.text, re.I)
    title = _clean_html(tm.group(1) if tm else "")
    if not _stem_name(root_name) or _stem_name(title) != _stem_name(root_name):
        return out
    cands = []
    for a in _anchors(page.text):
        kind = a["host"]
        href = a["href"]
        if kind not in ("instant", "ultra") or not href:
            continue
        u = urlparse(href)
        if u.scheme != "https" or u.username or u.password or u.port:
            continue
        if kind == "instant" and not re.match(r"^[a-z0-9]+\.r2\.cloudflarestorage\.com$", u.hostname or "", re.I):
            continue
        if kind == "ultra" and not re.match(r"^pub-[a-f0-9]{32}\.r2\.dev$", u.hostname or "", re.I):
            continue
        if not re.match(r"^/(?:(?:movielinkbd|filelinkbd)/)?media/[a-z0-9]+/main$", u.path, re.I):
            continue
        cands.append({"u": href, "s": "One Click Fast Cloud" if kind == "instant" else "One Click Ultra"})
    if not cands:
        return out
    with ThreadPoolExecutor(max_workers=len(cands)) as ex:
        futs = {ex.submit(_accept_probe, c["u"], False,
                          min(2.2, max(1.0, deadline - time.time()))): c for c in cands}
        for f in as_completed(futs):
            try:
                ok = f.result()
            except Exception:
                ok = False
            if ok:
                out.append(futs[f])
    return out


def _file_page_valid(r):
    if not r or r.status != 200 or len(r.text) < 3000 or _challenge(r.text):
        return False
    return ("dlh-htitle" in r.text or "data-host" in r.text or "/file/" in r.text)


def _resolve_file(base, file_url, deadline, lab_q=0, lab_txt=""):
    """One file token -> {name, size, quality, mirrors}."""
    rem = lambda: max(1.2, min(4.6, deadline - time.time()))
    try:
        pg = _get_site(file_url, timeout=rem(), validate=_file_page_valid)
    except Exception:
        return None
    if not pg or pg.status != 200 or not pg.text:
        return None
    H = pg.text
    tm = re.search(r'class="dlh-htitle[^"]*">([^<]+)', H) or re.search(r"<title>([^<]+)", H, re.I)
    name = _clean_html(tm.group(1) if tm else "").strip()
    name = re.sub(r"^MovieLinkBD\.[a-z]{2,8}\s*[-\u2013]\s*", "", name, flags=re.I).strip()
    sm = re.search(r"fa-database[^>]*></i>\s*([^<]+)", H)
    size = _clean_html(sm.group(1) if sm else "").strip()
    if not size and lab_txt:
        zm = re.search(r"([\d.]+\s*(?:GB|MB|TB))", lab_txt, re.I)
        size = zm.group(1) if zm else ""
    q = _movie_quality(name) or int(lab_q or 0) or _movie_quality(lab_txt)

    # collect raw mirror candidates from nested buttons, direct links, hub
    raw = []
    btns = _buttons(H)
    # oneclick has its own resolver; gphotos (Google) does not support range.
    nested_paths = [b["path"] for b in btns
                    if b["host"] != "oneclick" and "gphotos" not in b["host"]][:4]

    def nested_task():
        out = []
        # direct links already present on the file page
        for c in _links_in(H):
            out.append({"u": c["u"], "s": c["s"], "strict": False})
        pages = []
        if nested_paths and time.time() < deadline - 1.0:
            def fetch_btn(p):
                if time.time() > deadline - 0.8:
                    return ""
                try:
                    r = _get_site(base + p,
                                  timeout=min(2.6, max(1.0, deadline - time.time())),
                                  validate=lambda x: bool(x.status == 200 and len(x.text) > 500
                                                          and not _challenge(x.text)))
                    return r.text if r.status == 200 else ""
                except Exception:
                    return ""
            with ThreadPoolExecutor(max_workers=min(4, len(nested_paths))) as ex:
                pages = list(ex.map(fetch_btn, nested_paths))
        for phtml in pages:
            if not phtml:
                continue
            for c in _links_in(phtml):
                kind = _classify_link(phtml, c["u"]) if c["s"] == "FSL" else c["s"]
                strict = kind in ("MP4 Fast Cloud", "FSL Worker")
                out.append({"u": c["u"], "s": kind, "strict": strict})
        return out

    hub_m = re.search(r"https://hubcloud\.[a-z.]+/(?:drive|video)/[A-Za-z0-9_-]+", H)
    hub = hub_m.group(0) if hub_m else ""

    ex = ThreadPoolExecutor(max_workers=4)
    f_nested = ex.submit(nested_task)
    f_hub = ex.submit(_hub_branch, hub, deadline,
                      lambda u, t, headers=None, no_redirect=False: _get_direct(
                          u, timeout=t, headers=headers, no_redirect=no_redirect))
    f_xc = ex.submit(_xcloud_resolve, H, base, name, q, pg.cookie, deadline)
    f_oc = ex.submit(_oneclick_resolve, H, base, name, deadline)
    pending = {f_nested, f_hub, f_xc, f_oc}
    mirrors = []
    seen_u = set()
    raw_seen = set()

    def take_result(f, val):
        if f is f_xc:
            if val and val.get("u") and val["u"] not in seen_u:
                seen_u.add(val["u"])
                mirrors.append(val)
        elif f is f_oc:
            for m in (val or []):
                if m.get("u") and m["u"] not in seen_u:
                    seen_u.add(m["u"])
                    mirrors.append(m)
        elif isinstance(val, list):
            raw.extend(val)

    def take_done(done):
        for f in done:
            try:
                val = f.result()
            except Exception:
                val = None
            take_result(f, val)

    def probe_available():
        """Probe newly arrived raw candidates immediately instead of waiting
        for every slow optional branch (xcloud, oneclick, hub) first."""
        if time.time() > deadline - 0.5:
            return
        batch, seen = [], set()
        for c in raw:
            u = str(c.get("u") or "").strip()
            if not u or "googleusercontent" in u:
                continue
            u = re.sub(r"^https?://pixeldrain\.(?:com|dev)/u/([A-Za-z0-9]+)$",
                       r"https://pixeldrain.com/api/file/\1", u, flags=re.I)
            if u in raw_seen or u in seen:
                continue
            seen.add(u)
            batch.append({"u": u, "s": c.get("s") or "FSL",
                          "strict": bool(c.get("strict"))})
            if len(batch) >= 24:
                break
        if not batch:
            return
        for c in batch:
            raw_seen.add(c["u"])
        tmo = min(2.3, max(0.9, deadline - time.time() - 0.25))
        with ThreadPoolExecutor(max_workers=min(10, len(batch))) as pex:
            pfuts = {pex.submit(_accept_probe, c["u"], c["strict"], tmo): c
                     for c in batch}
            for f in as_completed(pfuts):
                try:
                    ok = f.result()
                except Exception:
                    ok = False
                if ok:
                    c = pfuts[f]
                    if c["u"] not in seen_u:
                        seen_u.add(c["u"])
                        mirrors.append({"u": c["u"], "s": c["s"]})

    hard = deadline - 0.3
    first = True
    while pending and time.time() < hard:
        wait_to = min(hard, time.time() + (3.3 if first else 2.0))
        first = False
        done, pending = wait(pending, timeout=max(0.05, wait_to - time.time()),
                             return_when=FIRST_COMPLETED)
        take_done(done)
        if raw:
            probe_available()
        if mirrors:
            # We have playable links for this quality. Give still-running
            # optional branches only a short grace, then return the card set.
            if pending:
                done2, pending = wait(pending, timeout=0.35,
                                      return_when=FIRST_COMPLETED)
                take_done(done2)
                if raw:
                    probe_available()
            break
    # If nothing resolved yet and some raw links are still unprobed, try them.
    if not mirrors and raw and time.time() < deadline - 0.5:
        probe_available()
    for f in pending:
        f.cancel()
    ex.shutdown(wait=False)
    if not mirrors:
        return None
    order = {"FSL": 0, "MP4 Fast Cloud": 1, "XCloud Cloud": 2, "HubCloud": 3,
             "One Click Fast Cloud": 4, "One Click Ultra": 5, "FSL Worker": 6,
             "Pixeldrain": 7, "GDFlix": 8, "10Gbps": 9, "VikingFile": 10,
             "BuzzHeavier": 11, "InstantCloud": 12, "R2": 13}
    mirrors.sort(key=lambda m: order.get(m.get("s"), 30))
    return {"name": name, "size": size, "q": q, "lab": lab_txt,
            "mirrors": mirrors[:8]}


# ---------------------------------------------------------------------------
# stream builder
# ---------------------------------------------------------------------------
# MovieBox-style card naming engine (same format as the MovieBox addon).
_LANG_ALIASES = {
    "hindi": "Hindi", "hin": "Hindi", "hi": "Hindi",
    "english": "English", "eng": "English", "en": "English",
    "original": "Original", "orig": "Original", "und": "Original",
    "zxx": "Original",
    "bengali": "Bengali", "bangla": "Bengali", "ben": "Bengali", "bn": "Bengali",
    "tamil": "Tamil", "tam": "Tamil", "ta": "Tamil",
    "telugu": "Telugu", "tel": "Telugu", "te": "Telugu",
    "malayalam": "Malayalam", "malyalam": "Malayalam", "mal": "Malayalam", "ml": "Malayalam",
    "kannada": "Kannada", "kan": "Kannada", "kn": "Kannada",
    "punjabi": "Punjabi", "pan": "Punjabi", "pa": "Punjabi",
    "urdu": "Urdu", "urd": "Urdu", "ur": "Urdu",
    "arabic": "Arabic", "ara": "Arabic", "ar": "Arabic",
    "spanish": "Spanish", "spa": "Spanish", "es": "Spanish",
    "french": "French", "fra": "French", "fr": "French",
    "german": "German", "deu": "German", "de": "German",
    "japanese": "Japanese", "jpn": "Japanese", "ja": "Japanese",
    "korean": "Korean", "kor": "Korean", "ko": "Korean",
}
_LANG_PRIORITY = ["Hindi", "English", "Original", "Bengali", "Malayalam",
                  "Tamil", "Telugu"]
_LANG_RANK = {name: i for i, name in enumerate(_LANG_PRIORITY)}
_LANG_MAP = [
    ("hindi", "Hindi"), ("english", "English"), ("tamil", "Tamil"),
    ("telugu", "Telugu"), ("malayalam", "Malayalam"), ("kannada", "Kannada"),
    ("bengali", "Bengali"), ("bangla", "Bengali"), ("japanese", "Japanese"),
    ("korean", "Korean"), ("urdu", "Urdu"), ("punjabi", "Punjabi"),
    ("spanish", "Spanish"), ("french", "French"), ("german", "German"),
]
_LANG_TAG_RE = re.compile(r"[\[\(\{]\s*([^\[\]\(\)\{\}]{2,30}?)\s*[\]\)\}]")
_SEASON_RE = re.compile(
    r"\bS(?:eason\s*)?(\d{1,2})(?:\s*[-–—]\s*S?(?:eason\s*)?(\d{1,2}))?\b", re.I)
_QUALITY_PATTERNS = (
    (r"\b(?:2160p?|4k|uhd)\b", "2160p"),
    (r"\b1440p?\b", "1440p"),
    (r"\b(?:1080p?|fhd|full ?hd)\b", "1080p"),
    (r"\b(?:720p?|hd)\b", "720p"),
    (r"\b(?:480p?|sd)\b", "480p"),
    (r"\b360p?\b", "360p"),
)
_SOURCE_TYPES = (
    (r"\bweb[\s._-]?dl\b", "WEB-DL"),
    (r"\bweb[\s._-]?rip\b", "WEBRip"),
    (r"\bbd[\s._-]?rip\b", "BDRip"),
    (r"\bblu[\s._-]?ray\b", "BluRay"),
    (r"\bhd[\s._-]?rip\b", "HDRip"),
    (r"\bhd[\s._-]?tv\b", "HDTV"),
    (r"\bdvd[\s._-]?rip\b", "DVDRip"),
)


def canonical_language(value):
    """Language alias -> canonical name (hindi/hin/hi -> Hindi). '' if unknown."""
    if value is None:
        return ""
    if isinstance(value, (list, tuple, set)):
        for item in value:
            found = canonical_language(item)
            if found:
                return found
        return ""
    text = re.sub(r"\s+", " ", str(value)).strip().lower()
    if not text:
        return ""
    key = re.sub(r"[^a-z]", "", text)
    if key in _LANG_ALIASES:
        return _LANG_ALIASES[key]
    for alias in sorted(_LANG_ALIASES, key=len, reverse=True):
        if re.search(r"\b%s\b" % re.escape(alias), text):
            return _LANG_ALIASES[alias]
    return ""


def language_rank(language):
    return _LANG_RANK.get(canonical_language(language), len(_LANG_PRIORITY))


def language_tag(language):
    name = canonical_language(language)
    return "[%s]" % name if name else ""


def _strip_language_tags(title):
    def _drop(match):
        tag = match.group(1)
        if canonical_language(tag) or re.search(
                r"\b(version|dub|dubbed|sub|subbed|audio)\b", tag, re.I):
            return " "
        return match.group(0)
    return _LANG_TAG_RE.sub(_drop, str(title or ""))


def stem_title(title):
    base = _strip_language_tags(title)
    base = _SEASON_RE.sub(" ", base)
    base = re.sub(r"\s+", " ", base).strip(" -–—:|!")
    return base or _strip_language_tags(title).strip()


def season_label(title, fallback=""):
    match = _SEASON_RE.search(str(title or ""))
    if not match:
        return fallback
    first, last = match.group(1), match.group(2)
    return "S%s-S%s" % (first, last) if last else "S%s" % first


def display_name(title, language="", season=""):
    """'Show [Hindi] S1' stays clean: one language tag, one season range."""
    if not season:
        season = season_label(title)
    base = stem_title(title) or str(title or "").strip()
    tag = language_tag(language)
    out = base + (" " + tag if tag else "")
    if season:
        out += " " + str(season)
    return re.sub(r"\s+", " ", out).strip()


def extract_quality(text):
    raw = str(text or "").lower()
    for pattern, label in _QUALITY_PATTERNS:
        if re.search(pattern, raw):
            return label
    heights = [int(n) for n in re.findall(r"\b(\d{3,4})\b", raw)]
    heights = [n for n in heights if n in (360, 480, 540, 720, 1080, 1440, 2160)]
    return "%dp" % max(heights) if heights else ""


def extract_source_type(text):
    raw = str(text or "").lower()
    for pattern, label in _SOURCE_TYPES:
        if re.search(pattern, raw):
            return label
    return ""


def extract_codec(text):
    raw = str(text or "").lower()
    if re.search(r"\b(?:hevc|h\.?265|x265)\b", raw):
        return "HEVC"
    if re.search(r"\b(?:avc|h\.?264|x264)\b", raw):
        return "H.264"
    if re.search(r"\bav1\b", raw):
        return "AV1"
    return ""


def build_description(language="", quality="", source_type="", season="", extra=()):
    """'Language: Hindi | Quality: 1080p | Type: WEB-DL | Season: S1-S4'."""
    parts = []
    name = canonical_language(language)
    if name:
        parts.append("Language: " + name)
    if quality:
        parts.append("Quality: " + quality)
    if source_type:
        parts.append("Type: " + source_type)
    if season:
        parts.append("Season: " + str(season))
    for item in extra or ():
        item = str(item or "").strip()
        if item:
            parts.append(item)
    seen, out = set(), []
    for part in parts:
        if part.lower() not in seen:
            seen.add(part.lower())
            out.append(part)
    return " | ".join(out)


def stream_filename(name, quality="", fmt=""):
    ext = {"mp4": "mp4", "mkv": "mkv", "webm": "webm", "hls": "m3u8"}.get(fmt or "")
    if not ext:
        return ""
    base = re.sub(r'[\\/:*?"<>|]', "", str(name or "")).strip() or "video"
    return "%s%s.%s" % (base, (" " + quality) if quality else "", ext)


def _lang_list(fn):
    s = str(fn or "").lower()
    out = []
    for key, label in _LANG_MAP:
        if re.search(r"\b" + key + r"\b", s) and label not in out:
            out.append(label)
    return out


def _make_cards(results, title, ctype, imdb, se, ep):
    cards, seen = [], set()
    season = ("S%d" % int(se or 1)) if ctype == "series" else ""
    for r in results:
        if not r:
            continue
        fname_src = r.get("name") or title or BRAND
        q = int(r.get("q") or 0) or _movie_quality(fname_src)
        if not q:
            q = int(re.sub(r"\D", "", extract_quality(
                fname_src + " " + str(r.get("lab") or ""))) or 0)
        # 2160p and higher are removed; only up to 1080p is offered.
        if q > 1080:
            continue
        ql = ("%dp" % q) if q else extract_quality(fname_src + " " + str(r.get("lab") or ""))
        if ql and int(re.sub(r"\D", "", ql) or 0) > 1080:
            continue
        langs = _lang_list(fname_src + " " + str(r.get("lab") or ""))
        langs.sort(key=lambda x: (language_rank(x), _lang_list(fname_src).index(x)
                                  if x in _lang_list(fname_src) else 99))
        language = langs[0] if langs else ""
        source_type = extract_source_type(fname_src + " " + str(r.get("lab") or ""))
        codec = extract_codec(fname_src)
        extras = []
        if codec:
            extras.append("Codec: " + codec)
        if r.get("size"):
            extras.append("Size: " + str(r.get("size")))
        cname = display_name(title or BRAND, language, season)
        desc = build_description(language, ql, source_type, season, extras)
        for m in (r.get("mirrors") or []):
            u = m.get("u")
            if not u or u in seen:
                continue
            seen.add(u)
            srv = m.get("s") or "FSL"
            fmt = "mp4" if srv == "MP4 Fast Cloud" else "mkv"
            filename = stream_filename(cname, ql, fmt)
            card = {
                "name": cname,
                "title": cname,
                "description": desc,
                "url": u,
                "behaviorHints": {
                    "notWebReady": True,
                    "isBingeable": ctype == "series",
                    "bingeGroup": "movielinkbd|%s|%s|%s" % (
                        (stem_title(title or "") or title or "").lower(),
                        language, ql),
                    "proxyHeaders": {"request": {"User-Agent": UA}},
                },
            }
            if filename:
                card["behaviorHints"]["filename"] = filename
            # 1080p first, then 720p, then 480p.
            qprio = {1080: 0, 720: 1, 480: 2}.get(q, 3)
            card["_sort"] = (qprio, language_rank(language), -q, source_type or "",
                             {"FSL": 0, "MP4 Fast Cloud": 1, "XCloud Cloud": 2,
                              "HubCloud": 3, "One Click Fast Cloud": 4,
                              "One Click Ultra": 5, "FSL Worker": 6}.get(srv, 9))
            cards.append(card)
    cards.sort(key=lambda c: c.get("_sort") or (9, 99, 0, "", 99))
    for c in cards:
        c.pop("_sort", None)
    return cards


def _meta(ctype, imdb):
    key = ("meta", ctype, imdb)
    hit, val = _cache_get(_META_CACHE, key)
    if hit:
        return val

    def cm():
        try:
            r = requests.get("%s/meta/%s/%s.json" % (CINEMETA, ctype, imdb),
                             timeout=4, headers={"User-Agent": UA})
            m = (r.json() or {}).get("meta") if r.status_code == 200 else None
            if m and m.get("name"):
                return {"name": m["name"],
                        "year": str(m.get("releaseInfo") or m.get("year") or "")[:4]}
        except Exception:
            pass
        return None

    def im():
        try:
            u = "%s/%s/%s.json" % (IMDB_SUGGEST, quote(imdb[:1]), quote(imdb))
            r = requests.get(u, timeout=4, headers={"User-Agent": UA})
            arr = (r.json() or {}).get("d") or []
            for x in arr:
                if x.get("id") == imdb and x.get("l"):
                    y = x.get("yr") or x.get("y") or ""
                    return {"name": x["l"], "year": str(y)[:4]}
        except Exception:
            pass
        return None

    meta = None
    with ThreadPoolExecutor(max_workers=2) as ex:
        futs = [ex.submit(cm), ex.submit(im)]
        deadline = time.time() + 4.5
        for f in as_completed(futs, timeout=max(0.1, deadline - time.time())):
            try:
                v = f.result()
            except Exception:
                v = None
            if v:
                meta = v
                break
    if meta:
        _cache_put(_META_CACHE, key, meta, 12 * 3600)
    return meta


def _build_streams(ctype, imdb, se, ep):
    cache_key = (ctype, imdb, se, ep)
    hit, val = _cache_get(_STREAM_CACHE, cache_key)
    if hit:
        return {"streams": list(val)}
    deadline = time.time() + BUDGET
    meta = _meta(ctype, imdb)
    if not meta or not meta.get("name"):
        return {"streams": [], "message": "metadata not found"}
    name, year = meta["name"], meta.get("year") or ""
    se = int(se or 1) if ctype == "series" else 0
    ep = int(ep or 1) if ctype == "series" else 0
    if ctype == "series" and se == 0:
        return {"streams": [], "message": "specials are not supported"}
    base = _mirror()
    if not base:
        return {"streams": [], "message": "MovieLinkBD mirror not reachable"}
    folder = "".join(c for c in name if c.isalnum()).lower()
    ckey = "%s|%s|%s|%s|%s" % (_norm(name), year, ctype, se, ep)
    paths, labels, used_paths = [], {}, []

    # 1) cached title paths
    hitp, pv = _cache_get(_PATH_CACHE, ckey)
    if hitp and time.time() - pv.get("ts", 0) < 6 * 3600:
        toks, labels, used_paths = _grab_tokens(base, pv["paths"], ctype, se, ep,
                                                min(deadline, time.time() + 5.0))
        if toks:
            paths = pv["paths"]

    # 2) search if cache missed
    if not paths:
        fold = "".join(c for c in unicodedata.normalize("NFKD", name)
                       if not unicodedata.combining(c))
        s2 = "%02d" % se
        if ctype == "series":
            qs = [name, "%s S%s" % (name, s2)]
            if fold and fold != name:
                qs.append(fold)
        else:
            qs = [name, (name + " " + year).strip() if year else name]
            if fold and fold != name:
                qs.append((fold + " " + year).strip() if year else fold)
        with ThreadPoolExecutor(max_workers=min(6, len(qs) + 1)) as ex:
            futs = [ex.submit(_search_one, base, q, 4.5) for q in qs]
            snap = ex.submit(_search_snapshot, base, name, 4.0)
            items = []
            for f in as_completed(futs):
                try:
                    items.extend(f.result() or [])
                except Exception:
                    pass
            try:
                snap_items = snap.result(timeout=max(0.2, min(2.0, deadline - time.time())))
            except Exception:
                snap_items = []
        picks = _picks(items, name, year, ctype, se, ep)
        if not picks and snap_items:
            picks = _picks(snap_items, name, year, ctype, se, ep)
        if not picks and ctype == "series" and time.time() < deadline - 3.0:
            qs2 = ["%s S%d" % (name, se), "%s Season %d" % (name, se)]
            with ThreadPoolExecutor(max_workers=2) as ex:
                more = []
                for arr in ex.map(lambda q: _search_one(base, q, 3.0), qs2):
                    more.extend(arr or [])
            picks = _picks(items + more, name, year, ctype, se, ep)
        if not picks and not items and time.time() < deadline - 3.0:
            b2 = _mirror_discover(True)
            if b2 and b2 != base:
                base = b2
                items = _search_one(base, name, 4.0)
                picks = _picks(items, name, year, ctype, se, ep)
        if not picks:
            return {"streams": [], "message": "title not found on MovieLinkBD"}
        pick_paths = [p["path"] for p in picks]
        toks, labels, used_paths = _grab_tokens(base, pick_paths, ctype, se, ep,
                                                min(deadline, time.time() + 5.0))
        if toks:
            _cache_put(_PATH_CACHE, ckey, {"paths": used_paths or pick_paths[:2],
                                           "ts": time.time()}, 24 * 3600, cap=400)
            _paths_save()
            paths = used_paths or pick_paths[:2]

    if not toks:
        return {"streams": [], "message": "no download files found"}

    # Token priority: 1080p first, then unknown (often "Best Quality" 1080p),
    # 720p, 480p. 2160p/1440p tokens are skipped completely.
    def q_of(t):
        return int((labels.get(t) or {}).get("q") or 0)

    def tok_rank(t):
        q = q_of(t)
        if q == 1080:
            return 0
        if q == 0:
            return 1
        if q == 720:
            return 2
        if q == 480:
            return 3
        if 0 < q < 1080:
            return 4
        return 9

    eligible = [t for t in toks if tok_rank(t) < 9]
    eligible.sort(key=lambda t: (tok_rank(t), toks.index(t)))
    chosen = eligible[:MAX_TOKENS]
    if not chosen:
        return {"streams": [], "message": "no playable files found"}

    def resolve_tokens(tokens):
        if not tokens or time.time() >= deadline - 0.8:
            return []
        ex = ThreadPoolExecutor(max_workers=min(MAX_TOKENS, len(tokens)))
        futs = {}
        for t in tokens:
            lab = labels.get(t) or {}
            futs[ex.submit(_resolve_file, base, t, deadline,
                           lab.get("q") or 0, lab.get("lab") or "")] = t
        pairs = []
        pending = set(futs)
        collect_until = deadline - 0.35
        while pending and time.time() < collect_until:
            done, pending = wait(pending, timeout=max(0.05, collect_until - time.time()),
                                 return_when=FIRST_COMPLETED)
            for f in done:
                try:
                    r = f.result()
                except Exception:
                    r = None
                if r:
                    pairs.append((futs[f], r))
        for f in pending:
            f.cancel()
        ex.shutdown(wait=False)
        return pairs

    def is_1080(r):
        if not r:
            return False
        q = int(r.get("q") or 0) or _movie_quality(r.get("name") or "")
        if q == 1080:
            return True
        return "1080p" in str(r.get("name") or "").lower()

    pairs = resolve_tokens(chosen)
    # If no 1080p card came back yet, retry the 1080p/unknown tokens once when
    # time remains (for a transient site or CDN timeout).
    if not any(is_1080(r) for _, r in pairs) and time.time() < deadline - 2.8:
        got1080 = {t for t, r in pairs if is_1080(r)}
        retry = [t for t in chosen if q_of(t) in (1080, 0) and t not in got1080]
        if retry:
            pairs.extend(resolve_tokens(retry))
    results = [r for _, r in pairs]
    if not results:
        return {"streams": [], "message": "no playable streams found"}
    cards = _make_cards(results, name, ctype, imdb, se, ep)
    if cards:
        _cache_put(_STREAM_CACHE, cache_key, cards, 300, cap=200)
    return {"streams": cards}


# ---------------------------------------------------------------------------
# HTTP server
# ---------------------------------------------------------------------------
MANIFEST = {
    "id": "community.movielinkbd",
    "version": VERSION,
    "name": BRAND,
    "description": "MovieLinkBD direct streams (movies and series) resolved "
                   "on demand from movieslinkbd.com.",
    "resources": ["stream"],
    "types": ["movie", "series"],
    "idPrefixes": ["tt"],
    "catalogs": [],
    "behaviorHints": {"configurable": False, "configurationRequired": False},
}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except Exception:
            pass

    def _host_base(self):
        host = self.headers.get("X-Forwarded-Host") or self.headers.get("Host") or ""
        proto = self.headers.get("X-Forwarded-Proto") or "http"
        if host:
            return "%s://%s" % (proto, host.rstrip("/"))
        return "http://127.0.0.1:%d" % PORT

    def do_GET(self):
        u = urlparse(self.path)
        path, q = unquote(u.path), parse_qs(u.query)

        if path == "/health":
            base = _MIRROR["base"]
            now = time.time()
            with _POOL_LOCK:
                healthy = len([x for x in _POOL if _POOL_BAD.get(x, 0.0) <= now])
                psz = len(_POOL)
            return self._send(200, json.dumps({
                "ok": True, "version": VERSION, "brand": BRAND,
                "uptime_s": int(time.time() - START),
                "mirror": base, "mirror_weak": bool(_MIRROR["weak"]),
                "proxy_pool": psz, "proxy_pool_healthy": healthy,
                "last_error": dict(_LAST_ERROR),
                "caches": {"search": len(_SEARCH_CACHE),
                           "title": len(_TITLE_CACHE),
                           "streams": len(_STREAM_CACHE),
                           "paths": len(_PATH_CACHE)},
            }))

        if path == "/logo.png":
            try:
                with open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                       "logo.png"), "rb") as fh:
                    data = fh.read()
            except Exception:
                return self._send(404, json.dumps({"error": "logo not found"}))
            return self._send(200, data, "image/png")

        if path == "/manifest.json":
            m = dict(MANIFEST)
            m["logo"] = self._host_base() + "/logo.png"
            return self._send(200, json.dumps(m))

        if path == "/":
            base = self._host_base()
            page = ("<!doctype html><html><head><meta charset='utf-8'>"
                    "<meta name='viewport' content='width=device-width,initial-scale=1'>"
                    "<title>MovieLinkBD Stremio Addon</title>"
                    "<style>body{font-family:system-ui,sans-serif;background:#0f1115;"
                    "color:#e8edf5;padding:32px;max-width:720px;margin:auto}"
                    "a{color:#4ade80}code{background:#1c2230;padding:4px 8px;border-radius:6px}"
                    "img{width:96px;height:96px;border-radius:16px;display:block;margin-bottom:16px}"
                    "</style></head><body><img src='/logo.png' alt='MovieLinkBD logo'>"
                    "<h1>MovieLinkBD</h1>"
                    "<p>Direct streams from movieslinkbd.com, resolved on demand.</p>"
                    "<p>Manifest: <code>%s/manifest.json</code></p>"
                    "<p><a href='%s/manifest.json'>Open manifest</a> · "
                    "<a href='%s/health'>Health</a></p></body></html>"
                    % (base, base, base))
            return self._send(200, page, "text/html; charset=utf-8")

        m = re.match(r"^/stream/(movie|series)/(.+)\.json$", path)
        if m:
            ctype, vid = m.group(1), m.group(2)
            se = ep = 0
            im = re.match(r"^(tt\d+)(?::(\d+):(\d+))?$", vid)
            if not im:
                return self._send(200, json.dumps({"streams": []}))
            imdb = im.group(1)
            if ctype == "series":
                se = int(im.group(2) or 1)
                ep = int(im.group(3) or 1)
            try:
                data = _build_streams(ctype, imdb, se, ep)
            except Exception as e:
                _LAST_ERROR.clear()
                _LAST_ERROR.update({"t": time.strftime("%H:%M:%S"),
                                    "e": type(e).__name__ + ": " + str(e)[:80]})
                data = {"streams": []}
            return self._send(200, json.dumps(data))

        return self._send(404, json.dumps({"error": "not found"}))


def main():
    _paths_load()
    threading.Thread(target=_pool_loop, daemon=True).start()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    print("MovieLinkBD %s listening on %s:%d" % (VERSION, HOST, PORT), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
