#!/usr/bin/env python3
"""
Moka — moteur de recherche indépendant qui explore le web petit à petit.

  python moka.py crawl --file sites.txt --open-web --minutes 60   explorer
  python moka.py export _site                                     site statique (GitHub Pages)
  python moka.py serve                                            exporte puis ouvre http://127.0.0.1:8080
  python moka.py search "clé ssh"                                 chercher dans le terminal
  python moka.py stats

Python 3.9+ uniquement, aucune dépendance.
"""
import argparse, difflib, gzip, hashlib, ipaddress, json, math, mimetypes, os, re, shutil, sqlite3
import sys, tempfile, threading, time, unicodedata, zlib
from collections import defaultdict, deque, Counter
from concurrent.futures import ThreadPoolExecutor
from html.parser import HTMLParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import robotparser
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, parse_qsl, urlencode, urljoin, urlsplit, urlunsplit
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET

NAME = "Moka"
ROOT = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("MOKA_DB", os.path.join(ROOT, "moka.db"))
WEB_DIR = os.path.join(ROOT, "web")
UA = "MokaBot/1.0 (moteur de recherche indépendant)"
MAX_BYTES = 3_000_000
MAX_BODY = 30_000
PER_PAGE = 10

# ───────────────────────── Base ─────────────────────────
SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS pages(
  id INTEGER PRIMARY KEY, url TEXT UNIQUE, host TEXT, title TEXT, description TEXT, lang TEXT,
  hash TEXT, status INTEGER, fetched_at REAL, tlen REAL DEFAULT 0, rank REAL DEFAULT 1, inlinks INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS pages_host ON pages(host);
CREATE INDEX IF NOT EXISTS pages_hash ON pages(hash);
CREATE TABLE IF NOT EXISTS frontier(
  url TEXT PRIMARY KEY, host TEXT, depth INTEGER, prio INTEGER, state INTEGER DEFAULT 0, added REAL, info TEXT);
CREATE INDEX IF NOT EXISTS frontier_next ON frontier(state, prio);
CREATE INDEX IF NOT EXISTS frontier_host ON frontier(host);
CREATE TABLE IF NOT EXISTS links(src INTEGER, dst TEXT, dst_host TEXT, anchor TEXT);
CREATE INDEX IF NOT EXISTS links_src ON links(src);
CREATE INDEX IF NOT EXISTS links_dst ON links(dst);
CREATE TABLE IF NOT EXISTS hostrank(host TEXT PRIMARY KEY, rank REAL);
CREATE TABLE IF NOT EXISTS queries(q TEXT PRIMARY KEY, n INTEGER, last REAL);
CREATE TABLE IF NOT EXISTS runs(started REAL, minutes REAL, indexed INTEGER, errors INTEGER);
CREATE VIRTUAL TABLE IF NOT EXISTS fts USING fts5(
  title, headings, body, anchors, urlwords, tokenize="unicode61 remove_diacritics 2");
CREATE VIRTUAL TABLE IF NOT EXISTS vocab USING fts5vocab(fts, row);
"""
# frontier.state : 0 à visiter · 1 en cours · 2 indexée · 3 ignorée/erreur


def connect(path=DB_PATH):
    db = sqlite3.connect(path, check_same_thread=False, timeout=60)
    db.executescript(SCHEMA)
    db.create_function("ln", 1, lambda x: math.log(x) if x and x > 0 else 0.0, deterministic=True)
    db.execute("PRAGMA busy_timeout=60000")
    db.execute("PRAGMA synchronous=NORMAL")
    return db


# ───────────────────────── Texte (identique côté navigateur) ─────────────────────────
STOP = set(("a au aux avec ce ces cet cette d dans de des du elle elles en est et etre il ils je l la le les leur lui ma mais "
            "me mes mon n ne nos notre nous on ou par pas pour qu que qui s sa se ses son sont sur ta te tes ton tu un une vos "
            "votre vous y c j m t plus tres comme the of and to in is for on with an at by be it this that are was or as from").split())
TOK = re.compile(r"[^\W_]+")
HYPH = re.compile(r"[^\W_]+(?:-[^\W_]+)+")


def fold(s):
    s = unicodedata.normalize("NFD", str(s).lower())
    return "".join(c for c in s if unicodedata.category(c) != "Mn")


def stem(w):
    return w[:-1] if len(w) > 4 and w[-1] in "sx" else w


def toks(s):
    n = fold(s)
    words = TOK.findall(n) + [w.replace("-", "") for w in HYPH.findall(n)]
    return [stem(w) for w in words if w not in STOP and len(w) < 40]


def shard_of(term, n):
    h = 0x811C9DC5
    for b in term.encode("utf-8"):
        h = ((h ^ b) * 0x01000193) & 0xFFFFFFFF
    return h % n


WORD = re.compile(r"\w+", re.U)
TRACKING = re.compile(r"^(utm_\w+|fbclid|gclid|dclid|msclkid|mc_[ce]id|igshid|ref_src|_hsenc|_hsmi|sessionid|phpsessid|sid)$", re.I)
SKIP_EXT = re.compile(r"\.(pdf|jpe?g|png|gif|webp|avif|svg|ico|bmp|tiff?|mp[34]|m4a|avi|mov|mkv|webm|wav|ogg|flac|"
                      r"zip|rar|7z|tar|gz|bz2|xz|zst|exe|msi|dmg|iso|img|apk|deb|rpm|pkg|bin|torrent|"
                      r"docx?|xlsx?|pptx?|odt|ods|csv|json|xml|rss|atom|css|js|woff2?|ttf|eot)$", re.I)
SKIP_PATH = re.compile(r"/(login|logout|signin|signup|register|cart|checkout|wp-admin|wp-login|cdn-cgi|search)\b|[?&](replytocom|share|print|action=edit|action=history|oldid|diff)=", re.I)


def norm_url(u, base=None):
    try:
        u = urljoin(base, u.strip()) if base else u.strip()
        s = urlsplit(u)
        if s.scheme not in ("http", "https") or not s.hostname:
            return None
        host = s.hostname.lower().rstrip(".")
        port = s.port
    except ValueError:
        return None
    netloc = host if not port or (s.scheme, port) in (("http", 80), ("https", 443)) else f"{host}:{port}"
    path = re.sub(r"/{2,}", "/", s.path or "/")
    if SKIP_EXT.search(path) or len(u) > 400:
        return None
    params = [(k, v) for k, v in parse_qsl(s.query, keep_blank_values=True) if not TRACKING.match(k)]
    if len(params) > 4:
        return None
    url = urlunsplit((s.scheme, netloc, path, urlencode(params), ""))
    return None if SKIP_PATH.search(url) else url


def host_of(u):
    return urlsplit(u).netloc


def is_private(host):
    if os.environ.get("MOKA_ALLOW_PRIVATE"):
        return False
    h = host.split(":")[0].strip("[]")
    if h == "localhost" or h.endswith((".local", ".localhost", ".internal", ".lan")) or "." not in h:
        return True
    try:
        ip = ipaddress.ip_address(h)
        return ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved
    except ValueError:
        return False


# ───────────────────────── HTML ─────────────────────────
class PageParser(HTMLParser):
    SKIP = {"script", "style", "noscript", "template", "svg", "iframe", "canvas", "select", "nav", "footer", "aside", "form", "button"}
    BLOCK = {"p", "div", "br", "li", "tr", "td", "th", "h1", "h2", "h3", "h4", "h5", "h6", "section", "article",
             "header", "main", "blockquote", "pre", "dd", "dt", "table", "ul", "ol", "figcaption", "hr"}

    def __init__(self, base):
        super().__init__(convert_charrefs=True)
        self.base, self.title, self.desc, self.robots, self.canonical, self.lang = base, "", "", "", None, ""
        self.text, self.heads, self.links = [], [], []
        self.in_title = False
        self.skip = self.hdepth = 0
        self.cur_a = None

    def handle_starttag(self, tag, attrs):
        a = {k.lower(): (v or "") for k, v in attrs}
        if tag == "html":
            self.lang = a.get("lang", "")[:12].lower()
        elif tag == "title" and not self.title and not self.skip:
            self.in_title = True
        elif tag == "meta":
            name = (a.get("name") or a.get("property") or "").lower()
            if name in ("description", "og:description") and not self.desc:
                self.desc = " ".join(a.get("content", "").split())[:300]
            elif name in ("robots", "mokabot"):
                self.robots += " " + a.get("content", "").lower()
        elif tag == "link" and "canonical" in a.get("rel", "").lower() and a.get("href"):
            self.canonical = a["href"]
        elif tag == "base" and a.get("href"):
            self.base = urljoin(self.base, a["href"])
        elif tag == "a" and a.get("href"):
            if self.cur_a:
                self._close_a()
            self.cur_a = [a["href"], [], "nofollow" in a.get("rel", "").lower()]
        if tag in self.SKIP:
            self.skip += 1
        if tag in ("h1", "h2", "h3"):
            self.hdepth += 1
        if tag in self.BLOCK:
            self.text.append("\n")

    def handle_endtag(self, tag):
        if tag == "title":
            self.in_title = False
        elif tag == "a" and self.cur_a:
            self._close_a()
        if tag in self.SKIP and self.skip:
            self.skip -= 1
        if tag in ("h1", "h2", "h3") and self.hdepth:
            self.hdepth -= 1
            self.heads.append(" · ")
        if tag in self.BLOCK:
            self.text.append("\n")

    def _close_a(self):
        href, txt, nofollow = self.cur_a
        self.cur_a = None
        self.links.append((href, " ".join("".join(txt).split())[:120], nofollow))

    def handle_data(self, d):
        if self.in_title:
            self.title += d
            return
        if self.cur_a is not None:
            self.cur_a[1].append(d)
        if self.skip:
            return
        if self.hdepth:
            self.heads.append(d)
        self.text.append(d)

    def result(self):
        if self.cur_a:
            self._close_a()
        body = " ".join("".join(self.text).split())
        heads = " ".join("".join(self.heads).split()).strip(" ·")
        return " ".join(self.title.split())[:300], heads[:2000], body


def decode(data, ctype):
    m = re.search(r"charset=([\w-]+)", ctype or "", re.I) or re.search(rb"<meta[^>]+charset=[\"']?([\w-]+)", data[:4096], re.I)
    enc = m.group(1) if m else "utf-8"
    if isinstance(enc, bytes):
        enc = enc.decode("ascii", "ignore")
    try:
        return data.decode(enc, errors="replace")
    except LookupError:
        return data.decode("utf-8", errors="replace")


def fetch(url, timeout=15, accept="text/html,application/xhtml+xml;q=0.9,*/*;q=0.2"):
    req = Request(url, headers={"User-Agent": UA, "Accept": accept,
                                "Accept-Language": "fr-FR,fr;q=0.9,en;q=0.7", "Accept-Encoding": "gzip, deflate"})
    with urlopen(req, timeout=timeout) as r:
        clen = r.headers.get("Content-Length")
        if clen and clen.isdigit() and int(clen) > MAX_BYTES:
            raise ValueError("page trop lourde")
        ctype = r.headers.get("Content-Type", "")
        if accept.startswith("text/html") and ctype and not re.search(r"html|xml", ctype, re.I):
            raise ValueError("pas du HTML")
        data = r.read(MAX_BYTES + 1)
        if len(data) > MAX_BYTES:
            raise ValueError("page trop lourde")
        enc = (r.headers.get("Content-Encoding") or "").lower()
        if enc == "gzip":
            data = gzip.decompress(data)
        elif enc == "deflate":
            data = zlib.decompress(data, -zlib.MAX_WBITS) if data[:1] != b"x" else zlib.decompress(data)
        return r.status, r.geturl(), ctype, r.headers.get("X-Robots-Tag", ""), data


# ───────────────────────── Robot ─────────────────────────
class Crawler:
    """Exploration progressive : la file est gardée dans la base, chaque passage reprend où le précédent s'est arrêté.
    Priorité = nombre de pages déjà en file pour ce site → le robot s'étale sur beaucoup de sites au lieu d'en vider un."""

    def __init__(self, db, workers=16, delay=1.0, max_pages=10**9, max_depth=50, same_host=False,
                 minutes=0, per_host=200, host_queue=3000, frontier_max=3_000_000, langs=None, log=print):
        self.db, self.workers, self.delay = db, workers, delay
        self.max_pages, self.max_depth, self.same_host = max_pages, max_depth, same_host
        self.deadline = time.time() + minutes * 60 if minutes else None
        self.per_host, self.host_queue, self.frontier_max = per_host, host_queue, frontier_max
        self.langs = tuple(l.strip().lower() for l in langs.split(",")) if langs else None
        self.log = log
        self.lock = threading.RLock()
        self.stop_evt = threading.Event()
        self.robots, self.robots_lock = {}, threading.Lock()
        self.host_next, self.host_delay, self.host_done = {}, {}, Counter()
        self.allowed = set()
        self.fetched = self.indexed = self.errors = self.active = 0
        self.running, self.started = False, None
        self.hostq = Counter(dict(db.execute("SELECT host, COUNT(*) FROM frontier GROUP BY host")))
        self.pending = db.execute("SELECT COUNT(*) FROM frontier WHERE state IN (0,1)").fetchone()[0]

    def add_seeds(self, urls):
        n = 0
        with self.lock:
            for u in urls:
                u = norm_url(u if "://" in u else "https://" + u)
                if not u:
                    continue
                self.allowed.add(host_of(u))
                self.db.execute("INSERT INTO frontier(url,host,depth,prio,state,added) VALUES(?,?,0,0,0,?) "
                                "ON CONFLICT(url) DO UPDATE SET state=CASE WHEN state=2 THEN 2 ELSE 0 END, prio=0",
                                (u, host_of(u), time.time()))
                n += 1
            self.db.commit()
        return n

    def _enqueue(self, urls, depth):
        if self.pending >= self.frontier_max:
            return
        rows = []
        for u in urls:
            h = host_of(u)
            c = self.hostq[h]
            if c >= self.host_queue:
                continue
            self.hostq[h] = c + 1
            rows.append((u, h, depth, c + depth * 2, time.time()))
        cur = self.db.executemany("INSERT OR IGNORE INTO frontier(url,host,depth,prio,state,added) VALUES(?,?,?,?,0,?)", rows)
        self.pending += max(cur.rowcount, 0)

    def _host_ok(self, host):
        if host in self.allowed:
            return True
        return not self.same_host and not is_private(host)

    def _time_up(self):
        return self.stop_evt.is_set() or self.indexed >= self.max_pages or (self.deadline and time.time() > self.deadline)

    def _next(self):
        now = time.time()
        with self.lock:
            rows = self.db.execute("SELECT url, host, depth FROM frontier WHERE state=0 ORDER BY prio LIMIT 800").fetchall()
            for url, host, depth in rows:
                if self.host_done[host] >= self.per_host:
                    continue
                if self.host_next.get(host, 0) <= now:
                    self.host_next[host] = now + self.host_delay.get(host, self.delay)
                    self.host_done[host] += 1
                    self.db.execute("UPDATE frontier SET state=1 WHERE url=?", (url,))
                    self.active += 1
                    return url, depth
            return None, bool(rows)

    def _mark(self, url, state, info=""):
        with self.lock:
            self.db.execute("UPDATE frontier SET state=?, info=? WHERE url=?", (state, info[:200], url))
            if state >= 2:
                self.pending = max(0, self.pending - 1)

    def _robots(self, url):
        s = urlsplit(url)
        key = f"{s.scheme}://{s.netloc}"
        with self.robots_lock:
            rp = self.robots.get(key)
        if rp:
            return rp
        rp = robotparser.RobotFileParser()
        try:
            _, _, _, _, data = fetch(key + "/robots.txt", timeout=10, accept="text/plain,*/*")
            rp.parse(decode(data, "").splitlines())
        except HTTPError as e:
            rp.parse([] if e.code < 500 else ["User-agent: *", "Disallow: /"])
        except Exception:
            rp.parse(["User-agent: *", "Disallow: /"]) if s.netloc not in self.allowed else rp.parse([])
        cd = rp.crawl_delay(UA) or rp.crawl_delay("*")
        if cd:
            self.host_delay[s.netloc] = min(max(float(cd), self.delay), 30.0)
        with self.robots_lock:
            if len(self.robots) > 20000:
                self.robots.clear()
            self.robots[key] = rp
        if s.netloc in self.allowed and rp.site_maps():
            threading.Thread(target=self._sitemaps, args=(rp.site_maps()[:3],), daemon=True).start()
        return rp

    def _sitemaps(self, urls, budget=3000):
        found, todo, seen = [], deque(urls), set()
        while todo and len(found) < budget and len(seen) < 20 and not self.stop_evt.is_set():
            sm = todo.popleft()
            if sm in seen:
                continue
            seen.add(sm)
            try:
                _, _, _, _, data = fetch(sm, accept="application/xml,text/xml,*/*")
                if data[:2] == b"\x1f\x8b":
                    data = gzip.decompress(data)
                root = ET.fromstring(data)
            except Exception:
                continue
            for loc in root.iter():
                if loc.tag.endswith("loc") and loc.text:
                    if root.tag.endswith("sitemapindex"):
                        todo.append(loc.text.strip())
                    else:
                        u = norm_url(loc.text)
                        if u and self._host_ok(host_of(u)):
                            found.append(u)
        if found:
            with self.lock:
                self._enqueue(found[:budget], 1)
                self.db.commit()
            self.log(f"sitemap : {len(found)} URL")

    def _process(self, url, depth):
        try:
            if not self._robots(url).can_fetch(UA, url):
                return self._mark(url, 3, "robots.txt")
            status, final, ctype, xrobots, data = fetch(url)
            self.fetched += 1
            final = norm_url(final) or url
            if final != url and (not self._host_ok(host_of(final)) or not self._robots(final).can_fetch(UA, final)):
                return self._mark(url, 3, "redirection hors périmètre")
            p = PageParser(final)
            p.feed(decode(data, ctype))
            title, heads, body = p.result()
            directives = (p.robots + " " + xrobots).lower()
            noindex = "noindex" in directives or "none" in directives
            nofollow = "nofollow" in directives or "none" in directives
            canon = norm_url(p.canonical, final) if p.canonical else None
            links = []
            if not nofollow:
                seen = set()
                for href, anchor, nf in p.links:
                    u = norm_url(href, p.base)
                    if u and not nf and u != final and u not in seen:
                        seen.add(u)
                        links.append((u, anchor))
            with self.lock:
                if depth < self.max_depth:
                    # sur un site : tous ses liens · vers d'autres sites : la page d'accueil + le lien (élargit le web connu)
                    mine = host_of(final)
                    nxt = []
                    for u, _ in links[:500]:
                        h = host_of(u)
                        if self._host_ok(h):
                            nxt.append(u)
                            if h != mine:
                                nxt.append(urlunsplit((urlsplit(u).scheme, h, "/", "", "")))
                    self._enqueue(nxt, depth + 1)
                if canon and canon != final and self._host_ok(host_of(canon)):
                    self._enqueue([canon], depth)
                    return self._mark(url, 3, "doublon (canonical)")
                if noindex or len(body) < 80:
                    return self._mark(url, 3, "noindex" if noindex else "page vide")
                if self.langs and p.lang and not p.lang.startswith(self.langs):
                    return self._mark(url, 3, "langue " + p.lang)
                h = hashlib.sha1(body[:20000].encode()).hexdigest()
                dup = self.db.execute("SELECT url FROM pages WHERE hash=? AND url<>?", (h, final)).fetchone()
                if dup:
                    return self._mark(url, 3, "doublon de " + dup[0])
                self._store(final, title, heads, body[:MAX_BODY], p.desc, p.lang, h, status, links)
                self._mark(url, 2)
                if final != url:
                    self.db.execute("INSERT INTO frontier(url,host,depth,prio,state,added) VALUES(?,?,?,0,2,?) "
                                    "ON CONFLICT(url) DO UPDATE SET state=2", (final, host_of(final), depth, time.time()))
                self.indexed += 1
                if self.indexed % 50 == 0:
                    self.db.commit()
                    left = f", reste {max(0, (self.deadline - time.time()) / 60):.0f} min" if self.deadline else ""
                    self.log(f"{self.indexed} pages indexées · {len(self.host_done)} sites · file {self.pending}{left}")
        except HTTPError as e:
            self.errors += 1
            self._mark(url, 3, f"HTTP {e.code}")
        except (URLError, TimeoutError, ConnectionError, ValueError, OSError, zlib.error) as e:
            self.errors += 1
            self._mark(url, 3, str(e)[:120])
        except Exception as e:
            self.errors += 1
            self._mark(url, 3, "erreur : " + repr(e)[:120])

    def _store(self, url, title, heads, body, desc, lang, h, status, links):
        db = self.db
        title = title or url
        urlwords = re.sub(r"[/._\-?=&%#:+]+", " ", url.split("://", 1)[-1])
        tlen = 3 * len(toks(title)) + 2 * len(toks(heads)) + 1.5 * len(toks(desc + " " + urlwords)) + len(toks(body))
        row = db.execute("SELECT id FROM pages WHERE url=?", (url,)).fetchone()
        if row:
            pid = row[0]
            db.execute("UPDATE pages SET title=?,description=?,lang=?,hash=?,status=?,fetched_at=?,tlen=? WHERE id=?",
                       (title, desc, lang, h, status, time.time(), tlen, pid))
            db.execute("DELETE FROM fts WHERE rowid=?", (pid,))
            db.execute("DELETE FROM links WHERE src=?", (pid,))
        else:
            pid = db.execute("INSERT INTO pages(url,host,title,description,lang,hash,status,fetched_at,tlen) VALUES(?,?,?,?,?,?,?,?,?)",
                             (url, host_of(url), title, desc, lang, h, status, time.time(), tlen)).lastrowid
        db.execute("INSERT INTO fts(rowid,title,headings,body,anchors,urlwords) VALUES(?,?,?,?,?,?)",
                   (pid, title, heads, body, "", urlwords))
        db.executemany("INSERT INTO links(src,dst,dst_host,anchor) VALUES(?,?,?,?)",
                       [(pid, u, host_of(u), a) for u, a in links[:120]])

    def run(self):
        self.running, self.started = True, time.time()
        self.stop_evt.clear()
        with self.lock:
            self.db.execute("UPDATE frontier SET state=0 WHERE state=1")
            self.db.commit()
        budget = f"{(self.deadline - time.time()) / 60:.0f} min" if self.deadline else "sans limite de temps"
        self.log(f"Exploration {'du web ouvert' if not self.same_host else 'des sites choisis'} · {budget} · "
                 f"{self.workers} fils · file : {self.pending} URL")

        def worker():
            while not self._time_up():
                url, info = self._next()
                if url is None:
                    if not info and self.active == 0:
                        return
                    time.sleep(0.2)
                    continue
                try:
                    self._process(url, info)
                finally:
                    with self.lock:
                        self.active -= 1

        try:
            with ThreadPoolExecutor(self.workers) as ex:
                for _ in range(self.workers):
                    ex.submit(worker)
        finally:
            mins = (time.time() - self.started) / 60
            with self.lock:
                self.db.execute("UPDATE frontier SET state=0 WHERE state=1")
                self.db.execute("INSERT INTO runs VALUES(?,?,?,?)", (self.started, mins, self.indexed, self.errors))
                self.db.commit()
            self.log(f"Passage terminé : {self.indexed} pages en {mins:.0f} min, {self.errors} erreurs. Calcul du classement…")
            compute_rank(self.db, self.lock, self.log)
            self.running = False

    def stop(self):
        self.stop_evt.set()


# ───────────────────────── Classement (HostRank + liens entrants) ─────────────────────────
def compute_rank(db, lock=None, log=print, iters=40, damping=0.85):
    """PageRank calculé entre sites (léger même avec des millions de liens), puis affiné par page."""
    lock = lock or threading.RLock()
    with lock:
        edges = db.execute("SELECT DISTINCT p.host, l.dst_host FROM links l JOIN pages p ON p.id = l.src "
                           "WHERE l.dst_host <> p.host").fetchall()
        hosts = {h for (h,) in db.execute("SELECT DISTINCT host FROM pages")}
    nodes = hosts | {d for _, d in edges}
    if not hosts:
        return
    out = defaultdict(set)
    for s, d in edges:
        out[s].add(d)
    n = len(nodes)
    pr = dict.fromkeys(nodes, 1.0 / n)
    for _ in range(iters):
        dangling = sum(pr[x] for x in nodes if not out.get(x))
        new = dict.fromkeys(nodes, (1 - damping) / n + damping * dangling / n)
        for s, ds in out.items():
            share = damping * pr[s] / len(ds)
            for d in ds:
                new[d] += share
        delta = sum(abs(new[x] - pr[x]) for x in nodes)
        pr = new
        if delta < 1e-8:
            break
    with lock:
        db.execute("DELETE FROM hostrank")
        db.executemany("INSERT INTO hostrank VALUES(?,?)", [(h, pr[h] * n) for h in hosts])
        db.execute("UPDATE pages SET inlinks = COALESCE((SELECT COUNT(DISTINCT src) FROM links WHERE dst = pages.url), 0)")
        db.execute("""UPDATE pages SET rank = (SELECT rank FROM hostrank WHERE host = pages.host)
                      * (1 + 0.3 * ln(1 + inlinks)) * (CASE WHEN url LIKE '%://%/' AND url NOT LIKE '%://%/%_' THEN 1.3 ELSE 1 END)""")
        # texte des liens entrants (les autres sites décrivent la page)
        rows = db.execute("SELECT p.id, group_concat(DISTINCT l.anchor) FROM pages p JOIN links l ON l.dst = p.url "
                          "WHERE l.anchor <> '' GROUP BY p.id").fetchall()
        for pid, anchors in rows:
            db.execute("UPDATE fts SET anchors=? WHERE rowid=?", ((anchors or "").replace(",", " | ")[:2000], pid))
        mean = db.execute("SELECT AVG(rank) FROM pages").fetchone()[0] or 1
        db.execute("UPDATE pages SET rank = rank / ?", (mean,))
        db.commit()
    log(f"Classement : {len(hosts)} sites, {len(edges)} liens entre sites.")


# ───────────────────────── Export statique découpé (GitHub Pages) ─────────────────────────
def export_static(db, out, max_docs=300_000, shards=1024, chunk=500, top=1500, excerpt=700):
    """Index inversé découpé en morceaux : le navigateur ne télécharge que ce dont la recherche a besoin."""
    t0 = time.time()
    if os.path.isdir(out):
        shutil.rmtree(out)
    for d in ("t", "d"):
        os.makedirs(os.path.join(out, d))
    rows = db.execute("SELECT p.id, p.url, p.host, p.title, p.description, p.tlen, p.rank FROM pages p "
                      "ORDER BY p.rank DESC, p.id LIMIT ?", (max_docs,)).fetchall()
    N = len(rows)
    if not N:
        print("Index vide : rien à exporter.")
    avg = sum(r[5] or 1 for r in rows) / (N or 1)
    hosts, host_idx, doc_host = [], {}, []
    tmp = tempfile.mkdtemp(prefix="moka-")
    bufs, pending = [[] for _ in range(shards)], 0

    def flush():
        for i, buf in enumerate(bufs):
            if buf:
                with open(os.path.join(tmp, f"{i}.tsv"), "a", encoding="utf-8") as fh:
                    fh.write("".join(buf))
                buf.clear()
    surface = {}
    meta_chunk = []
    k1, b = 1.2, 0.75
    norm_len = []
    for did, (pid, url, host, title, desc, tlen, rank) in enumerate(rows):
        f = db.execute("SELECT headings, body, anchors, urlwords FROM fts WHERE rowid=?", (pid,)).fetchone() or ("", "", "", "")
        heads, body, anchors, urlwords = f
        tf = Counter()
        for w, weight in ((title, 3), (heads, 2), (anchors, 2), (desc, 1.5), (urlwords, 1.5), (body, 1)):
            for t in toks(w or ""):
                tf[t] += weight
        for word in TOK.findall((title or "").lower()):
            k = stem(fold(word))
            if k not in surface:
                surface[k] = word
        L = tlen or sum(tf.values()) or 1
        lenfac = k1 * (1 - b + b * L / avg)
        boost = 1 + 0.35 * math.log1p(max(rank or 0, 0))
        for t, v in tf.items():
            sc = v * (k1 + 1) / (v + lenfac) * boost      # idf appliqué ensuite, par terme
            bufs[shard_of(t, shards)].append(f"{t}\t{did}\t{sc:.4f}\n")
        pending += len(tf)
        if pending > 2_000_000:
            flush()
            pending = 0
        if host not in host_idx:
            host_idx[host] = len(hosts)
            hosts.append(host)
        doc_host.append(host_idx[host])
        meta_chunk.append([url, title or url, desc or "", (body or "")[:excerpt]])
        if len(meta_chunk) == chunk:
            _dump(os.path.join(out, "d", f"{did // chunk}.json"), meta_chunk)
            meta_chunk = []
    if meta_chunk:
        _dump(os.path.join(out, "d", f"{(N - 1) // chunk}.json"), meta_chunk)
    flush()

    vocab = []
    for i in range(shards):
        post = defaultdict(list)
        path = os.path.join(tmp, f"{i}.tsv")
        with open(path, encoding="utf-8") if os.path.exists(path) else open(os.devnull) as fh:
            for line in fh:
                t, d, s = line.rstrip("\n").split("\t")
                post[t].append((int(d), float(s)))
        data = {}
        for t, lst in post.items():
            df = len(lst)
            idf = math.log(1 + (N - df + 0.5) / (df + 0.5))
            lst.sort(key=lambda x: -x[1])
            flat = []
            for d, s in lst[:top]:
                flat += [d, max(1, round(s * idf * 100))]
            data[t] = flat
            if df >= 2 or N < 2000:
                vocab.append((t, df))
        _dump(os.path.join(out, "t", f"{i}.json"), data)
    shutil.rmtree(tmp)
    vocab.sort(key=lambda x: -x[1])
    vocab = vocab[:80000]
    _dump(os.path.join(out, "vocab.json"), [[t, df, surface.get(t, "")] if surface.get(t, t) != t else [t, df] for t, df in vocab])
    _dump(os.path.join(out, "hosts.json"), {"hosts": hosts, "doc": doc_host})
    st = stats(db)
    _dump(os.path.join(out, "meta.json"), {"name": NAME, "generated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                           "docs": N, "hosts": len(hosts), "shards": shards, "chunk": chunk,
                                           "known": st["pages"], "queue": st["pending"]})
    with open(os.path.join(WEB_DIR, "static.html"), encoding="utf-8") as f:
        page = f.read()
    for name in ("index.html", "404.html"):
        with open(os.path.join(out, name), "w", encoding="utf-8") as f:
            f.write(page)
    open(os.path.join(out, ".nojekyll"), "w").close()
    size = sum(os.path.getsize(os.path.join(dp, fn)) for dp, _, fns in os.walk(out) for fn in fns) / 1e6
    print(f"Site prêt dans {out}/ : {N} pages, {len(hosts)} sites, {len(vocab)} mots, {size:.0f} Mo, {time.time() - t0:.0f} s")


def _dump(path, obj):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))


# ───────────────────────── Recherche (mode serveur local) ─────────────────────────
def parse_query(q):
    out = {"phrases": [], "neg": [], "site": None, "terms": []}

    def ph(m):
        words = WORD.findall(m.group(1))
        if words:
            out["phrases"].append(words)
        return " "
    q = re.sub(r'"([^"]*)"', ph, q)
    for w in q.split():
        if w.lower().startswith("site:") and len(w) > 5:
            out["site"] = w[5:].lower().split("://")[-1].strip("/").removeprefix("www.")
        elif w.startswith("-") and len(w) > 1:
            out["neg"] += WORD.findall(w[1:])
        else:
            out["terms"] += WORD.findall(w)
    return out


def fts_term(t):
    f = fold(t)
    if len(f) >= 5 and f[-1] in "sx":
        return f'"{f[:-1]}"*'
    if len(f) >= 6:
        return f'"{f}"*'
    return f'"{f}"'


def build_match(P, mode="AND"):
    parts = ['"' + " ".join(fold(w) for w in ph) + '"' for ph in P["phrases"]]
    parts += [fts_term(t) for t in P["terms"]]
    if not parts:
        return None
    expr = "(" + f" {mode} ".join(parts) + ")"
    for n in P["neg"]:
        expr += f' NOT "{fold(n)}"'
    return expr


def spell(db, P):
    changed, fixed = False, []
    for t in P["terms"]:
        f = fold(t)
        if len(f) < 4 or f.isdigit() or db.execute("SELECT 1 FROM vocab WHERE term=?", (f,)).fetchone():
            fixed.append(t)
            continue
        cands = dict(db.execute("SELECT term, doc FROM vocab WHERE term >= ? AND term < ? AND length(term) BETWEEN ? AND ?",
                                (f[0], f[0] + "\uffff", len(f) - 2, len(f) + 2)).fetchall())
        best = difflib.get_close_matches(f, list(cands), n=5, cutoff=0.78)
        if best and not any(c.startswith(f) for c in cands):
            best.sort(key=lambda c: (-difflib.SequenceMatcher(None, f, c).ratio(), -cands[c]))
            fixed.append(best[0])
            changed = True
        else:
            fixed.append(t)
    if not changed:
        return None
    s = (" ".join('"' + " ".join(p) + '"' for p in P["phrases"]) + " " + " ".join(fixed)).strip()
    s += "".join(" -" + n for n in P["neg"])
    return s + (" site:" + P["site"] if P["site"] else "")


SQL = """SELECT p.id, p.url, p.host, p.title, p.description, p.rank,
  bm25(fts, 10.0, 4.0, 1.0, 3.0, 2.5) AS s, snippet(fts, 2, char(2), char(3), '…', 30) AS snip
  FROM fts JOIN pages p ON p.id = fts.rowid WHERE fts MATCH ? {where} ORDER BY s LIMIT 400"""


def search(db, q, page=1, lock=None, _retry=False):
    t0 = time.perf_counter()
    lock = lock or threading.RLock()
    P = parse_query(q)
    res = {"q": q, "page": page, "total": 0, "results": [], "suggestion": None, "partial": False, "corrected": None}
    where, args = "", []
    if P["site"]:
        where, args = "AND (p.host = ? OR p.host LIKE ?)", [P["site"], "%." + P["site"]]
    with lock:
        match = build_match(P)
        rows = []
        if match:
            rows = _run(db, SQL.format(where=where), [match] + args)
            if not rows and len(P["terms"]) > 1:
                rows = _run(db, SQL.format(where=where), [build_match(P, "OR")] + args)
                res["partial"] = bool(rows)
        elif P["site"]:
            rows = db.execute("SELECT id,url,host,title,description,rank,0,'' FROM pages p WHERE 1 " + where +
                              " ORDER BY rank DESC LIMIT 400", args).fetchall()
        res["suggestion"] = spell(db, P) if P["terms"] else None
    if not rows and res["suggestion"] and not _retry:
        r2 = search(db, res["suggestion"], page, lock, _retry=True)
        r2.update(q=q, corrected=res["suggestion"], suggestion=None)
        return r2
    qwords = {fold(w) for w in P["terms"]}
    scored = []
    for pid, url, host, title, desc, rank, s, snip in rows:
        score = (-s if s else 1.0) * (1 + 0.35 * math.log1p(max(rank or 0, 0)))
        if qwords and qwords <= set(WORD.findall(fold(title or ""))):
            score *= 1.25
        path = urlsplit(url).path
        score *= 1.1 if path in ("", "/") else 1 / (1 + 0.04 * path.count("/"))
        if "\x02" not in (snip or "") and desc:
            snip = desc
        scored.append((score, {"url": url, "host": host, "title": title or url, "snippet": snip or desc or ""}))
    scored.sort(key=lambda x: -x[0])
    first, later, per = [], [], Counter()
    for _, r in scored:
        per[r["host"]] += 1
        (first if per[r["host"]] <= 2 else later).append(r)
    ordered = first + later
    res["total"] = len(ordered)
    res["pages"] = max(1, math.ceil(len(ordered) / PER_PAGE))
    res["page"] = page = min(max(1, page), res["pages"])
    res["results"] = ordered[(page - 1) * PER_PAGE: page * PER_PAGE]
    res["ms"] = round((time.perf_counter() - t0) * 1000, 1)
    return res


def _run(db, sql, args):
    try:
        return db.execute(sql, args).fetchall()
    except sqlite3.OperationalError:
        return []


def suggest(db, q, lock=None):
    q = q.strip()
    if not q:
        return []
    fq = fold(q)
    with (lock or threading.RLock()):
        past = [r[0] for r in db.execute("SELECT q FROM queries ORDER BY n DESC, last DESC LIMIT 300")
                if fold(r[0]).startswith(fq) and fold(r[0]) != fq][:4]
        words = q.split()
        last = fold(words[-1]) if words else ""
        comp = []
        if len(last) >= 2:
            head = " ".join(words[:-1])
            comp = [(head + " " + t).strip() for (t,) in db.execute(
                "SELECT term FROM vocab WHERE term >= ? AND term < ? AND term <> ? ORDER BY doc DESC LIMIT 6",
                (last, last + "\uffff", last))]
    seen, out = set(), []
    for s in past + comp:
        if fold(s) not in seen and fold(s) != fq:
            seen.add(fold(s))
            out.append(s)
    return out[:8]


def stats(db, lock=None):
    with (lock or threading.RLock()):
        pages, hosts = db.execute("SELECT COUNT(*), COUNT(DISTINCT host) FROM pages").fetchone()
        st = dict(db.execute("SELECT state, COUNT(*) FROM frontier GROUP BY state").fetchall())
        known = db.execute("SELECT COUNT(DISTINCT host) FROM frontier").fetchone()[0]
    size = sum(os.path.getsize(p) for p in (DB_PATH, DB_PATH + "-wal") if os.path.exists(p))
    return {"pages": pages, "hosts": hosts, "known_hosts": known, "pending": st.get(0, 0) + st.get(1, 0),
            "skipped": st.get(3, 0), "db_mb": round(size / 1e6, 1)}


# ───────────────────────── Serveur local (même interface que GitHub Pages) ─────────────────────────
def serve(host, port, out):
    from functools import partial
    from http.server import SimpleHTTPRequestHandler

    class H(SimpleHTTPRequestHandler):
        def log_message(self, *a):
            pass
    srv = ThreadingHTTPServer((host, port), partial(H, directory=out))
    print(f"{NAME} prêt : http://127.0.0.1:{port}  — Ctrl+C pour arrêter")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


# ───────────────────────── Ligne de commande ─────────────────────────
def main():
    ap = argparse.ArgumentParser(description=f"{NAME} — moteur de recherche indépendant")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("crawl", help="explorer et indexer")
    c.add_argument("seeds", nargs="*")
    c.add_argument("--file", help="une URL de départ par ligne")
    c.add_argument("--open-web", action="store_true", help="suivre les liens vers tous les sites")
    c.add_argument("--minutes", type=float, default=0, help="durée du passage (0 = jusqu'à épuisement)")
    c.add_argument("--max-pages", type=int, default=10**9)
    c.add_argument("--max-depth", type=int, default=50)
    c.add_argument("--workers", type=int, default=16)
    c.add_argument("--delay", type=float, default=1.0, help="secondes entre 2 requêtes sur un même site")
    c.add_argument("--per-host", type=int, default=200, help="pages max par site et par passage")
    c.add_argument("--lang", help="garder seulement ces langues, ex. fr,en")
    c.add_argument("--refresh", type=float, default=0, help="revisiter les pages de plus de N jours")
    e = sub.add_parser("export", help="générer le site statique")
    e.add_argument("out", nargs="?", default="_site")
    e.add_argument("--max-docs", type=int, default=300_000)
    s = sub.add_parser("serve", help="interface locale")
    s.add_argument("--port", type=int, default=8080)
    s.add_argument("--host", default="127.0.0.1")
    q = sub.add_parser("search")
    q.add_argument("query", nargs="+")
    q.add_argument("-p", "--page", type=int, default=1)
    sub.add_parser("stats")
    sub.add_parser("rank")
    a = ap.parse_args()

    if a.cmd == "crawl":
        db = connect()
        seeds = list(a.seeds)
        if a.file:
            with open(a.file, encoding="utf-8") as f:
                seeds += [l.strip() for l in f if l.strip() and not l.lstrip().startswith("#")]
        if a.refresh:
            n = db.execute("UPDATE frontier SET state=0, prio=prio+100 WHERE state=2 AND url IN "
                           "(SELECT url FROM pages WHERE fetched_at < ?)", (time.time() - a.refresh * 86400,)).rowcount
            db.commit()
            print(f"{n} pages à rafraîchir")
        cr = Crawler(db, workers=a.workers, delay=a.delay, max_pages=a.max_pages, max_depth=a.max_depth,
                     same_host=not a.open_web, minutes=a.minutes, per_host=a.per_host, langs=a.lang)
        cr.add_seeds(seeds)
        cr.allowed |= set(urlsplit(x if "://" in x else "https://" + x).netloc for x in seeds)
        try:
            cr.run()
        except KeyboardInterrupt:
            cr.stop()
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.close()
    elif a.cmd == "export":
        export_static(connect(), a.out, a.max_docs)
    elif a.cmd == "serve":
        out = os.path.join(ROOT, "_site")
        export_static(connect(), out)
        serve(a.host, a.port, out)
    elif a.cmd == "search":
        r = search(connect(), " ".join(a.query), a.page)
        print(f"{r['total']} résultats ({r['ms']} ms)" + (f" — corrigé : {r['corrected']}" if r.get("corrected") else ""))
        for i, x in enumerate(r["results"], 1 + (r["page"] - 1) * PER_PAGE):
            snip = x["snippet"].replace("\x02", "\033[1m").replace("\x03", "\033[0m")
            print(f"\n{i}. \033[94m{x['title']}\033[0m\n   \033[32m{x['url']}\033[0m\n   {snip[:260]}")
    elif a.cmd == "stats":
        print(json.dumps(stats(connect()), ensure_ascii=False, indent=2))
    elif a.cmd == "rank":
        compute_rank(connect())


if __name__ == "__main__":
    main()
