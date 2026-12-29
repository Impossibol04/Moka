#!/usr/bin/env python3
"""
Fouine — moteur de recherche indépendant.
Crawler + index plein texte + classement (BM25 + PageRank) + serveur web.
Python 3.9+ uniquement, aucune dépendance externe.

  python fouine.py crawl https://wiki.archlinux.org --max-pages 300
  python fouine.py serve            -> http://127.0.0.1:8080
  python fouine.py search "clé ssh"
  python fouine.py stats
"""
import argparse, difflib, gzip, hashlib, ipaddress, json, math, mimetypes, os, re, sqlite3
import sys, threading, time, unicodedata, zlib
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from html.parser import HTMLParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import robotparser
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, parse_qsl, urlencode, urljoin, urlsplit, urlunsplit
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("FOUINE_DB", os.path.join(ROOT, "fouine.db"))
WEB_DIR = os.path.join(ROOT, "web")
UA = "FouineBot/1.0 (moteur de recherche personnel)"
MAX_BYTES = 3_000_000
MAX_BODY = 120_000
PER_PAGE = 10

# ───────────────────────── Base de données ─────────────────────────
SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS pages(
  id INTEGER PRIMARY KEY, url TEXT UNIQUE, host TEXT, title TEXT, description TEXT,
  lang TEXT, hash TEXT, status INTEGER, fetched_at REAL, rank REAL DEFAULT 1, inlinks INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS pages_host ON pages(host);
CREATE INDEX IF NOT EXISTS pages_hash ON pages(hash);
CREATE TABLE IF NOT EXISTS frontier(
  url TEXT PRIMARY KEY, host TEXT, depth INTEGER, state INTEGER DEFAULT 0, added REAL, info TEXT);
CREATE INDEX IF NOT EXISTS frontier_state ON frontier(state, depth, added);
CREATE TABLE IF NOT EXISTS links(src INTEGER, dst TEXT, anchor TEXT);
CREATE INDEX IF NOT EXISTS links_src ON links(src);
CREATE INDEX IF NOT EXISTS links_dst ON links(dst);
CREATE TABLE IF NOT EXISTS queries(q TEXT PRIMARY KEY, n INTEGER, last REAL);
CREATE VIRTUAL TABLE IF NOT EXISTS fts USING fts5(
  title, headings, body, anchors, urlwords, tokenize="unicode61 remove_diacritics 2");
CREATE VIRTUAL TABLE IF NOT EXISTS vocab USING fts5vocab(fts, row);
"""
# frontier.state : 0 = à visiter, 1 = en cours, 2 = indexée, 3 = ignorée / erreur


def connect(path=DB_PATH):
    db = sqlite3.connect(path, check_same_thread=False, timeout=30)
    db.executescript(SCHEMA)
    db.execute("PRAGMA busy_timeout=30000")
    db.execute("PRAGMA synchronous=NORMAL")
    return db


# ───────────────────────── Texte & URL ─────────────────────────
def fold(s):
    """minuscules + sans accents (identique au tokenizer FTS5 unicode61 remove_diacritics)"""
    s = unicodedata.normalize("NFD", str(s).lower())
    return "".join(c for c in s if unicodedata.category(c) != "Mn")


WORD = re.compile(r"\w+", re.U)
TRACKING = re.compile(r"^(utm_\w+|fbclid|gclid|dclid|msclkid|mc_[ce]id|igshid|ref_src|_hsenc|_hsmi)$", re.I)
SKIP_EXT = re.compile(r"\.(pdf|jpe?g|png|gif|webp|svg|ico|bmp|tiff?|mp[34]|m4a|avi|mov|mkv|webm|wav|ogg|flac|"
                      r"zip|rar|7z|tar|gz|bz2|xz|exe|msi|dmg|iso|img|apk|deb|rpm|pkg|bin|"
                      r"docx?|xlsx?|pptx?|odt|ods|csv|json|xml|rss|atom|css|js|woff2?|ttf|eot)$", re.I)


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
    if SKIP_EXT.search(path):
        return None
    query = urlencode([(k, v) for k, v in parse_qsl(s.query, keep_blank_values=True) if not TRACKING.match(k)])
    return urlunsplit((s.scheme, netloc, path, query, ""))


def host_of(u):
    return urlsplit(u).netloc


def is_private(host):
    h = host.split(":")[0]
    if h in ("localhost",) or h.endswith(".local") or h.endswith(".localhost"):
        return True
    try:
        ip = ipaddress.ip_address(h.strip("[]"))
        return ip.is_private or ip.is_loopback or ip.is_link_local
    except ValueError:
        return False


# ───────────────────────── Analyse HTML ─────────────────────────
class PageParser(HTMLParser):
    SKIP = {"script", "style", "noscript", "template", "svg", "iframe", "canvas", "select", "nav", "footer", "aside", "form"}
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
            self.lang = a.get("lang", "")[:12]
        elif tag == "title" and not self.title and not self.skip:
            self.in_title = True
        elif tag == "meta":
            name = (a.get("name") or a.get("property") or "").lower()
            if name in ("description", "og:description") and not self.desc:
                self.desc = " ".join(a.get("content", "").split())[:400]
            elif name in ("robots", "fouinebot"):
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
        self.links.append((href, " ".join("".join(txt).split())[:160], nofollow))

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
        return " ".join(self.title.split()), heads, body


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
        data = r.read(MAX_BYTES + 1)
        if len(data) > MAX_BYTES:
            raise ValueError("page trop lourde")
        enc = (r.headers.get("Content-Encoding") or "").lower()
        if enc == "gzip":
            data = gzip.decompress(data)
        elif enc == "deflate":
            data = zlib.decompress(data, -zlib.MAX_WBITS) if data[:1] != b"x" else zlib.decompress(data)
        return r.status, r.geturl(), r.headers.get("Content-Type", ""), r.headers.get("X-Robots-Tag", ""), data


# ───────────────────────── Crawler ─────────────────────────
class Crawler:
    def __init__(self, db, workers=6, delay=1.0, max_pages=300, max_depth=3, same_host=True, log=print):
        self.db, self.workers, self.delay = db, workers, delay
        self.max_pages, self.max_depth, self.same_host = max_pages, max_depth, same_host
        self.log = log
        self.lock = threading.RLock()          # protège la base + l'état partagé
        self.stop_evt = threading.Event()
        self.robots, self.robots_lock = {}, threading.Lock()
        self.host_next, self.host_delay = {}, {}
        self.allowed = set()
        self.fetched = self.indexed = self.errors = self.active = 0
        self.running = False
        self.started = None

    # — file d'attente —
    def add_seeds(self, urls, depth=0):
        n = 0
        with self.lock:
            for u in urls:
                u = norm_url(u if "://" in u else "https://" + u)
                if not u:
                    continue
                self.allowed.add(host_of(u))
                self.db.execute("INSERT INTO frontier(url,host,depth,state,added) VALUES(?,?,?,0,?) "
                                "ON CONFLICT(url) DO UPDATE SET state=0, depth=MIN(depth, excluded.depth)",
                                (u, host_of(u), depth, time.time()))
                n += 1
            self.db.commit()
        return n

    def _enqueue(self, urls, depth):
        rows = [(u, host_of(u), depth, time.time()) for u in urls]
        self.db.executemany("INSERT OR IGNORE INTO frontier(url,host,depth,state,added) VALUES(?,?,?,0,?)", rows)

    def _host_ok(self, host):
        if self.same_host:
            return host in self.allowed
        return host in self.allowed or not is_private(host)

    def _next(self):
        now = time.time()
        with self.lock:
            rows = self.db.execute("SELECT url, host, depth FROM frontier WHERE state=0 ORDER BY depth, added LIMIT 400").fetchall()
            for url, host, depth in rows:
                if self.host_next.get(host, 0) <= now:
                    self.host_next[host] = now + self.host_delay.get(host, self.delay)
                    self.db.execute("UPDATE frontier SET state=1 WHERE url=?", (url,))
                    self.active += 1
                    return url, depth
            return None, bool(rows)

    def _mark(self, url, state, info=""):
        with self.lock:
            self.db.execute("UPDATE frontier SET state=?, info=? WHERE url=?", (state, info[:200], url))

    # — robots.txt + sitemaps —
    def _robots(self, url):
        s = urlsplit(url)
        key = f"{s.scheme}://{s.netloc}"
        with self.robots_lock:
            if key in self.robots:
                return self.robots[key]
            rp = robotparser.RobotFileParser()
            try:
                _, _, _, _, data = fetch(key + "/robots.txt", timeout=10, accept="text/plain,*/*")
                rp.parse(decode(data, "").splitlines())
            except HTTPError as e:
                rp.parse([] if e.code < 500 else ["User-agent: *", "Disallow: /"])
            except Exception:
                rp.parse([])
            cd = rp.crawl_delay(UA) or rp.crawl_delay("*")
            if cd:
                self.host_delay[s.netloc] = min(max(float(cd), self.delay), 30.0)
            self.robots[key] = rp
            sitemaps = rp.site_maps() or []
        if sitemaps and s.netloc in self.allowed:
            threading.Thread(target=self._sitemaps, args=(sitemaps[:3],), daemon=True).start()
        return rp

    def _sitemaps(self, urls, budget=2000):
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
            self.log(f"sitemap : {len(found)} URL ajoutées")

    # — une page —
    def _process(self, url, depth):
        try:
            if not self._robots(url).can_fetch(UA, url):
                return self._mark(url, 3, "robots.txt")
            status, final, ctype, xrobots, data = fetch(url)
            self.fetched += 1
            final = norm_url(final) or url
            if "html" not in ctype.lower():
                return self._mark(url, 3, "pas du HTML")
            if final != url:
                if not self._host_ok(host_of(final)) or not self._robots(final).can_fetch(UA, final):
                    return self._mark(url, 3, "redirection hors périmètre")
            p = PageParser(final)
            p.feed(decode(data, ctype))
            title, heads, body = p.result()
            directives = (p.robots + " " + xrobots).lower()
            noindex, nofollow = "noindex" in directives or "none" in directives, "nofollow" in directives or "none" in directives

            canon = norm_url(p.canonical, final) if p.canonical else None
            links = []
            if not nofollow:
                seen = set()
                for href, anchor, nf in p.links:
                    u = norm_url(href, p.base)
                    if u and not nf and u != final and u not in seen:
                        seen.add(u)
                        links.append((u, anchor))
                links = links[:600]

            with self.lock:
                if depth < self.max_depth:
                    self._enqueue([u for u, _ in links if self._host_ok(host_of(u))], depth + 1)
                if canon and canon != final and self._host_ok(host_of(canon)):
                    self._enqueue([canon], depth)
                    self._mark(url, 3, "doublon (canonical)")
                    return
                if noindex or len(body) < 40:
                    self._mark(url, 3, "noindex" if noindex else "page vide")
                    return
                h = hashlib.sha1(body.encode()).hexdigest()
                dup = self.db.execute("SELECT url FROM pages WHERE hash=? AND url<>?", (h, final)).fetchone()
                if dup:
                    self._mark(url, 3, "doublon de " + dup[0])
                    return
                self._store(final, title, heads, body[:MAX_BODY], p.desc, p.lang, h, status, links)
                self._mark(url, 2)
                if final != url:
                    self.db.execute("INSERT INTO frontier(url,host,depth,state,added) VALUES(?,?,?,2,?) "
                                    "ON CONFLICT(url) DO UPDATE SET state=2", (final, host_of(final), depth, time.time()))
                self.indexed += 1
                if self.indexed % 20 == 0:
                    self.db.commit()
            self.log(f"[{self.indexed}] {final}")
        except HTTPError as e:
            self.errors += 1
            self._mark(url, 3, f"HTTP {e.code}")
        except (URLError, TimeoutError, ConnectionError, ValueError, OSError, zlib.error) as e:
            self.errors += 1
            self._mark(url, 3, str(e)[:120])
        except Exception as e:  # on ne laisse jamais une page tuer le crawler
            self.errors += 1
            self._mark(url, 3, "erreur : " + repr(e)[:120])

    def _store(self, url, title, heads, body, desc, lang, h, status, links):
        db = self.db
        row = db.execute("SELECT id FROM pages WHERE url=?", (url,)).fetchone()
        title = title or url
        if row:
            pid = row[0]
            db.execute("UPDATE pages SET title=?,description=?,lang=?,hash=?,status=?,fetched_at=? WHERE id=?",
                       (title, desc, lang, h, status, time.time(), pid))
            db.execute("DELETE FROM fts WHERE rowid=?", (pid,))
            db.execute("DELETE FROM links WHERE src=?", (pid,))
        else:
            pid = db.execute("INSERT INTO pages(url,host,title,description,lang,hash,status,fetched_at) VALUES(?,?,?,?,?,?,?,?)",
                             (url, host_of(url), title, desc, lang, h, status, time.time())).lastrowid
        urlwords = re.sub(r"[/._\-?=&%#:+]+", " ", url.split("://", 1)[-1])
        db.execute("INSERT INTO fts(rowid,title,headings,body,anchors,urlwords) VALUES(?,?,?,?,?,?)",
                   (pid, title, heads, body, "", urlwords))
        db.executemany("INSERT INTO links(src,dst,anchor) VALUES(?,?,?)", [(pid, u, a) for u, a in links])

    # — boucle principale —
    def run(self):
        self.running, self.started = True, time.time()
        self.stop_evt.clear()
        with self.lock:
            self.db.execute("UPDATE frontier SET state=0 WHERE state=1")  # reprise après un arrêt brutal
            self.db.commit()
        self.log(f"Exploration : {self.max_pages} pages max, profondeur {self.max_depth}, "
                 f"{'mêmes sites' if self.same_host else 'web ouvert'}, {self.workers} fils")

        def worker():
            while not self.stop_evt.is_set() and self.indexed < self.max_pages:
                url, pending = self._next()
                if url is None:
                    if not pending and self.active == 0:
                        return
                    time.sleep(0.15)
                    continue
                try:
                    self._process(url, pending)
                finally:
                    with self.lock:
                        self.active -= 1

        try:
            with ThreadPoolExecutor(self.workers) as ex:
                for _ in range(self.workers):
                    ex.submit(worker)
        finally:
            with self.lock:
                self.db.execute("UPDATE frontier SET state=0 WHERE state=1")
                self.db.commit()
            self.log(f"Terminé : {self.indexed} pages indexées, {self.errors} erreurs, "
                     f"{time.time() - self.started:.0f} s. Calcul du classement…")
            compute_rank(self.db, self.lock, self.log)
            self.running = False

    def stop(self):
        self.stop_evt.set()


# ───────────────────────── PageRank + texte des liens ─────────────────────────
def compute_rank(db, lock=None, log=print, iters=40, damping=0.85):
    lock = lock or threading.RLock()
    with lock:
        ids = dict(db.execute("SELECT url, id FROM pages"))
        hosts = dict(db.execute("SELECT id, host FROM pages"))
        out, anchors, inl = defaultdict(set), defaultdict(list), defaultdict(int)
        for src, dst, anchor in db.execute("SELECT src, dst, anchor FROM links"):
            d = ids.get(dst)
            if d and d != src and src in hosts:
                if d not in out[src]:
                    out[src].add(d)
                    inl[d] += 1
                if anchor and len(anchors[d]) < 60:
                    anchors[d].append(anchor)
    n = len(ids)
    if not n:
        return
    pr = {i: 1.0 / n for i in ids.values()}
    for _ in range(iters):
        dangling = sum(pr[i] for i in pr if not out.get(i))
        new = {i: (1 - damping) / n + damping * dangling / n for i in pr}
        for s, ds in out.items():
            share = damping * pr[s] / len(ds)
            for d in ds:
                new[d] += share
        delta = sum(abs(new[i] - pr[i]) for i in pr)
        pr = new
        if delta < 1e-7:
            break
    with lock:
        db.executemany("UPDATE pages SET rank=?, inlinks=? WHERE id=?", [(pr[i] * n, inl.get(i, 0), i) for i in pr])
        for pid, texts in anchors.items():
            uniq = list(dict.fromkeys(t for t in texts if t))
            db.execute("UPDATE fts SET anchors=? WHERE rowid=?", (" | ".join(uniq)[:3000], pid))
        db.commit()
    log(f"Classement calculé pour {n} pages.")


# ───────────────────────── Recherche ─────────────────────────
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
    if len(f) >= 5 and f[-1] in "sx":     # pluriels simples : ordinateurs -> ordinateur*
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
        cands = db.execute("SELECT term, doc FROM vocab WHERE term >= ? AND term < ? AND length(term) BETWEEN ? AND ?",
                           (f[0], f[0] + "\uffff", len(f) - 2, len(f) + 2)).fetchall()
        freq = dict(cands)
        best = difflib.get_close_matches(f, list(freq), n=5, cutoff=0.78)
        if best and not any(c.startswith(f) for c in freq):
            best.sort(key=lambda c: (-difflib.SequenceMatcher(None, f, c).ratio(), -freq[c]))
            fixed.append(best[0])
            changed = True
        else:
            fixed.append(t)
    if not changed:
        return None
    s = " ".join('"' + " ".join(p) + '"' for p in P["phrases"])
    s = (s + " " + " ".join(fixed)).strip()
    s += "".join(" -" + n for n in P["neg"])
    if P["site"]:
        s += " site:" + P["site"]
    return s


SQL = """SELECT p.id, p.url, p.host, p.title, p.description, p.rank,
  bm25(fts, 10.0, 4.0, 1.0, 3.0, 2.5) AS s,
  snippet(fts, 2, char(2), char(3), '…', 30) AS snip
  FROM fts JOIN pages p ON p.id = fts.rowid WHERE fts MATCH ? {where} ORDER BY s LIMIT 400"""


def search(db, q, page=1, lock=None, _retry=False):
    t0 = time.perf_counter()
    lock = lock or threading.RLock()
    P = parse_query(q)
    res = {"q": q, "page": page, "total": 0, "results": [], "suggestion": None, "partial": False, "corrected": None}
    where, args = "", []
    if P["site"]:
        where = "AND (p.host = ? OR p.host LIKE ?)"
        args = [P["site"], "%." + P["site"]]
    with lock:
        match = build_match(P)
        if match:
            rows = _run(db, SQL.format(where=where), [match] + args)
            if not rows and len(P["terms"]) > 1:
                rows = _run(db, SQL.format(where=where), [build_match(P, "OR")] + args)
                res["partial"] = bool(rows)
        elif P["site"]:
            rows = db.execute("SELECT id,url,host,title,description,rank,0,'' FROM pages p WHERE 1 " + where +
                              " ORDER BY rank DESC LIMIT 400", args).fetchall()
        else:
            rows = []
        res["suggestion"] = spell(db, P) if P["terms"] else None
    if not rows and res["suggestion"] and not _retry:
        r2 = search(db, res["suggestion"], page, lock, _retry=True)   # comme Google : on corrige d'office
        r2.update(q=q, corrected=res["suggestion"], suggestion=None)
        return r2

    qwords = {fold(w) for w in P["terms"]} | {fold(w) for p in P["phrases"] for w in p}
    scored = []
    for pid, url, host, title, desc, rank, s, snip in rows:
        rel = -s if s else 1.0
        score = rel * (1 + 0.35 * math.log1p(max(rank or 0, 0)))
        tw = set(WORD.findall(fold(title or "")))
        if qwords and qwords <= tw:
            score *= 1.25
        path = urlsplit(url).path
        if path in ("", "/"):
            score *= 1.1
        score /= 1 + 0.04 * path.count("/")
        if "\x02" not in (snip or "") and desc:
            snip = desc
        scored.append((score, {"url": url, "host": host, "title": title or url, "snippet": snip or desc or ""}))
    scored.sort(key=lambda x: -x[0])

    # diversité : 2 résultats max par site avant de laisser passer les suivants
    first, later, per = [], [], defaultdict(int)
    for _, r in scored:
        per[r["host"]] += 1
        (first if per[r["host"]] <= 2 else later).append(r)
    ordered = first + later
    res["total"] = len(ordered)
    res["pages"] = max(1, math.ceil(len(ordered) / PER_PAGE))
    page = min(max(1, page), res["pages"])
    res["page"] = page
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
    lock = lock or threading.RLock()
    fq = fold(q)
    with lock:
        past = [r[0] for r in db.execute("SELECT q FROM queries ORDER BY n DESC, last DESC LIMIT 300") if fold(r[0]).startswith(fq) and fold(r[0]) != fq][:4]
        words = q.split()
        last = fold(words[-1]) if words and not q.endswith(" ") else ""
        comp = []
        if len(last) >= 2:
            head = " ".join(words[:-1])
            comp = [(head + " " + t).strip() for (t,) in db.execute(
                "SELECT term FROM vocab WHERE term >= ? AND term < ? AND term <> ? ORDER BY doc DESC LIMIT 6",
                (last, last + "\uffff", last))]
        titles = []
        if len(fq) >= 3:
            m = build_match({"phrases": [], "neg": [], "site": None, "terms": WORD.findall(q)})
            if m:
                titles = [r[0] for r in _run(db, "SELECT p.title FROM fts JOIN pages p ON p.id=fts.rowid WHERE fts MATCH ? "
                                                 "ORDER BY bm25(fts, 10.0, 1.0, 0.1, 1.0, 0.5) LIMIT 4", ["title : " + m])]
    seen, out = set(), []
    for s in past + comp + titles:
        k = fold(s)
        if k not in seen and k != fq:
            seen.add(k)
            out.append(s)
    return out[:8]


def log_query(db, q, lock):
    with lock:
        db.execute("INSERT INTO queries(q,n,last) VALUES(?,1,?) ON CONFLICT(q) DO UPDATE SET n=n+1, last=excluded.last",
                   (q[:200], time.time()))
        db.commit()


def stats(db, lock=None):
    lock = lock or threading.RLock()
    with lock:
        pages, hosts = db.execute("SELECT COUNT(*), COUNT(DISTINCT host) FROM pages").fetchone()
        st = dict(db.execute("SELECT state, COUNT(*) FROM frontier GROUP BY state").fetchall())
        top = db.execute("SELECT host, COUNT(*) c FROM pages GROUP BY host ORDER BY c DESC LIMIT 12").fetchall()
    size = sum(os.path.getsize(p) for p in (DB_PATH, DB_PATH + "-wal") if os.path.exists(p))
    return {"pages": pages, "hosts": hosts, "pending": st.get(0, 0) + st.get(1, 0), "skipped": st.get(3, 0),
            "db_mb": round(size / 1e6, 1), "top_hosts": top}


# ───────────────────────── Export statique (GitHub Pages) ─────────────────────────
def export_static(db, out, max_chars=4000):
    os.makedirs(out, exist_ok=True)
    rows = db.execute("SELECT p.url, p.title, p.description, f.body, p.rank FROM pages p JOIN fts f ON f.rowid = p.id "
                      "ORDER BY p.rank DESC").fetchall()
    docs = [[u, t or u, d or "", (b or "")[:max_chars], round(r or 1, 3)] for u, t, d, b, r in rows]
    data = {"generated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "docs": docs}
    with open(os.path.join(out, "data.json"), "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    with open(os.path.join(WEB_DIR, "static.html"), encoding="utf-8") as f:
        page = f.read()
    with open(os.path.join(out, "index.html"), "w", encoding="utf-8") as f:
        f.write(page)
    open(os.path.join(out, ".nojekyll"), "w").close()
    size = os.path.getsize(os.path.join(out, "data.json")) / 1e6
    print(f"Site statique prêt dans {out}/ : {len(docs)} pages, data.json = {size:.1f} Mo")


# ───────────────────────── Serveur web ─────────────────────────
class App:
    def __init__(self):
        self.db = connect()
        self.lock = threading.RLock()
        self.crawler = None
        self.logs = deque(maxlen=200)

    def log(self, msg):
        line = time.strftime("%H:%M:%S ") + msg
        self.logs.append(line)
        print(line, flush=True)

    def start_crawl(self, seeds, **opts):
        if self.crawler and self.crawler.running:
            n = self.crawler.add_seeds(seeds)
            return f"{n} URL ajoutées à l'exploration en cours"
        c = Crawler(self.db, log=self.log, **opts)
        c.lock = self.lock
        if seeds:
            c.add_seeds(seeds)
        else:   # reprendre : autoriser les sites déjà connus
            with self.lock:
                c.allowed = {h for (h,) in self.db.execute("SELECT DISTINCT host FROM frontier")}
        self.crawler = c
        threading.Thread(target=c.run, daemon=True).start()
        return "Exploration lancée"


APP = None


class Handler(BaseHTTPRequestHandler):
    server_version = "Fouine/1.0"

    def log_message(self, *a):
        pass

    def _json(self, obj, code=200):
        data = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        u = urlsplit(self.path)
        qs = {k: v[0] for k, v in parse_qs(u.query).items()}
        try:
            if u.path == "/api/search":
                q = qs.get("q", "").strip()[:300]
                page = int(qs.get("p", "1") or 1) if qs.get("p", "1").isdigit() else 1
                r = search(APP.db, q, page, APP.lock)
                if q and page == 1:
                    log_query(APP.db, q, APP.lock)
                return self._json(r)
            if u.path == "/api/suggest":
                return self._json(suggest(APP.db, qs.get("q", "")[:100], APP.lock))
            if u.path == "/api/stats":
                s = stats(APP.db, APP.lock)
                c = APP.crawler
                s["crawl"] = {"running": bool(c and c.running), "indexed": c.indexed if c else 0,
                              "errors": c.errors if c else 0, "max": c.max_pages if c else 0}
                s["logs"] = list(APP.logs)[-40:]
                return self._json(s)
            return self._static(u.path)
        except Exception as e:
            return self._json({"error": str(e)}, 500)

    def do_POST(self):
        # en-tête personnalisé obligatoire : bloque les requêtes venant d'autres sites (CSRF)
        if self.headers.get("X-Fouine") != "1":
            return self._json({"error": "interdit"}, 403)
        n = int(self.headers.get("Content-Length") or 0)
        try:
            body = json.loads(self.rfile.read(min(n, 100_000)) or b"{}")
        except json.JSONDecodeError:
            return self._json({"error": "JSON invalide"}, 400)
        if self.path == "/api/crawl":
            seeds = [s.strip() for s in body.get("seeds", []) if isinstance(s, str) and s.strip()][:200]
            clamp = lambda v, lo, hi, d: max(lo, min(hi, int(v))) if str(v).isdigit() else d
            msg = APP.start_crawl(seeds, max_pages=clamp(body.get("max_pages"), 1, 100000, 300),
                                  max_depth=clamp(body.get("max_depth"), 0, 10, 3),
                                  same_host=bool(body.get("same_host", True)),
                                  workers=clamp(body.get("workers"), 1, 32, 6))
            return self._json({"ok": True, "message": msg})
        if self.path == "/api/crawl/stop":
            if APP.crawler:
                APP.crawler.stop()
            return self._json({"ok": True})
        if self.path == "/api/rank":
            threading.Thread(target=compute_rank, args=(APP.db, APP.lock, APP.log), daemon=True).start()
            return self._json({"ok": True})
        return self._json({"error": "introuvable"}, 404)

    def _static(self, path):
        path = "/index.html" if path in ("", "/") else path
        full = os.path.realpath(os.path.join(WEB_DIR, path.lstrip("/")))
        if not full.startswith(os.path.realpath(WEB_DIR)) or not os.path.isfile(full):
            full = os.path.join(WEB_DIR, "index.html")   # routage côté client
        with open(full, "rb") as f:
            data = f.read()
        self.send_response(200)
        self.send_header("Content-Type", (mimetypes.guess_type(full)[0] or "application/octet-stream") + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(data)


# ───────────────────────── Ligne de commande ─────────────────────────
def main():
    global APP
    ap = argparse.ArgumentParser(description="Fouine — moteur de recherche indépendant")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("crawl", help="explorer et indexer des sites")
    c.add_argument("seeds", nargs="*", help="URL de départ (vide = reprendre la file)")
    c.add_argument("--max-pages", type=int, default=300)
    c.add_argument("--max-depth", type=int, default=3)
    c.add_argument("--workers", type=int, default=6)
    c.add_argument("--delay", type=float, default=1.0, help="secondes entre 2 requêtes sur un même site")
    c.add_argument("--open-web", action="store_true", help="suivre aussi les liens vers d'autres sites")
    c.add_argument("--file", help="fichier texte avec une URL par ligne")
    c.add_argument("--refresh", type=float, default=0, help="revisiter les pages plus vieilles que N jours")
    e = sub.add_parser("export", help="générer un site statique (GitHub Pages)")
    e.add_argument("out", nargs="?", default="_site")
    e.add_argument("--max-chars", type=int, default=4000, help="texte gardé par page (taille du site)")
    s = sub.add_parser("serve", help="lancer l'interface web")
    s.add_argument("--port", type=int, default=8080)
    s.add_argument("--host", default="127.0.0.1", help="0.0.0.0 pour l'ouvrir au réseau local")
    q = sub.add_parser("search", help="chercher depuis le terminal")
    q.add_argument("query", nargs="+")
    q.add_argument("-p", "--page", type=int, default=1)
    sub.add_parser("stats", help="état de l'index")
    sub.add_parser("rank", help="recalculer le PageRank")
    a = ap.parse_args()

    if a.cmd == "crawl":
        db = connect()
        seeds = list(a.seeds)
        if a.file:
            with open(a.file, encoding="utf-8") as f:
                seeds += [l.strip() for l in f if l.strip() and not l.startswith("#")]
        cr = Crawler(db, workers=a.workers, delay=a.delay, max_pages=a.max_pages,
                     max_depth=a.max_depth, same_host=not a.open_web)
        if a.refresh:
            n = db.execute("UPDATE frontier SET state=0 WHERE url IN (SELECT url FROM pages WHERE fetched_at < ?)",
                           (time.time() - a.refresh * 86400,)).rowcount
            db.commit()
            print(f"{n} pages à rafraîchir")
        if seeds:
            cr.add_seeds(seeds)
        else:
            cr.allowed = {h for (h,) in db.execute("SELECT DISTINCT host FROM frontier")}
        try:
            cr.run()
        except KeyboardInterrupt:
            cr.stop()
            print("\nArrêt demandé…")
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.close()
    elif a.cmd == "export":
        export_static(connect(), a.out, a.max_chars)
    elif a.cmd == "serve":
        APP = App()
        srv = ThreadingHTTPServer((a.host, a.port), Handler)
        st = stats(APP.db)
        print(f"Fouine prêt : http://{'127.0.0.1' if a.host == '0.0.0.0' else a.host}:{a.port}  "
              f"({st['pages']} pages, {st['hosts']} sites)  — Ctrl+C pour arrêter")
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            if APP.crawler:
                APP.crawler.stop()
            print("\nÀ plus !")
    elif a.cmd == "search":
        r = search(connect(), " ".join(a.query), a.page)
        print(f"{r['total']} résultats ({r['ms']} ms)" + (f" — essayez : {r['suggestion']}" if r["suggestion"] else "")
              + (f" — résultats pour : {r['corrected']}" if r.get("corrected") else ""))
        for i, x in enumerate(r["results"], 1 + (r["page"] - 1) * PER_PAGE):
            snip = x["snippet"].replace("\x02", "\033[1m").replace("\x03", "\033[0m")
            print(f"\n{i}. \033[94m{x['title']}\033[0m\n   \033[32m{x['url']}\033[0m\n   {snip[:260]}")
    elif a.cmd == "stats":
        print(json.dumps(stats(connect()), ensure_ascii=False, indent=2))
    elif a.cmd == "rank":
        compute_rank(connect())


if __name__ == "__main__":
    main()
