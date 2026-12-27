#!/usr/bin/python3
# -*- coding: utf-8 -*-
"""
fnm-lite — 飞牛影视轻量在线源扩展

只做一件事：把苹果 CMS V10 订阅源的搜索结果塞进飞牛影视原生搜索，
点开用飞牛自带播放器播放。不含分类库、豆瓣榜单、网盘、小雅、JS 蜘蛛、
VIP 源、管理台等重功能。

原理（可逆）：
  官方后端监听 /var/run/trim_media.sock；本程序把它改名为
  trim_media.real.sock 保管，自己在原路径监听，按需转发给官方后端，
  只在搜索/详情/播放几条路径上注入在线结果。退出/卸载时把 socket 还原。

零第三方依赖：仅用 Python 标准库（asyncio + ssl + urllib + gzip）。
"""

import asyncio
import gzip
import hashlib
import json
import os
import re
import signal
import ssl
import sys
import time
import traceback
import urllib.parse

# ---------------------------------------------------------------------------
# 路径与常量
# ---------------------------------------------------------------------------
RUN_DIR = "/usr/local/fnm_lite"          # 运行/配置/数据目录
CONF_DIR = os.path.join(RUN_DIR, "conf")
DATA_DIR = os.path.join(RUN_DIR, "data")
LOG_FILE = os.path.join(RUN_DIR, "fnm.log")
SOCK = "/var/run/trim_media.sock"
REAL_SOCK = "/var/run/trim_media.real.sock"

CONF_FILE = os.path.join(CONF_DIR, "config.json")     # {sub_url, sites:[...], updated}
REGISTRY_FILE = os.path.join(DATA_DIR, "registry.json")  # guid -> rec
CATALOG_FILE = os.path.join(DATA_DIR, "catalog.json")   # 订阅分类 -> 在线媒体库
BROWSE_FILE = os.path.join(DATA_DIR, "browse.json")     # 各库内容缓存（落盘，重启秒开）
POSTER_CACHE = os.path.join(DATA_DIR, "poster")
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/122.0 Safari/537.36")
ONLINE_TIMEOUT = 12.0
SEARCH_TTL = 60.0            # 搜索缓存秒数
GUID_RE = re.compile(r"\bon[a-z0-9]{30}\b")

_SSL_CTX = ssl.create_default_context()
_SSL_CTX.check_hostname = False
_SSL_CTX.verify_mode = ssl.CERT_NONE

# 运行时状态
REGISTRY = {}                # guid -> rec（在线条目）
_SEARCH_CACHE = {}           # 关键词 -> (ts, [items])
_SEARCH_INFLIGHT = {}        # 关键词 -> asyncio.Task（同词去重，防前台重复请求打爆源站）
_SUB_CACHE = {"ts": 0.0, "sites": []}
_CONFIG = {"sub_url": "", "sites": [], "updated": 0}
_UPSTREAM_SESSION = None     # aiohttp-free：用 asyncio stream 池，见 http_get
CATALOG = {}                 # lib_key -> {"sources":[{site,api,referer,tid,tname}]}
_CATALOG_TS = 0.0
_BROWSE_CACHE = {}           # lib_key -> (ts, [items], total)
_BROWSE_INFLIGHT = {}        # lib_key -> asyncio.Task（同库并发去重，防穿透）
_IMG_CACHE = {}              # url -> (ts, ctype, body) 图片内存缓存
_IMG_INFLIGHT = {}           # url -> asyncio.Task（同图并发去重）
_CATALOG_TASK = None
_PREHEAT_BUSY = False        # 启动预热 6 库进行中（发现与预热错峰，防并发风暴）

# 在线媒体库：按分类聚合订阅源，注入飞牛侧栏（每个库 = 侧栏一个入口）
LIB_SPECS = [
    ("movie",   "在线电影", "Movie"),
    ("tv",      "在线剧集", "TV"),
    ("variety", "在线综艺", "TV"),
    ("anime",   "在线动漫", "TV"),
    ("short",   "在线短剧", "TV"),
    ("other",   "在线其他", "Movie"),
]
LIB_BY_KEY = {k: (n, c) for k, n, c in LIB_SPECS}
LIB_GUIDS = {k: "on" + hashlib.md5(("fnm-lite-lib-" + k).encode()).hexdigest()[:30]
             for k, _n, _c in LIB_SPECS}
GUID_TO_LIB = {g: k for k, g in LIB_GUIDS.items()}
# 分类名 -> 库，按顺序匹配（先具体后笼统）
CAT_KEYWORDS = [
    ("short",   ("短剧", "都市", "仙侠", "恋爱", "爽文", "逆袭", "甜宠")),
    ("anime",   ("动漫", "动画", "漫剧")),
    ("variety", ("综艺",)),
    ("tv",      ("剧",)),
    ("movie",   ("电影", "影片", "片")),
]


def log(*a):
    try:
        line = time.strftime("%F %T") + " " + " ".join(str(x) for x in a)
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def now_ms():
    return int(time.time() * 1000)


def load_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, obj):
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False)
        os.replace(tmp, path)
    except Exception as e:
        log("save_json err", path, repr(e)[:100])


# ---------------------------------------------------------------------------
# 极简异步 HTTP 客户端（标准库）
# ---------------------------------------------------------------------------
class HttpResult:
    __slots__ = ("status", "headers", "body")

    def __init__(self, status, headers, body):
        self.status = status
        self.headers = headers
        self.body = body


def _parse_headers(lines):
    hdrs = {}
    for ln in lines:
        if b":" in ln:
            k, v = ln.split(b":", 1)
            hdrs[k.decode("latin-1").strip().lower()] = v.decode("latin-1").strip()
    return hdrs


async def _read_chunked(reader):
    out = bytearray()
    while True:
        line = await reader.readline()
        if not line:
            break
        size = int(line.split(b";", 1)[0].strip(), 16)
        if size == 0:
            # 消耗尾部
            while True:
                t = await reader.readline()
                if not t or t in (b"\r\n", b"\n"):
                    break
            break
        data = await reader.readexactly(size)
        out.extend(data)
        await reader.readexactly(2)  # CRLF
    return bytes(out)


async def http_get(url, headers=None, timeout=ONLINE_TIMEOUT, follow=5):
    """标准库异步 GET，支持 http/https、重定向、chunked、gzip。"""
    headers = dict(headers or {})
    hdrs = {"User-Agent": headers.get("User-Agent", UA), "Accept": "*/*"}
    for k, v in headers.items():
        if k.lower() in ("referer", "range", "host", "accept-encoding"):
            hdrs[k] = v
    hdrs.setdefault("Accept-Encoding", "gzip")

    for _ in range(follow + 1):
        u = urllib.parse.urlsplit(url)
        if u.scheme not in ("http", "https"):
            raise ValueError("bad scheme " + u.scheme)
        host = u.hostname
        port = u.port or (443 if u.scheme == "https" else 80)
        path = u.path or "/"
        if u.query:
            path += "?" + u.query
        writer = None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port,
                                        ssl=_SSL_CTX if u.scheme == "https" else None,
                                        server_hostname=host if u.scheme == "https" else None),
                timeout=timeout)
            h = "Host: %s\r\n" % (host if port in (80, 443) else "%s:%d" % (host, port))
            req = "GET %s HTTP/1.1\r\n%s%s\r\n\r\n" % (
                path, h, "".join("%s: %s\r\n" % (k, v) for k, v in hdrs.items()))
            writer.write(req.encode("latin-1"))
            await asyncio.wait_for(writer.drain(), timeout=timeout)

            status_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
            parts = status_line.split(None, 2)
            status = int(parts[1]) if len(parts) >= 2 else 0
            raw_hdrs = []
            while True:
                ln = await asyncio.wait_for(reader.readline(), timeout=timeout)
                if not ln or ln in (b"\r\n", b"\n"):
                    break
                raw_hdrs.append(ln.rstrip(b"\r\n"))
            rh = _parse_headers(raw_hdrs)
            if status in (301, 302, 303, 307, 308) and rh.get("location"):
                loc = rh["location"]
                if loc.startswith("/"):
                    loc = "%s://%s%s" % (u.scheme, host + ("" if port in (80, 443) else ":%d" % port), loc)
                url = loc
                continue
            te = rh.get("transfer-encoding", "").lower()
            if "chunked" in te:
                body = await asyncio.wait_for(_read_chunked(reader), timeout=timeout)
            elif "content-length" in rh:
                body = await asyncio.wait_for(reader.readexactly(int(rh["content-length"])), timeout=timeout)
            else:
                body = await asyncio.wait_for(reader.read(), timeout=timeout)
            if rh.get("content-encoding", "").lower() == "gzip":
                try:
                    body = gzip.decompress(body)
                except Exception:
                    pass
            return HttpResult(status, rh, body)
        finally:
            if writer is not None:
                try:
                    writer.close()
                except Exception:
                    pass
    raise RuntimeError("too many redirects")


# ---------------------------------------------------------------------------
# 订阅解析：兼容 tv-config 的 api_site 字典 / sites 数组 / Base58
# ---------------------------------------------------------------------------
_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def base58_decode(s):
    s = (s or "").strip()
    n = 0
    for ch in s:
        if ch not in _B58:
            raise ValueError("bad base58 char")
        n = n * 58 + _B58.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8 or 1, "big")
    pad = 0
    for ch in s:
        if ch == "1":
            pad += 1
        else:
            break
    return b"\x00" * pad + raw


def _normalize_sites(obj):
    """把订阅 JSON 归一化成 [{name, api, referer}]。"""
    sites = []
    if not isinstance(obj, dict):
        return sites
    api_site = obj.get("api_site")
    if isinstance(api_site, dict):
        items = api_site.values()
    elif isinstance(api_site, list):
        items = api_site
    elif isinstance(obj.get("sites"), list):
        items = obj["sites"]
    else:
        return sites
    for it in items:
        if not isinstance(it, dict):
            continue
        api = str(it.get("api") or "").strip()
        if not api.startswith("http"):
            continue
        name = str(it.get("name") or "").strip() or urllib.parse.urlsplit(api).netloc
        detail = str(it.get("detail") or it.get("url") or "").strip()
        referer = detail if detail.startswith("http") else (
            "%s://%s/" % (urllib.parse.urlsplit(api).scheme,
                          urllib.parse.urlsplit(api).netloc))
        sites.append({"name": name, "api": api, "referer": referer})
    return sites


def parse_subscription_text(text):
    """订阅原文 -> sites 列表；支持 JSON / JSONC / Base58 包装。"""
    text = (text or "").strip()
    if not text:
        return []
    candidates = [text]
    # 尝试 Base58
    try:
        if all(c in _B58 for c in text) and len(text) > 40:
            candidates.append(base58_decode(text).decode("utf-8", "replace"))
    except Exception:
        pass
    for cand in candidates:
        # JSONC：去 // 和 /* */ 注释（粗略）
        cleaned = re.sub(r"/\*.*?\*/", "", cand, flags=re.S)
        cleaned = re.sub(r"(?m)^\s*//.*$", "", cleaned)
        try:
            obj = json.loads(cleaned)
            sites = _normalize_sites(obj)
            if sites:
                return sites
        except Exception:
            continue
    return []


async def refresh_subscription(force=False):
    """按配置的 sub_url 刷新站点；失败则沿用上次成功结果。"""
    global _CONFIG
    now = time.time()
    if not force and now - _SUB_CACHE["ts"] < 300 and _SUB_CACHE["sites"]:
        return _SUB_CACHE["sites"]
    url = _CONFIG.get("sub_url") or ""
    sites = []
    if url.startswith("http"):
        try:
            r = await http_get(url, timeout=15)
            if r.status == 200:
                sites = parse_subscription_text(r.body.decode("utf-8", "replace"))
        except Exception as e:
            log("sub fetch err", repr(e)[:120])
    if not sites and _CONFIG.get("sites"):
        sites = _CONFIG["sites"]
    if sites:
        _SUB_CACHE["ts"] = now
        _SUB_CACHE["sites"] = sites
        save_json(CONF_FILE, _CONFIG)
    return sites


# ---------------------------------------------------------------------------
# 分类发现 + 在线媒体库（飞牛侧栏入口）
# ---------------------------------------------------------------------------
def classify_type(name):
    """苹果 CMS 的 type_name -> 在线库 key。"""
    n = str(name or "")
    for key, kws in CAT_KEYWORDS:
        if any(k in n for k in kws):
            return key
    return "other"


def _cms_list_url(site, page=1, tid=None):
    sep = "&" if "?" in site["api"] else "?"
    if tid is None:
        return "%s%sac=videolist&pg=%d" % (site["api"], sep, page)
    return "%s%sac=videolist&t=%s&pg=%d" % (site["api"], sep, tid, page)


async def discover_catalog(force=False):
    """并发探测订阅源首页列表，按 type_id/type_name 生成在线媒体库。

    苹果 CMS V10 的 videolist 每条都带 type_id/type_name，直接从最新两页
    统计即可，不需要站点支持额外的分类接口。结果落盘，24h 刷新一次。
    外层只管缓存与并发去重；同一时刻只允许一轮全站发现（6 个库并发预热
    时若各自触发全站探测，源站会被打爆——实测 sites ok 2/28）。
    """
    global _CATALOG_TS, CATALOG, _CATALOG_TASK
    if not force and CATALOG and time.time() - _CATALOG_TS < 86400:
        return CATALOG
    saved = load_json(CATALOG_FILE, {})
    if not force and saved.get("catalog") and time.time() - saved.get("ts", 0) < 86400:
        CATALOG = saved["catalog"]
        _CATALOG_TS = saved.get("ts", 0)
        return CATALOG
    # 同一时刻只跑一轮发现，其余等待复用结果
    if _CATALOG_TASK and not _CATALOG_TASK.done():
        return await asyncio.shield(_CATALOG_TASK)
    task = asyncio.ensure_future(_discover_impl(saved))
    _CATALOG_TASK = task
    try:
        return await asyncio.shield(task)
    finally:
        if _CATALOG_TASK is task:
            _CATALOG_TASK = None


async def _discover_impl(saved):
    global _CATALOG_TS, CATALOG
    sites = _SUB_CACHE.get("sites") or []   # 探测全部源站（大订阅如 full 69 站）
    if not sites:
        return CATALOG

    while _PREHEAT_BUSY:
        # 启动预热正并发狂拉源站；此时再叠一轮全站发现会把源站打爆
        # （实测 26/28 全失败）。等预热收尾再发现，错峰。
        await asyncio.sleep(1)
    sem = asyncio.Semaphore(12)
    failed = []

    async def one_site(site):
        found = {}
        async with sem:
            for pg in (1, 2):
                for attempt in (0, 1):      # NAS 到部分源站不稳定，失败重试一次
                    try:
                        r = await http_get(_cms_list_url(site, pg),
                                           {"User-Agent": UA,
                                            "Referer": site.get("referer", "")},
                                           timeout=10)
                        if r.status != 200:
                            continue
                        lst = _parse_cms(r.body).get("list") or []
                        if not lst and pg == 1 and attempt == 0:
                            continue        # 首页空列表也重试一次
                        for it in lst:
                            tid = str(it.get("type_id") or "").strip()
                            tn = str(it.get("type_name") or "").strip()
                            if tid and tn:
                                found[tid] = tn
                        break
                    except Exception:
                        continue
        if not found:
            failed.append(str(site.get("name") or "?"))
        return site, found

    results = await asyncio.gather(*[one_site(s) for s in sites])
    cat = {k: {"sources": []} for k, _n, _c in LIB_SPECS}
    for site, found in results:
        for tid, tn in found.items():
            key = classify_type(tn)
            cat[key]["sources"].append({
                "site": site["name"], "api": site["api"],
                "referer": site.get("referer", ""),
                "tid": tid, "tname": tn,
            })
    for k in cat:
        seen = set()
        uniq = []
        for s in cat[k]["sources"]:
            kk = (s["site"], s["tid"])
            if kk in seen:
                continue
            seen.add(kk)
            uniq.append(s)
        cat[k]["sources"] = uniq[:10]
    # 防回退：发现结果大幅变差（被并发预热打死/网络抖动）时，
    # 沿用旧目录，不覆盖 catalog.json —— 数字不允许越刷越少。
    # 判据用「当前订阅站点 ⊆ 旧目录站点」而非集合相等：旧目录可能是
    # 更大订阅（如 full 69 站）时代写的，集合相等会让防回退永远失配，
    # 坏发现直接覆盖（实测 short:0/other:0 落盘事故）。
    old = saved.get("catalog") or {}
    if old:
        old_sites = {s.get("site") for v in old.values()
                     for s in (v.get("sources") or [])}
        new_sites = {s.get("name") for s in sites}
        old_n = sum(len(v.get("sources") or []) for v in old.values())
        new_n = sum(len(v["sources"]) for v in cat.values())
        if old_n and new_n < old_n and new_sites <= old_sites:
            CATALOG = old
            _CATALOG_TS = time.time()
            log("discovery regressed %d -> %d combos, keep old catalog"
                % (old_n, new_n))
            return CATALOG
    CATALOG = cat
    _CATALOG_TS = time.time()
    save_json(CATALOG_FILE, {"ts": _CATALOG_TS, "catalog": cat})
    log("catalog discovered:", {k: len(v["sources"]) for k, v in cat.items()},
        "| sites ok %d/%d" % (len(sites) - len(set(failed)), len(sites)),
        "| failed:", "、".join(sorted(set(failed))[:15]) if failed else "无")
    return CATALOG


async def _do_browse(lib_key):
    """真正拉取整库内容（调用方已保证缓存未命中）。"""
    catalog = await discover_catalog()
    sources = (catalog.get(lib_key) or {}).get("sources") or []
    hit0 = _BROWSE_CACHE.get(lib_key)
    if not sources:
        # 该库当前无来源（坏发现/订阅切换瞬间）：绝不能用空数据覆盖好缓存
        if hit0:
            return hit0[1], hit0[2]
        return [], 0

    sem = asyncio.Semaphore(8)

    async def pull(src):
        got = []
        async with sem:
            for pg in (1, 2, 3):
                try:
                    r = await http_get(_cms_list_url(src, pg, src["tid"]),
                                       {"User-Agent": UA,
                                        "Referer": src["referer"]}, timeout=10)
                    if r.status != 200:
                        break
                    lst = _parse_cms(r.body).get("list") or []
                    if not lst:
                        break
                    for it in lst:
                        got.append((src, it))
                except Exception:
                    break
        return got

    groups = await asyncio.gather(*[pull(s) for s in sources])
    items = []
    seen = set()
    for group in groups:
        for src, it in group:
            vid = str(it.get("vod_id") or "")
            if not vid:
                continue
            guid = make_guid(src["site"], vid)
            if guid in seen:
                continue
            seen.add(guid)
            eps = parse_episodes(it.get("vod_play_url") or "")
            if not eps:
                det = await cms_detail(src, vid)
                if det:
                    it = {**it, **det}
                    eps = parse_episodes(det.get("vod_play_url") or "")
            if not eps:
                continue
            rec = {
                "title": (it.get("vod_name") or "").strip(),
                "overview": strip_html(it.get("vod_content") or ""),
                "pic": (it.get("vod_pic") or "").strip(),
                "site": src["site"],
                "display": "%s · %s" % (src["site"], src["tname"]),
                "referer": src["referer"],
                "remarks": (it.get("vod_remarks") or "").strip(),
                "cat": src["tname"],
                "eps": eps, "resolved_at": int(time.time()),
            }
            REGISTRY[guid] = rec
            items.append(build_item(guid, rec))
    total = len(items)
    if not items:
        # 网络抖动拉了个空：有旧缓存就沿用；没有也绝不把空数据写进缓存
        # （否则 2h TTL 内即使源站恢复也一直是「无数据」——实测 variety
        # 被空缓存固化）。空结果不落盘，下次请求直接重试。
        if hit0:
            log("browse", lib_key, "got 0 items, keep old cache", len(hit0[1]))
            return hit0[1], hit0[2]
        log("browse", lib_key, "got 0 items, no old cache, retry next time")
        return [], 0
    _BROWSE_CACHE[lib_key] = (time.time(), items, total)
    _save_browse_cache()
    if items:
        save_json(REGISTRY_FILE, REGISTRY)
    log("browse", lib_key, "->", total, "items")
    return items, total


def _save_browse_cache():
    """把各库内容缓存落盘，重启后立即可用（切换菜单不再缓慢重拉）。"""
    try:
        save_json(BROWSE_FILE, {k: {"ts": v[0], "items": v[1], "total": v[2]}
                                for k, v in _BROWSE_CACHE.items()})
    except Exception as e:
        log("save browse cache err", repr(e)[:100])


async def browse_catalog(lib_key):
    """返回 (items, total)。缓存 30 分钟 + 落盘持久化 + 同库并发去重。"""
    hit = _BROWSE_CACHE.get(lib_key)
    if hit and time.time() - hit[0] < 7200:  # 2 小时内切菜单秒开，不再重拉
        return hit[1], hit[2]
    # 同一库并发只拉一次，其余等待复用（切换菜单连发请求不再穿透）
    inflight = _BROWSE_INFLIGHT.get(lib_key)
    if inflight and not inflight.done():
        return await asyncio.shield(inflight)
    task = asyncio.ensure_future(_do_browse(lib_key))
    _BROWSE_INFLIGHT[lib_key] = task
    try:
        return await asyncio.shield(task)
    finally:
        if _BROWSE_INFLIGHT.get(lib_key) is task:
            _BROWSE_INFLIGHT.pop(lib_key, None)


def lib_info(lib_key):
    """伪媒体库信息：mediadb/list 的列表项 + item/<库guid> 的详情。"""
    name, cat = LIB_BY_KEY.get(lib_key, (lib_key, "Movie"))
    hit = _BROWSE_CACHE.get(lib_key)
    items = hit[1] if hit else []
    covers = []
    for it in items:
        p = it.get("poster") or ""
        if p and p not in covers:
            covers.append(p)
        if len(covers) >= 6:
            break
    n = len(items)
    cover = covers[0] if covers else ""
    return {
        "guid": LIB_GUIDS[lib_key], "name": name, "title": name,
        "category": cat, "dir_list": [], "lan": "zh-CN",
        "auto_scrap_subtitle": 0, "include_adult": False,
        "subtitle_lan": "zh-CN", "poster": cover, "poster_type": 0,
        "posters": covers, "view_type": 0, "refresh_disabled": True,
        "prefer_local_nfo": 0, "skip_filesize": 1, "auto_progress_thumb": 0,
        "last_update_time": int(time.time()), "sort_num": 0,
        "type": cat, "number_of_episodes": n,
        "number_of_seasons": 1, "season_number": 0, "episode_number": 0,
        "overview": "", "vote_average": "0", "genres": [],
        "content_ratings": "", "runtime": 0, "is_favorite": 0,
        "is_watched": 0, "watched_ts": 0, "can_play": 1,
        "play_error": "", "parent_guid": "", "ancestor_guid": "",
        "ancestor_name": "", "ancestor_category": cat, "trim_id": "",
        "original_title": "", "play_item_guid": "", "duration": 0,
        "logic_type": 0, "backdrops": cover, "markedForDeletion": False,
        "media_stream": {"resolutions": ["1080p"], "audio_type": ["Stereo"],
                         "color_range_type": ["SDR"]},
    }


def fake_lib_list():
    return [lib_info(k) for k, _n, _c in LIB_SPECS]


# ---------------------------------------------------------------------------
# CMS 查询（苹果 CMS V10 标准）
# ---------------------------------------------------------------------------
def strip_html(s):
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", s or "")).strip()


def make_guid(site, vid):
    return "on" + hashlib.md5(("%s|%s" % (site, vid)).encode()).hexdigest()[:30]


def season_guid_of(guid):
    return "on" + hashlib.md5((guid + "|s1").encode()).hexdigest()[:30]


def episode_guid_of(guid, i):
    return "on" + hashlib.md5(("%s|ep%d" % (guid, i)).encode()).hexdigest()[:30]


def _looks_m3u8(url):
    if not url:
        return False
    u = url.lower().split("?")[0]
    if u.endswith((".m3u8", ".m3u")):
        return True
    if re.search(r"/share/|/detail|/vod/|/play/|/index\.html|/\w+\.html?$", u):
        return False
    return True


def parse_episodes(play_url):
    """vod_play_url: '集名$url#集名$url'，多线路 $$$ 分隔。返回主线各集。"""
    raw = (play_url or "").strip()
    if raw.startswith("http") and "$" not in raw:
        parts = [x.strip() for x in re.split(r"[#\n]+", raw) if x.strip()]
        if parts and all(x.startswith("http") and _looks_m3u8(x) for x in parts[:3]):
            return [{"name": "正片" if len(parts) == 1 else "第%d集" % (i + 1),
                     "url": x, "urls": [x]} for i, x in enumerate(parts)]
    groups = []
    playable = []
    for line in (play_url or "").split("$$$"):
        eps = []
        for part in line.split("#"):
            if "$" in part:
                name, url = part.split("$", 1)
                url = url.strip()
                if url.startswith("http"):
                    eps.append({"name": name.strip(), "url": url})
        if eps:
            groups.append(eps)
            if all(_looks_m3u8(e["url"]) for e in eps[:3]):
                playable.append(eps)
    if playable and groups and groups[0] is not playable[0]:
        groups.remove(playable[0])
        groups.insert(0, playable[0])
    if not groups:
        return []
    main = groups[0]
    for i, ep in enumerate(main):
        urls = [ep["url"]]
        for g in groups[1:]:
            if i < len(g) and g[i]["url"] not in urls:
                urls.append(g[i]["url"])
        ep["urls"] = urls
    for g in groups[1:]:
        for j in range(len(main), len(g)):
            main.append({"name": g[j].get("name", "第%d集" % (j + 1)),
                         "url": g[j]["url"], "urls": [g[j]["url"]]})
    return main


def _parse_cms(raw):
    txt = raw.decode("utf-8", "replace")
    try:
        return json.loads(txt)
    except Exception:
        pass
    # XML 兜底：<rss><list><video>
    try:
        import xml.etree.ElementTree as ET
        txt2 = re.sub(r"<!DOCTYPE[^>]*>", "", txt, flags=re.I)
        root = ET.fromstring(txt2)
        lst = []
        for v in root.iter("video"):
            d = {c.tag: (c.text or "") for c in list(v)}
            if d.get("vod_id"):
                lst.append(d)
        return {"code": 1, "list": lst}
    except Exception:
        return {}


async def cms_query(site, kw):
    sep = "&" if "?" in site["api"] else "?"
    url = "%s%sac=videolist&wd=%s" % (site["api"], sep, urllib.parse.quote(kw))
    hdrs = {"User-Agent": UA, "Referer": site.get("referer", ""), "Accept": "*/*"}
    r = await http_get(url, hdrs, timeout=ONLINE_TIMEOUT)
    if r.status != 200:
        return []
    return (_parse_cms(r.body).get("list") or [])


async def cms_detail(site, vid):
    if not vid:
        return None
    sep = "&" if "?" in site["api"] else "?"
    url = "%s%sac=detail&ids=%s" % (site["api"], sep, urllib.parse.quote(str(vid)))
    hdrs = {"User-Agent": UA, "Referer": site.get("referer", ""), "Accept": "*/*"}
    try:
        r = await http_get(url, hdrs, timeout=ONLINE_TIMEOUT)
        if r.status != 200:
            return None
        lst = _parse_cms(r.body).get("list") or []
        return lst[0] if lst else None
    except Exception:
        return None


# ---------------------------------------------------------------------------
# 构造飞牛 item 结构（字段来自 aimimang 实测契约）
# ---------------------------------------------------------------------------
def _item_poster(rec):
    u = (rec.get("pic") or "").strip()
    if not u.startswith("http"):
        return ""
    p = "/v/media/online/img?u=" + urllib.parse.quote(u, safe="")
    r = (rec.get("referer") or "").strip()
    if r.startswith("http"):
        p += "&r=" + urllib.parse.quote(r, safe="")
    return p


def _rec_display_site(rec):
    return str(rec.get("display") or rec.get("site") or "在线")


def build_item(guid, rec):
    eps = rec.get("eps") or []
    n = len(eps)
    series = rec.get("series")
    counts_tv = n > 1 or bool(rec.get("tv"))
    is_ep = bool(rec.get("episode_number"))
    is_season = bool(rec.get("season_marker"))
    if is_ep:
        typ = "Episode"
    elif is_season:
        typ = "Season"
    else:
        typ = "TV" if counts_tv else "Movie"
    poster = _item_poster(rec)
    parent = (season_guid_of(series) if (is_ep and series)
              else (series if is_season else ""))
    return {
        "guid": guid, "trim_id": "", "tv_title": "", "parent_title": "",
        "title": rec.get("title", ""),
        "original_title": rec.get("title", ""),
        "backdrops": poster, "posters": poster, "poster": poster,
        "poster_width": 400, "poster_height": 600,
        "vote_average": str(rec.get("vote") or "0"), "vote_count": 0,
        "year": rec.get("year") or 0,
        "release_date": rec.get("release_date") or "",
        "first_air_date": rec.get("release_date") or "",
        "genres": [], "tags": [], "content_ratings": "",
        "runtime": int(rec.get("runtime") or rec.get("duration")
                       or (2700 if is_ep else 5400)),
        "adult": 0, "logos": "", "still_path": "",
        "overview": (rec.get("overview", "") or ("" if eps else "该影片暂无可播放资源。")),
        "is_favorite": 0, "is_watched": 0, "watched_ts": 0,
        "season_number": 1 if (counts_tv or is_ep or is_season) else 0,
        "episode_number": int(rec.get("episode_number") or 0),
        "number_of_episodes": n if counts_tv else 0,
        "local_number_of_episodes": n if counts_tv else 0,
        "local_number_of_seasons": 1 if counts_tv else 0,
        "number_of_seasons": 1 if counts_tv else 0,
        "can_play": 0 if not eps else 1, "type": typ,
        "play_error": "" if eps else "暂无片源",
        "parent_guid": parent,
        "ancestor_guid": "", "ancestor_name": _rec_display_site(rec),
        "ancestor_category": "Movie" if typ == "Movie" else "TV",
        "play_item_guid": "", "logic_type": 0,
        "isDirectLinkEnabled": 0,
        "lan": "zh-CN", "imdb_id": "", "file_name": "", "ts": 0,
        "watched": 0, "status": "Returning" if counts_tv else "Ended",
        "single_child_guid": "" if is_season else guid,
        "media_guid": rec.get("mg") or ("onm" + guid[2:][:29]),
        "duration": int(rec.get("duration") or rec.get("runtime")
                        or (2700 if is_ep else 5400)),
        "media_stream": {"resolutions": ["1080p"],
                         "audio_type": ["Stereo"],
                         "color_range_type": ["SDR"]},
    }


def to_search_item(guid, rec):
    eps = rec.get("eps") or []
    n = len(eps)
    is_tv = n > 1 or bool(rec.get("tv"))
    remarks = _rec_display_site(rec)
    if rec.get("remarks"):
        remarks += " · " + rec["remarks"]
    return {
        "guid": guid, "lan": "zh-CN", "imdb_id": "", "tv_title": "",
        "parent_guid": "", "parent_title": "",
        "title": rec.get("title", ""),
        "type": "TV" if is_tv else "Movie",
        "genres": [], "poster": _item_poster(rec),
        "poster_width": 400, "poster_height": 600, "runtime": 0,
        "is_favorite": 0, "watched": 0, "watched_ts": 0,
        "vote_average": str(rec.get("vote") or "0"),
        "media_stream": {"resolutions": ["1080p"], "audio_type": None,
                         "color_range_type": None},
        "season_number": 1 if is_tv else 0,
        "episode_number": 1 if is_tv else 0,
        "number_of_seasons": 1 if is_tv else 0,
        "number_of_episodes": n if is_tv else 0,
        "local_number_of_seasons": 1 if is_tv else 0,
        "local_number_of_episodes": n if is_tv else 0,
        "status": "1", "overview": rec.get("overview", ""),
        "ancestor_guid": "", "ancestor_name": remarks,
        "ancestor_category": "TV" if is_tv else "Movie",
        "ts": 0, "duration": 0, "single_child_guid": "", "file_name": "",
    }


async def query_site(site, kw, sem):
    async with sem:
        try:
            data = await cms_query(site, kw)
        except Exception as e:
            log("query err", site.get("name"), repr(e)[:100])
            return []
    out = []
    for it in data:
        vid = str(it.get("vod_id") or "")
        if not vid:
            continue
        eps = parse_episodes(it.get("vod_play_url") or "")
        if not eps:
            det = await cms_detail(site, vid)
            if det:
                it = {**it, **det}
                eps = parse_episodes(det.get("vod_play_url") or "")
        if not eps:
            continue
        guid = make_guid(site["name"], vid)
        REC = {
            "title": (it.get("vod_name") or "").strip(),
            "overview": strip_html(it.get("vod_content") or ""),
            "pic": (it.get("vod_pic") or "").strip(),
            "site": site["name"], "display": site.get("display"),
            "referer": site.get("referer", ""),
            "remarks": (it.get("vod_remarks") or "").strip(),
            "eps": eps, "resolved_at": int(time.time()),
        }
        REGISTRY[guid] = REC
        out.append(to_search_item(guid, REC))
    return out


def _is_ime_intermediate(kw):
    """识别拼音输入法中间态。

    飞牛前端对搜索框的每个按键都发一次 search/list。中文输入法逐字上屏时，
    中间串（x / xia / xian'z / 现在jiu / 现在就chu'f）不是真实片名，若也去查
    28 个源站，逐字输入会放大成数百并发连接，把源站打爆、拖垮最后一次真实
    搜索（实测 8 次并发全部返回 0 条）。这些中间态直接跳过在线查询。
    """
    s = str(kw or "").strip()
    if not s:
        return True
    has_cn = bool(re.search(r"[\u4e00-\u9fff]", s))
    # 中文与字母混排 = 拼音未上屏（现在jiu、现在就chu'f）
    if has_cn and re.search(r"[A-Za-z]", s):
        return True
    # 输入法分词撇号
    if "'" in s or "\u2019" in s:
        return True
    # 纯小写短字母 = 拼音（x / xia / xian），保留大写缩写如 NBA / VIP
    if not has_cn and re.fullmatch(r"[a-z]{1,6}", s):
        return True
    return False


def _search_relevance(title, kw):
    """标题与搜索词的相关度，0 = 完全不相关，直接丢掉。

    苹果 CMS 不少站点是模糊匹配，搜「现在就出发」会返回一堆毫无关系的
    剧集；并发到得快就先占满 30 个名额。按标题相关性重排，才能真正
    匹配的那几条排到前面。
    """
    t = re.sub(r"\s+", "", str(title or "")).lower()
    k = re.sub(r"\s+", "", str(kw or "")).lower()
    if not t or not k:
        return 0
    if t == k:
        return 100
    if t.startswith(k):
        return 95
    if k in t:
        return 85
    # 去掉「第N季 / 正片 / 更新至N集 / 全N集」等尾巴再比一次
    t2 = re.sub(r"(第[一二三四五六七八九十百\d]+季|番外|正片|"
                r"更新至?第?\d+集?|全\d+集?).*$", "", t)
    if t2 == k:
        return 90
    if k in t2:
        return 80
    # 关键词被标点切开时（如「现在就出发·第四季」）放宽到首两个字
    if len(k) >= 3 and k[:2] in t:
        return 50
    return 0


def _merge_items(items, limit=30):
    seen = set()
    out = []
    for it in items:
        g = it.get("guid")
        if not g or g in seen:
            continue
        seen.add(g)
        out.append(it)
        if len(out) >= limit:
            break
    return out


async def _do_search(kw, key):
    """真正查源站（调用方已保证：非中间态、缓存未命中）。"""
    sites = await refresh_subscription()
    if not sites:
        return []
    # 增量收集：不固定等满窗口。哪个源站先回就先收，凑够足够相关条目立即
    # 返回，避免慢站拖到前端超时。硬上限 7.5s（前端约 8s 超时）。
    sem = asyncio.Semaphore(20)
    tasks = [asyncio.ensure_future(query_site(s, kw, sem)) for s in sites]
    got = []
    NEED = 24            # 凑够这么多条就提前收工
    deadline = time.time() + 7.5
    try:
        for fut in asyncio.as_completed(tasks, timeout=7.5):
            try:
                got.extend((await fut) or [])
            except Exception as e:
                log("search task err", repr(e)[:100])
            # 已有足够精确匹配就停止等待，cancel 掉剩余慢站
            exact = sum(1 for x in got
                        if _search_relevance(x.get("title", ""), kw) >= 80)
            if exact >= NEED or time.time() >= deadline:
                break
    except asyncio.TimeoutError:
        pass
    for t in tasks:
        if not t.done():
            t.cancel()
    # 先合并不截断，按标题相关性排序后再取前 30；完全不相关的丢掉
    items = _merge_items(got, limit=400)
    ranked = []
    for it in items:
        score = _search_relevance(it.get("title", ""), kw)
        if score:
            ranked.append((score, it.get("title", ""), it))
    ranked.sort(key=lambda x: (-x[0], x[1]))
    items = [x[2] for x in ranked[:30]]
    # 源站全是模糊匹配时可能一条相关的都没有；兜底给原始结果，
    # 总比前端直接显示「搜索无结果」强。
    if not items and got:
        items = _merge_items(got, limit=20)
        log("search fallback: no relevant title, keeping", len(items), "raw")
    if items:
        _SEARCH_CACHE[key] = (time.time(), items)
        if len(_SEARCH_CACHE) > 100:
            for k in sorted(_SEARCH_CACHE, key=lambda x: _SEARCH_CACHE[x][0])[:20]:
                _SEARCH_CACHE.pop(k, None)
        save_json(REGISTRY_FILE, REGISTRY)
    log("search '%s' -> %d items from %d sites" % (kw, len(items), len(sites)))
    return items


async def online_search(kw):
    if not kw:
        return []
    # 拼音输入法中间态不查源站：否则逐字输入放大成数百连接拖垮真实搜索
    if _is_ime_intermediate(kw):
        log("search skip IME intermediate:", repr(kw))
        return []
    key = kw.strip().lower()
    hit = _SEARCH_CACHE.get(key)
    if hit and time.time() - hit[0] < SEARCH_TTL:
        return hit[1]
    # 同一关键词并发只查一次，其余等待复用结果（防前台重复请求打爆源站）
    inflight = _SEARCH_INFLIGHT.get(key)
    if inflight and not inflight.done():
        return await asyncio.shield(inflight)
    task = asyncio.ensure_future(_do_search(kw, key))
    _SEARCH_INFLIGHT[key] = task
    try:
        return await asyncio.shield(task)
    finally:
        if _SEARCH_INFLIGHT.get(key) is task:
            _SEARCH_INFLIGHT.pop(key, None)


# ---------------------------------------------------------------------------
# 播放链路伪造
# ---------------------------------------------------------------------------
def synth_stream(guid):
    rec = REGISTRY.get(guid) or {}
    now = now_ms()
    slug = re.sub(r"[^\w一-鿿.-]+", "_", rec.get("title", "online"))[:60]
    dur = int(rec.get("duration") or 0)
    file_stream = {
        "guid": guid, "path": "/online/%s.m3u8" % slug,
        "file_name": "%s.m3u8" % slug, "size": 0, "timestamp": now,
        "type": 1, "sort_num": 0, "can_play": 1, "play_error": "",
        "create_time": now, "update_time": now, "parent_fv_guid": "",
        "file_birth_time": now, "progress_thumb_hash_dir": "",
    }
    video_stream = {
        "media_guid": guid, "title": "", "guid": "onv" + guid[2:][:29],
        "resolution_type": "1080p", "color_range_type": "SDR",
        "codec_name": "h264", "codec_type": "video", "color_range": "",
        "profile": "High", "index": 0,
        "width": 1920, "height": 1080, "coded_width": 1920, "coded_height": 1080,
        "display_aspect_ratio": "16:9", "pix_fmt": "yuv420p",
        "level": "40", "color_space": "bt709", "color_transfer": "bt709",
        "color_primaries": "bt709", "duration": dur, "dv_profile": 0,
        "refs": 1, "r_frame_rate": "24/1", "avg_frame_rate": "24/1",
        "bits_per_raw_sample": "8", "bps": 4000000, "progressive": 1,
        "bit_depth": 8, "wrapper": "hls", "create_time": now,
        "update_time": now, "rotation": 0, "ext1": 0, "is_bluray": False,
    }
    audio_stream = {
        "media_guid": guid, "title": "", "guid": "ona" + guid[2:][:29],
        "audio_type": "Stereo", "codec_name": "aac", "codec_type": "audio",
        "language": "und", "channels": 2, "profile": "LC",
        "sample_rate": "44100", "is_default": 1, "channel_layout": "stereo",
        "duration": dur, "index": 1, "bits_per_raw_sample": "16",
        "bps": 128000, "create_time": now, "update_time": now, "is_fake": 0,
    }
    qualities = [{"bitrate": 2000000, "resolution": "1080",
                  "progressive": False, "is_m3u8": True}]
    return {"msg": "", "code": 0,
            "data": {"file_stream": file_stream, "video_stream": video_stream,
                     "audio_streams": [audio_stream], "qualities": qualities,
                     "subtitle_streams": [], "cloud_storage_info": None}}


def synth_stream_list(guid):
    st = synth_stream(guid)
    d = st.get("data") or {}
    fs = d.get("file_stream")
    vs = d.get("video_stream")
    return {"msg": "", "code": 0,
            "data": {"files": [fs] if fs else [],
                     "video_streams": [vs] if vs else [],
                     "audio_streams": d.get("audio_streams") or [],
                     "subtitle_streams": []}}


def synth_play(guid, ep_index=0):
    return {
        "msg": "", "code": 0,
        "data": {
            "audio_guid": "ona" + guid[2:][:29], "audio_index": 1,
            "hls_time": 4, "is_subtitle_external": 0,
            "media_guid": guid,
            "play_link": "/v/media/online/%s.m3u8?ep=%d" % (guid, ep_index),
            "line_count": 1, "subtitle_guid": "", "subtitle_index": -1,
            "subtitle_link": "", "video_guid": "onv" + guid[2:][:29],
            "video_index": 0, "non_fatal_errno": None, "video_encoder": "",
            "not_supported_resolution": "", "supported_highest_resolution": "",
        },
    }


def synth_play_info(guid):
    rec = REGISTRY.get(guid) or {}
    vg = "onv" + guid[2:][:29]
    ag = "ona" + guid[2:][:29]
    rec["vg"], rec["ag"] = vg, ag
    series = rec.get("series") or ""
    parent = ""
    if rec.get("episode_number"):
        parent = season_guid_of(series) if series else ""
    elif rec.get("season_marker"):
        parent = series
    return {
        "msg": "", "code": 0,
        "data": {
            "grand_guid": parent, "guid": guid, "parent_guid": parent,
            "play_config": None, "ts": 0, "type": "Movie",
            "video_guid": vg, "audio_guid": ag, "subtitle_guid": "",
            "subtitle_link": "", "subtitle_index": -1,
            "is_subtitle_external": 0, "subtitle_streams": [],
            "media_guid": guid, "item": build_item(guid, rec),
            "direct_link_audio_index": -1, "isDirectLinkEnabled": 0,
        },
    }


def synth_seasons(guid, rec):
    eps = rec.get("eps") or []
    if not (len(eps) > 1 or rec.get("tv")):
        return []
    sg = season_guid_of(guid)
    if sg not in REGISTRY:
        REGISTRY[sg] = {"title": rec.get("title", ""), "series": guid,
                        "eps": eps, "pic": rec.get("pic", ""),
                        "site": rec.get("site", ""),
                        "referer": rec.get("referer", ""),
                        "overview": rec.get("overview", ""),
                        "season_marker": True, "resolved_at": int(time.time())}
        save_json(REGISTRY_FILE, REGISTRY)
    s = build_item(sg, REGISTRY[sg])
    s.update({"type": "Season", "title": "第一季", "original_title": "第一季",
              "season_number": 1, "number_of_episodes": len(eps),
              "number_of_seasons": 1, "parent_guid": guid, "episode_number": 0})
    return [s]


def synth_episodes(guid, rec):
    series = rec.get("series") or guid
    srec = REGISTRY.get(series) or rec
    eps = srec.get("eps") or []
    sg = season_guid_of(series)
    out = []
    for i, ep in enumerate(eps):
        eg = episode_guid_of(series, i)
        erec = {"title": rec.get("title", ""), "series": series,
                "episode_number": i + 1, "season_number": 1,
                "eps": [ep], "pic": rec.get("pic", ""),
                "site": rec.get("site", ""), "referer": rec.get("referer", ""),
                "overview": rec.get("overview", ""),
                "resolved_at": int(time.time())}
        REGISTRY[eg] = erec
        it = build_item(eg, erec)
        it["title"] = ep.get("name") or ("第%d集" % (i + 1))
        it["parent_guid"] = sg
        it["episode_number"] = i + 1
        out.append(it)
    if out:
        save_json(REGISTRY_FILE, REGISTRY)
    return out


# ---------------------------------------------------------------------------
# m3u8 清单 / 分片代理
# ---------------------------------------------------------------------------
def rewrite_playlist(text, base_url, referer):
    """把 m3u8 里的相对 URI 改成绝对地址；分片/KEY 由客户端走我方 seg 代理。"""
    lines = text.splitlines()
    out = []

    def abs_url(u):
        u = u.strip()
        if u.startswith("http"):
            return u
        if u.startswith("//"):
            return urllib.parse.urlsplit(base_url).scheme + ":" + u
        if u.startswith("/"):
            p = urllib.parse.urlsplit(base_url)
            return "%s://%s%s" % (p.scheme, p.netloc, u)
        return urllib.parse.urljoin(base_url, u)

    def proxied(u):
        return ("/v/media/online/seg?u=" + urllib.parse.quote(u, safe="")
                + "&r=" + urllib.parse.quote(referer, safe=""))

    for ln in lines:
        s = ln.strip()
        if not s:
            continue
        if s.startswith("#"):
            # 处理 KEY/MAP 的 URI="..." 属性
            if s.startswith("#EXT-X-KEY") or s.startswith("#EXT-X-MAP"):
                m = re.search(r'URI="([^"]+)"', s)
                if m:
                    a = abs_url(m.group(1))
                    s = s[:m.start(1)] + proxied(a) + s[m.end(1):]
            out.append(s)
            continue
        out.append(proxied(abs_url(s)))
    return "\n".join(out) + "\n"


async def recheck_eps(rec):
    """REGISTRY 里 eps url 失效时，按标题+源站实时重查 CMS 拿最新播放地址。"""
    title = (rec.get("title") or "").strip()
    site_name = rec.get("site") or ""
    if not title:
        return []
    sites = _SUB_CACHE.get("sites") or []
    # 优先用同一源站，其次遍历全部
    ordered = sorted(sites, key=lambda s: 0 if s.get("name") == site_name else 1)
    for site in ordered[:8]:
        try:
            data = await cms_query(site, title)
        except Exception:
            continue
        for it in data:
            if (it.get("vod_name") or "").strip() != title:
                continue
            vid = str(it.get("vod_id") or "")
            det = await cms_detail(site, vid) if vid else None
            merged = {**it, **(det or {})}
            eps = parse_episodes(merged.get("vod_play_url") or "")
            if eps:
                log("recheck_eps ok", site.get("name"), title, len(eps))
                return eps
    return []


async def _fetch_playlist(u, referer):
    """拉单个 URL 并归一为可播清单。返回 (body_bytes, final_url) 或 None。

    只认 #EXTM3U 开头的响应。200 但返回 HTML 播放页时（实测金鹰点播等
    源的 play_url 是 /play/xxx 短链跳板，真实 m3u8 内嵌在页面 JS 里，
    如 const vid='.../index.m3u8'），提取地址再拉一次；提不出来按失败
    处理 —— 绝不能把 HTML 当清单发给播放器（必黑屏）。
    """
    try:
        r = await http_get(u, {"User-Agent": UA, "Referer": referer}, timeout=20)
    except Exception as e:
        log("manifest try err", repr(e)[:120], str(u)[:100])
        return None
    if r.status != 200:
        log("manifest url status", r.status, u[:100])
        return None
    body = r.body
    if not body.lstrip().startswith(b"#EXTM3U"):
        m = re.search(r"https?://[^\s'\"<>\\]+\.m3u8",
                      body.decode("utf-8", "replace"))
        if not m:
            log("manifest not m3u8", u[:100])
            return None
        real = m.group(0)
        try:
            r2 = await http_get(real, {"User-Agent": UA, "Referer": referer},
                                timeout=20)
        except Exception as e:
            log("manifest real err", repr(e)[:120], real[:100])
            return None
        if r2.status != 200 or not r2.body.lstrip().startswith(b"#EXTM3U"):
            log("manifest real not m3u8", r2.status, real[:100])
            return None
        body, u = r2.body, real
    text = body.decode("utf-8", "replace")
    if "#EXT-X-STREAM-INF" in text:
        # master 清单：取第一个子清单再拉一层
        sub = None
        ls = text.splitlines()
        for i, ln in enumerate(ls):
            if ln.startswith("#EXT-X-STREAM-INF"):
                for j in range(i + 1, len(ls)):
                    if ls[j].strip() and not ls[j].startswith("#"):
                        sub = ls[j].strip()
                        break
                break
        if not sub:
            return None
        abs_sub = urllib.parse.urljoin(u, sub)
        r2 = await http_get(abs_sub, {"User-Agent": UA, "Referer": referer},
                            timeout=20)
        if r2.status != 200 or not r2.body.lstrip().startswith(b"#EXTM3U"):
            log("manifest sub status", r2.status, abs_sub[:100])
            return None
        body, u = r2.body, abs_sub
        text = body.decode("utf-8", "replace")
    return (rewrite_playlist(text, u, referer).encode("utf-8"), u)


async def _try_episode_urls(urls, referer):
    """返回 (body_bytes, final_url) 或 None。"""
    for u in urls:
        if not u or not u.startswith("http"):
            continue
        got = await _fetch_playlist(u, referer)
        if got:
            return got
    return None


async def serve_manifest(guid, ep_index, writer):
    rec = REGISTRY.get(guid) or {}
    eps = rec.get("eps") or []
    if not eps:
        return False
    ep_index = max(0, min(ep_index, len(eps) - 1))
    referer = rec.get("referer", "")

    got = await _try_episode_urls(eps[ep_index].get("urls") or [eps[ep_index].get("url")], referer)
    if got is None:
        # 第一次全失败：实时重查 CMS 拿最新地址（源站 play_url 可能已失效），更新后重试
        log("manifest recheck start", guid, rec.get("title", ""))
        fresh = await recheck_eps(rec)
        if fresh and len(fresh) > ep_index:
            rec["eps"] = fresh
            rec["resolved_at"] = int(time.time())
            save_json(REGISTRY_FILE, REGISTRY)
            got = await _try_episode_urls(fresh[ep_index].get("urls") or [fresh[ep_index].get("url")], referer)
    if got is None:
        return False
    body, _ = got
    await send_response(writer, 200, body,
                        {"Content-Type": "application/vnd.apple.mpegurl",
                         "Access-Control-Allow-Origin": "*"})
    return True


def _img_cache_path(url):
    return os.path.join(POSTER_CACHE, hashlib.md5(url.encode("utf-8")).hexdigest() + ".img")


async def _fetch_image(url, referer):
    """回源拉图，返回 (ctype, body) 或 None。内存→磁盘→网络三级。"""
    hit = _IMG_CACHE.get(url)
    if hit and time.time() - hit[0] < 604800:  # 内存缓存 7 天
        return hit[1], hit[2]
    path = _img_cache_path(url)
    if os.path.exists(path):
        try:
            with open(path, "rb") as f:
                raw = f.read()
            sep = raw.find(b"\n")
            ctype = raw[:sep].decode("latin-1")
            body = raw[sep + 1:]
            _IMG_CACHE[url] = (time.time(), ctype, body)
            return ctype, body
        except Exception:
            pass
    # 同图并发去重
    inflight = _IMG_INFLIGHT.get(url)
    if inflight and not inflight.done():
        return await asyncio.shield(inflight)

    async def fetch():
        hdrs = {"User-Agent": UA, "Referer": referer, "Accept": "image/avif,image/webp,image/*,*/*"}
        r = await http_get(url, hdrs, timeout=15, follow=3)
        if not (200 <= r.status < 400) or not r.body:
            raise RuntimeError("image status %d" % r.status)
        ctype = r.headers.get("content-type", "image/jpeg").split(";")[0].strip()
        body = r.body
        _IMG_CACHE[url] = (time.time(), ctype, body)
        log("img fetch:", url[:110])
        try:
            with open(path, "wb") as f:
                f.write(ctype.encode("latin-1") + b"\n" + body)
        except Exception:
            pass
        if len(_IMG_CACHE) > 3000:  # 控制内存占用
            for k in sorted(_IMG_CACHE, key=lambda x: _IMG_CACHE[x][0])[:600]:
                _IMG_CACHE.pop(k, None)
        return ctype, body

    task = asyncio.ensure_future(fetch())
    _IMG_INFLIGHT[url] = task
    try:
        return await asyncio.shield(task)
    finally:
        if _IMG_INFLIGHT.get(url) is task:
            _IMG_INFLIGHT.pop(url, None)


async def proxy_image(url, referer, writer, req_headers=None):
    """图片代理：浏览器强缓存 + 服务端三级缓存 + ETag 304。"""
    try:
        result = await _fetch_image(url, referer)
        if not result:
            return False
        ctype, body = result
    except Exception as e:
        log("img fetch err", repr(e)[:100], url[:100])
        return False
    etag = '"' + hashlib.md5(body).hexdigest() + '"'
    inm = (req_headers or {}).get("if-none-match", "")
    if inm == etag or inm == "*":
        await send_response(writer, 304, b"", {
            "ETag": etag, "Cache-Control": "public, max-age=604800",
            "Content-Type": ctype})
        return True
    await send_response(writer, 200, body, {
        "Content-Type": ctype,
        "Cache-Control": "public, max-age=604800, immutable",
        "ETag": etag,
        "Access-Control-Allow-Origin": "*"})
    return True


async def proxy_media(u, referer, writer, extra_headers=None):
    hdrs = {"User-Agent": UA, "Referer": referer, "Accept": "*/*"}
    if extra_headers:
        for k in ("range",):
            if extra_headers.get(k):
                hdrs[k] = extra_headers[k]
    try:
        r = await http_get(u, hdrs, timeout=25, follow=3)
        ctype = r.headers.get("content-type", "application/octet-stream")
        resp_h = {"Content-Type": ctype, "Access-Control-Allow-Origin": "*"}
        for k in ("content-range", "accept-ranges"):
            if r.headers.get(k):
                resp_h[k] = r.headers[k]
        await send_response(writer, r.status if 200 <= r.status < 400 else 502,
                            r.body, resp_h)
        return True
    except Exception as e:
        log("proxy err", repr(e)[:120], u[:100])
        return False


# ---------------------------------------------------------------------------
# HTTP 响应写出（HTTP/1.0，官方 socket 用关闭连接表示结束）
# ---------------------------------------------------------------------------
async def send_response(writer, status, body, headers=None, close=True):
    reason = {200: "OK", 204: "No Content", 302: "Found",
              404: "Not Found", 409: "Conflict", 500: "Error",
              501: "Not Implemented", 502: "Bad Gateway"}.get(status, "OK")
    hdrs = dict(headers or {})
    hdrs.setdefault("Content-Type", "application/json; charset=utf-8")
    hdrs["Content-Length"] = str(len(body))
    hdrs["Connection"] = "close" if close else "keep-alive"
    head = "HTTP/1.1 %d %s\r\n%s\r\n" % (
        status, reason, "".join("%s: %s\r\n" % (k, v) for k, v in hdrs.items()))
    try:
        writer.write(head.encode("latin-1") + body)
        await writer.drain()
    except Exception:
        pass
    if close:
        try:
            writer.close()
        except Exception:
            pass


def json_resp(obj, status=200):
    return (status, json.dumps(obj, ensure_ascii=False).encode("utf-8"),
            {"Content-Type": "application/json; charset=utf-8"})


async def forward_to_real(head_line, headers, body_bytes):
    """把请求转发给官方后端，返回原始响应字节。

    🔴 关键：官方后端是 HTTP/1.1 keep-alive，回完不会主动关连接。
    绝不能 while read() 死等 EOF（会卡到 nginx 504）。做法：
      1) 转发时强制 Connection: close，并去掉 hop-by-hop 头；
      2) 读响应时按 Content-Length / chunked 精确读，不全靠 EOF。
    🔴 v1.0.1 修复：调用方传的是「请求行 + 全部原始头 + 空行」的 raw_head，
       旧实现把它当第一行后又把所有 header 追加一遍 ⇒ 请求头在 raw_head 的
       空行处就结束了，后面追出来的 header 全变成「body 前缀」⇒ POST JSON
       被污染（飞牛影视登录 /v/api/v2/user/loginByPassword 报 Invalid Params）。
       ⇒ 这里只取第一行作为请求行，header 统一用解析后的字典重建一次；
         Content-Length 也按实际 body 长度重算，避免 chunked/长度不一致。
    """
    reader = None
    writer = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_unix_connection(REAL_SOCK), timeout=10)

        # 只取请求行（防止误传整段 raw head 把 header 拼进 body）
        req_line = (head_line or b"").split(b"\r\n", 1)[0]

        # 重新构造请求头：剔除 hop-by-hop，强制 close
        out = [req_line]
        had_cl = False
        for k, v in (headers or {}).items():
            lk = str(k).lower()
            if lk in ("connection", "keep-alive", "proxy-connection",
                      "transfer-encoding", "upgrade", "te", "trailer",
                      "expect"):
                continue
            if lk == "content-length":
                had_cl = True
                continue
            out.append(("%s: %s" % (k, v)).encode("latin-1", "replace"))
        out.append(b"Connection: close")
        if body_bytes or had_cl:
            out.append(b"Content-Length: %d" % len(body_bytes))
        raw = b"\r\n".join(out) + b"\r\n\r\n" + (body_bytes or b"")
        writer.write(raw)
        await writer.drain()

        # 状态行 + 响应头
        status_line = await asyncio.wait_for(reader.readline(), timeout=20)
        resp = [status_line]
        clen = None
        chunked = False
        while True:
            ln = await asyncio.wait_for(reader.readline(), timeout=20)
            resp.append(ln)
            if ln in (b"\r\n", b"\n", b""):
                break
            if b":" in ln:
                k, v = ln.split(b":", 1)
                kl = k.strip().lower()
                vv = v.strip()
                if kl == b"content-length":
                    try:
                        clen = int(vv)
                    except Exception:
                        pass
                elif kl == b"transfer-encoding" and b"chunked" in vv.lower():
                    chunked = True
        head_bytes = b"".join(resp)
        body_out = b""
        if clen is not None:
            if clen > 0:
                body_out = await asyncio.wait_for(reader.readexactly(clen), timeout=20)
        elif chunked:
            while True:
                sz_line = await asyncio.wait_for(reader.readline(), timeout=20)
                sz_line = sz_line.strip()
                if not sz_line:
                    continue
                try:
                    size = int(sz_line.split(b";")[0], 16)
                except Exception:
                    break
                if size == 0:
                    # 吃掉 trailer 直到空行
                    while True:
                        t = await asyncio.wait_for(reader.readline(), timeout=20)
                        if t in (b"\r\n", b"\n", b""):
                            break
                    break
                body_out += await asyncio.wait_for(reader.readexactly(size), timeout=20)
                await reader.readexactly(2)  # CRLF
            # 解码后改用 Content-Length，去掉 chunked 头，避免客户端误解
            head_bytes = re.sub(rb"(?im)^transfer-encoding:\s*chunked\r?\n", b"", head_bytes)
            head_bytes = re.sub(rb"(?im)^content-length:\s*\d+\r?\n", b"", head_bytes)
            head_bytes = head_bytes.replace(
                b"\r\n\r\n", ("\r\nContent-Length: %d\r\n\r\n" % len(body_out)).encode(), 1)
        else:
            # 无长度信息：靠 Connection: close 让后端关闭，兜底读但带超时
            rest = await asyncio.wait_for(reader.read(), timeout=20)
            body_out = rest or b""
        return head_bytes + body_out
    except Exception as e:
        log("forward err", repr(e)[:160])
        return (b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n"
                b"Connection: close\r\n\r\n")
    finally:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# 请求解析
# ---------------------------------------------------------------------------
async def read_request(reader):
    """读一行请求头 + 所有 header + body，返回 (head_line, headers_dict, body_bytes, path, query, method)。"""
    head = await reader.readline()
    if not head:
        return None
    raw_lines = []
    while True:
        ln = await reader.readline()
        if not ln or ln in (b"\r\n", b"\n"):
            break
        raw_lines.append(ln.rstrip(b"\r\n"))
    hdrs = _parse_headers(raw_lines)
    head_line = head.rstrip(b"\r\n")
    try:
        parts = head_line.split(None, 2)
        method = parts[0].decode().upper()
        target = parts[1].decode("latin-1")
    except Exception:
        return None
    u = urllib.parse.urlsplit(target)
    path = u.path
    query = urllib.parse.parse_qs(u.query, keep_blank_values=True)
    body = b""
    try:
        cl = int(hdrs.get("content-length") or 0)
    except ValueError:
        cl = 0
    te = (hdrs.get("transfer-encoding") or "").lower()
    if "chunked" in te:
        # 兼容 chunked 请求体（nginx 上游转发时可能出现无 Content-Length）
        body = await _read_chunked(reader)
    elif cl > 0:
        body = await reader.readexactly(cl)
    # 保留原始请求头字节（调试/兼容用）；转发时只用 head_line + headers 重建
    req_line = head.rstrip(b"\r\n")
    raw_head = req_line + b"\r\n" + b"".join(x + b"\r\n" for x in raw_lines) + b"\r\n"
    return {"head_line": req_line, "raw_head": raw_head, "headers": hdrs,
            "body": body, "path": path, "query": query, "method": method}


def find_guid(*sources):
    for s in sources:
        m = GUID_RE.search(str(s or ""))
        if m:
            return m.group(0)
    return None


# ---------------------------------------------------------------------------
# 极简配置页
# ---------------------------------------------------------------------------
def _load_config_html():
    fp = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ui", "index.html")
    try:
        with open(fp, "rb") as f:
            return f.read()
    except Exception:
        return b"<h1>fnm-lite</h1><p>config ui missing</p>"


CONFIG_HTML = _load_config_html()


# ---------------------------------------------------------------------------
# 主路由
# ---------------------------------------------------------------------------
async def handle_request(req, writer):
    path = req["path"]
    method = req["method"]
    query = req["query"]
    headers = req["headers"]
    body = req["body"]

    # --- 管理接口 ---
    if path == "/v/fnm/health":
        await send_response(writer, 200, b'{"mitm":1,"app":"fnm-lite"}')
        return
    if path == "/v/fnm/api/search":
        kw = (query.get("kw") or [""])[0]
        t0 = time.time()
        items = await online_search(kw)
        await send_response(writer, 200, json.dumps(
            {"kw": kw, "n": len(items),
             "ms": int((time.time() - t0) * 1000),
             "titles": [x.get("title", "") for x in items[:20]]},
            ensure_ascii=False).encode())
        return
    if path == "/v/fnm/api/log":
        try:
            with open(LOG_FILE, "rb") as f:
                f.seek(0, 2)
                size = f.tell()
                f.seek(max(0, size - 16000))
                tail = f.read().decode("utf-8", "replace")
        except Exception as e:
            tail = "read log err: " + repr(e)
        await send_response(writer, 200, tail.encode("utf-8"),
                            {"Content-Type": "text/plain; charset=utf-8"})
        return
    if path == "/v/fnm/config":
        await send_response(writer, 200, CONFIG_HTML,
                            {"Content-Type": "text/html; charset=utf-8"})
        return
    if path == "/v/fnm/api/config":
        if method == "POST":
            try:
                obj = json.loads(body.decode("utf-8", "replace"))
            except Exception:
                obj = {}
            url = str(obj.get("sub_url") or "").strip()
            _CONFIG["sub_url"] = url
            _SUB_CACHE["ts"] = 0
            sites = await refresh_subscription(force=True)
            if sites:
                _CONFIG["sites"] = sites
                _CONFIG["updated"] = int(time.time())
            save_json(CONF_FILE, _CONFIG)
            if sites:
                asyncio.ensure_future(discover_catalog(force=True))
            await send_response(writer, 200, json.dumps(
                {"ok": bool(sites), "site_count": len(sites)},
                ensure_ascii=False).encode())
        else:
            await send_response(writer, 200, json.dumps(
                {"sub_url": _CONFIG.get("sub_url", ""),
                 "site_count": len(_SUB_CACHE.get("sites") or []),
                 "updated": time.strftime("%F %T", time.localtime(_CONFIG.get("updated", 0)))
                 if _CONFIG.get("updated") else "",
                 "libs": {LIB_BY_KEY[k][0]: len(v.get("sources") or [])
                          for k, v in CATALOG.items() if k in LIB_BY_KEY}},
                ensure_ascii=False).encode())
        return
    if path == "/v/fnm/api/refresh":
        sites = await refresh_subscription(force=True)
        if sites:
            _CONFIG["sites"] = sites
            _CONFIG["updated"] = int(time.time())
            save_json(CONF_FILE, _CONFIG)
        await send_response(writer, 200, json.dumps(
            {"ok": bool(sites), "site_count": len(sites)}).encode())
        return
    if path == "/v/fnm/api/debug":
        # 诊断：返回指定 guid 的 eps url 与实时探测结果（内网排障用）
        guid = (query.get("guid") or [""])[0]
        rec = REGISTRY.get(guid) or {}
        eps = rec.get("eps") or []
        ep_i = 0
        try:
            ep_i = int((query.get("ep") or ["0"])[0] or 0)
        except Exception:
            pass
        eps_show = []
        probe = None
        if eps:
            ep = eps[max(0, min(ep_i, len(eps) - 1))]
            urls = ep.get("urls") or [ep.get("url")]
            for u in urls[:3]:
                eps_show.append({"name": ep.get("name"), "url": u})
            if urls and urls[0] and urls[0].startswith("http"):
                try:
                    r = await http_get(urls[0], {"User-Agent": UA,
                                                 "Referer": rec.get("referer", "")}, timeout=15)
                    probe = {"status": r.status, "len": len(r.body),
                             "head": r.body[:120].decode("utf-8", "replace")}
                except Exception as e:
                    probe = {"error": repr(e)[:200]}
        out = {"guid": guid, "title": rec.get("title"), "site": rec.get("site"),
               "referer": rec.get("referer"), "eps_count": len(eps),
               "urls": eps_show, "probe": probe,
               "registry_total": len(REGISTRY)}
        await send_response(writer, 200, json.dumps(
            out, ensure_ascii=False).encode())
        return

    # --- 在线媒体库（注入飞牛左侧栏） ---
    if path == "/v/api/v1/mediadb/list":
        raw = await forward_to_real(req["head_line"], headers, body)
        sep = raw.find(b"\r\n\r\n")
        done = False
        if sep >= 0:
            try:
                j = json.loads(raw[sep + 4:].decode("utf-8", "replace"))
                if j.get("code") == 0 and isinstance(j.get("data"), list):
                    fake = fake_lib_list()
                    j["data"] = list(j["data"]) + fake
                    log("mediadb/list +", len(fake), "online libs")
                    await send_response(writer, 200, json.dumps(
                        j, ensure_ascii=False).encode())
                    done = True
            except Exception as e:
                log("mediadb/list inject err", repr(e)[:100])
        if not done:
            writer.write(raw)
            await writer.drain()
        return

    if path == "/v/api/v1/mediadb/sum":
        raw = await forward_to_real(req["head_line"], headers, body)
        sep = raw.find(b"\r\n\r\n")
        done = False
        if sep >= 0:
            try:
                j = json.loads(raw[sep + 4:].decode("utf-8", "replace"))
                if j.get("code") == 0:
                    d = j.get("data")
                    if not isinstance(d, dict):
                        d = j["data"] = {}
                    for k, g in LIB_GUIDS.items():
                        n = _BROWSE_CACHE.get(k, (0, [], 0))[2]
                        if n:
                            d[g] = n
                    await send_response(writer, 200, json.dumps(
                        j, ensure_ascii=False).encode())
                    done = True
            except Exception:
                pass
        if not done:
            writer.write(raw)
            await writer.drain()
        return

    # 库详情：/mdb/<guid>、/item/<库guid>，以及 body 带 guid 的兜底
    lib_key = None
    if path.startswith("/v/api/v1/mdb/"):
        lib_key = GUID_TO_LIB.get(path[len("/v/api/v1/mdb/"):])
    elif path.startswith("/v/api/v1/item/") and path != "/v/api/v1/item/list":
        m = GUID_RE.search(path)
        if m:
            lib_key = GUID_TO_LIB.get(m.group(0))
    if not lib_key and body:
        try:
            bj = json.loads(body.decode("utf-8", "replace"))
            for v in (bj.get("guid"), bj.get("library_guid"),
                      bj.get("mdb_guid")):
                if isinstance(v, str) and v in GUID_TO_LIB:
                    lib_key = GUID_TO_LIB[v]
                    break
        except Exception:
            pass
    if lib_key:
        asyncio.ensure_future(browse_catalog(lib_key))
        await send_response(writer, 200, json.dumps(
            {"msg": "", "code": 0, "data": lib_info(lib_key)},
            ensure_ascii=False).encode())
        return

    # 库内容列表：前端按 page / page_size 翻页
    if path == "/v/api/v1/item/list" and body:
        try:
            bj = json.loads(body.decode("utf-8", "replace"))
        except Exception:
            bj = {}
        log("item/list fields", sorted(list(bj.keys()))[:16],
            "guids", [v for v in bj.values()
                      if isinstance(v, str) and v.startswith("on")
                      and len(v) == 32][:6])
        parents = set()
        for k in ("parent_guid", "ancestor_guid", "folder_guid",
                  "library_guid", "guid", "ancestor_guids", "parent_guids"):
            v = bj.get(k)
            if isinstance(v, (list, tuple, set)):
                parents.update(x for x in v if isinstance(x, str))
            elif isinstance(v, str):
                parents.add(v)
        keys = [GUID_TO_LIB[g] for g in parents if g in GUID_TO_LIB]
        if keys:
            try:
                page = max(1, int(bj.get("page") or 1))
            except Exception:
                page = 1
            try:
                ps = max(0, int(bj.get("page_size") or 0))
            except Exception:
                ps = 0
            pairs = await asyncio.gather(*[browse_catalog(k) for k in keys])
            items = []
            total = 0
            for its, t in pairs:
                items.extend(its)
                total += t
            if ps:
                start = (page - 1) * ps
                items = items[start:start + ps]
            log("item/list libs", keys, "page", page, "size", ps,
                "items", len(items), "total", total)
            await send_response(writer, 200, json.dumps(
                {"msg": "", "code": 0,
                 "data": {"total": total, "list": items, "page": page,
                          "page_size": ps or len(items)}},
                ensure_ascii=False).encode())
            return

    # --- 媒体代理 ---
    # 官方 sys/img：前端把 item.poster 直接拼在 /v/api/v1/sys/img 后面，
    # 官方按本地文件找 -> 404 -> 卡片只剩默认胶片占位图。两种拼法都接：
    #   /v/api/v1/sys/img/v/media/online/img?u=<encoded>&r=<referer>
    #   /v/api/v1/sys/imghttps://img.example.com/a.jpg
    if path.startswith("/v/api/v1/sys/img"):
        tail = path[len("/v/api/v1/sys/img"):]
        target = ""
        ref = ""
        if tail.startswith("/v/media/online/img") or tail.startswith("v/media/online/img"):
            target = urllib.parse.unquote((query.get("u") or [""])[0])
            ref = urllib.parse.unquote((query.get("r") or [""])[0])
        elif tail.startswith("http://") or tail.startswith("https://"):
            target = urllib.parse.unquote(tail)
            if "doubanio" in target:
                ref = "https://movie.douban.com/"
        if target.startswith("http"):
            ok = await proxy_image(target, ref, writer, headers)
            if not ok:
                await send_response(writer, 404, b"")
            return
        # 本地海报原样交给官方
        raw = await forward_to_real(req["head_line"], headers, body)
        writer.write(raw)
        await writer.drain()
        return

    if path == "/v/media/online/img":
        u = urllib.parse.unquote((query.get("u") or [""])[0])
        r = urllib.parse.unquote((query.get("r") or [""])[0])
        if u.startswith("http"):
            ok = await proxy_image(u, r, writer, headers)
            if not ok:
                await send_response(writer, 502, b"")
            return
    if path in ("/v/media/online/seg", "/v/media/online/seg.ts"):
        u = urllib.parse.unquote((query.get("u") or [""])[0])
        r = urllib.parse.unquote((query.get("r") or [""])[0])
        if u.startswith("http"):
            ok = await proxy_media(u, r, writer, headers)
            if not ok:
                await send_response(writer, 502, b"")
            return
    if path.startswith("/v/media/online/") and path.endswith(".m3u8"):
        m = GUID_RE.search(path)
        if m:
            try:
                ep = int((query.get("ep") or ["0"])[0] or 0)
            except Exception:
                ep = 0
            ok = await serve_manifest(m.group(0), ep, writer)
            if not ok:
                await send_response(writer, 502, b"")
            return

    # --- 搜索注入 ---
    if path == "/v/api/v1/search/list":
        kw = (query.get("q") or query.get("keyword") or [""])[0]
        log("search/list hit kw=", repr(kw), "query=", list(query.keys()))
        # 先拿官方结果
        raw = await forward_to_real(req["head_line"], headers, body)
        online = await online_search(kw)
        local = None
        try:
            sep = raw.find(b"\r\n\r\n")
            local = json.loads(raw[sep + 4:].decode("utf-8", "replace")) if sep >= 0 else None
        except Exception:
            pass
        if local is not None and isinstance(local, dict):
            if local.get("code") == 0:
                local["data"] = online + list(local.get("data") or [])
                await send_response(writer, 200, json.dumps(
                    local, ensure_ascii=False).encode())
            elif online:
                await send_response(writer, 200, json.dumps(
                    {"msg": "", "code": 0, "data": online},
                    ensure_ascii=False).encode())
            else:
                writer.write(raw)
                await writer.drain()
        elif online:
            await send_response(writer, 200, json.dumps(
                {"msg": "", "code": 0, "data": online},
                ensure_ascii=False).encode())
        else:
            writer.write(raw)
            await writer.drain()
        return

    # --- 在线条目详情/播放：只对 on* guid 伪造，其余转发 ---
    guid = find_guid(path, body.decode("utf-8", "replace"))
    is_online = bool(guid and guid in REGISTRY)
    if is_online and path.startswith("/v/api/v1/item/") and not path.endswith("/list"):
        await send_response(writer, 200, json.dumps(
            {"msg": "", "code": 0, "data": build_item(guid, REGISTRY[guid])},
            ensure_ascii=False).encode())
        return
    if is_online and path.startswith("/v/api/v1/season/list/"):
        items = synth_seasons(guid, REGISTRY[guid])
        await send_response(writer, 200, json.dumps(
            {"msg": "", "code": 0, "data": items}, ensure_ascii=False).encode())
        return
    if is_online and path.startswith("/v/api/v1/episode/list/"):
        # 路径可能带季 guid，反查 series
        rec = REGISTRY[guid]
        items = synth_episodes(guid, rec)
        await send_response(writer, 200, json.dumps(
            {"msg": "", "code": 0, "data": items}, ensure_ascii=False).encode())
        return
    if is_online and path.startswith("/v/api/v1/stream/list/"):
        await send_response(writer, 200, json.dumps(
            synth_stream_list(guid), ensure_ascii=False).encode())
        return
    if is_online and path == "/v/api/v1/play/info":
        await send_response(writer, 200, json.dumps(
            synth_play_info(guid), ensure_ascii=False).encode())
        return
    if is_online and path in ("/v/api/v1/play/play", "/v/api/v1/play/quality"):
        ep = 0
        try:
            obj = json.loads(body.decode("utf-8", "replace")) if body else {}
            ep = int(obj.get("episode_number") or obj.get("ep") or 0) - 1
        except Exception:
            pass
        await send_response(writer, 200, json.dumps(
            synth_play(guid, max(0, ep)), ensure_ascii=False).encode())
        return
    if is_online and path == "/v/api/v1/stream":
        # 官方 stream 成功响应无 Content-Length，用关闭连接表示结束
        await send_response(writer, 200, json.dumps(
            {"msg": "", "code": 0, "data": {}}, ensure_ascii=False).encode())
        return

    # --- 默认：转发给官方后端 ---
    raw = await forward_to_real(req["head_line"], headers, body)
    writer.write(raw)
    try:
        await writer.drain()
    except Exception:
        pass


async def handle_client(reader, writer):
    try:
        req = await read_request(reader)
        if req is None:
            writer.close()
            return
        await handle_request(req, writer)
    except asyncio.CancelledError:
        pass
    except Exception as e:
        log("handle err", repr(e)[:160])
        try:
            traceback.print_exc(file=sys.stderr)
        except Exception:
            pass
        try:
            writer.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# 启动
# ---------------------------------------------------------------------------
def restore_socket():
    """退出时把官方 socket 还原（fail-closed）。"""
    try:
        if os.path.exists(SOCK):
            os.remove(SOCK)
        if os.path.exists(REAL_SOCK):
            os.rename(REAL_SOCK, SOCK)
            log("socket restored")
    except Exception as e:
        log("restore err", repr(e)[:100])


async def async_main():
    for d in (CONF_DIR, DATA_DIR, POSTER_CACHE):
        os.makedirs(d, exist_ok=True)
    # 海报磁盘缓存没有运行期清理，启动时超上限就按 mtime 清最旧一批
    try:
        pf = [os.path.join(POSTER_CACHE, f) for f in os.listdir(POSTER_CACHE)]
        if len(pf) > 5000:
            pf.sort(key=lambda p: os.path.getmtime(p) if os.path.exists(p) else 0)
            for p in pf[:600]:
                try:
                    os.remove(p)
                except Exception:
                    pass
            log("poster cache trimmed, left", len(os.listdir(POSTER_CACHE)))
    except Exception:
        pass
    global _CONFIG
    _CONFIG = load_json(CONF_FILE, {"sub_url": "", "sites": [], "updated": 0})
    # 载入已解析的站点缓存
    REGISTRY.update(load_json(REGISTRY_FILE, {}))
    # 加载落盘的各库缓存：重启后侧栏数量和海报立即有值，切换菜单秒开
    saved_browse = load_json(BROWSE_FILE, {})
    for k, v in saved_browse.items():
        if k not in LIB_GUIDS:      # 跳过旧版本遗留的库（如 all），不再加载
            continue
        if isinstance(v, dict) and v.get("items") is not None:
            _BROWSE_CACHE[k] = (v.get("ts", 0), v["items"],
                                v.get("total", len(v["items"])))
    if _BROWSE_CACHE:
        log("browse cache loaded:", list(_BROWSE_CACHE.keys()))
    # 首次若配置里有内嵌 sites，直接进缓存
    if _CONFIG.get("sites"):
        _SUB_CACHE["sites"] = _CONFIG["sites"]
        _SUB_CACHE["ts"] = time.time()
    # 后台刷新订阅 + 发现分类 + 预热全部在线库（不阻塞 socket 接管）
    async def _bootstrap():
        global _PREHEAT_BUSY
        await refresh_subscription()
        try:
            await discover_catalog()
        except Exception as e:
            log("catalog bootstrap err", repr(e)[:120])
        # 并发预热 6 个库，让侧栏数量自动加载，不必等用户点开
        _PREHEAT_BUSY = True
        try:
            await asyncio.gather(*[browse_catalog(k) for k, _n, _c in LIB_SPECS])
            log("browse bootstrap done")
        except Exception as e:
            log("browse bootstrap err", repr(e)[:120])
        finally:
            _PREHEAT_BUSY = False

    asyncio.ensure_future(_bootstrap())

    # 清掉旧 socket
    if os.path.exists(SOCK):
        try:
            os.remove(SOCK)
        except Exception:
            pass
    server = await asyncio.start_unix_server(handle_client, path=SOCK)
    os.chmod(SOCK, 0o666)
    log("fnm-lite started, socket=" + SOCK)
    return server


def main():
    try:
        server = asyncio.get_event_loop().run_until_complete(async_main())
    except Exception as e:
        log("startup err", repr(e)[:160])
        sys.exit(1)

    def stop(sig, frame):
        log("signal %d, stopping" % sig)
        server.close()
        asyncio.get_event_loop().call_soon_threadsafe(asyncio.get_event_loop().stop)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        asyncio.get_event_loop().run_forever()
    finally:
        restore_socket()
        log("fnm-lite exited")


if __name__ == "__main__":
    main()
