# -*- coding: utf-8 -*-
"""
SeedHub索引:将 SeedHub(sidhub.cc)接入 MoviePilot 内建搜索。

原理:
- 通过 SitesHelper().add_indexer() 将 SeedHub 注册进搜索站点池(出现在搜索站点范围中);
- 通过 get_module() 提供 search_torrents 插件模块,搜索时对本站点返回结果,
  与系统模块结果合并进入统一搜索结果流;
- SeedHub 为两级结构(搜索页 -> 作品页 -> 磁力列表),磁力链接以 base64 形式
  内嵌在 /link_start/ 中转页脚本中,插件逐条解析并持久缓存(seed_id 与磁力不变);
- 站点存在换域名历史,自带 /worker-json-hosts/ 镜像接口,插件每日巡检自动切换。
"""
import base64
import asyncio
import functools
import math
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextvars import ContextVar, copy_context
from html import unescape
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional, Tuple, cast
from urllib.parse import parse_qs, quote, urljoin, urlsplit

import requests
from apscheduler.triggers.cron import CronTrigger
from requests.adapters import HTTPAdapter
from requests.structures import CaseInsensitiveDict
from urllib3.util import Timeout

from app.core.config import settings
from app.helper.sites import SitesHelper
from app.log import logger
from app.plugins import _PluginBase
from app.schemas.types import MediaType

# 搜索链路使用 app.core.context.TorrentInfo(dataclass,带 to_dict);
# 部分版本迁移到 app.schemas(pydantic),做兼容导入
try:
    from app.core.context import TorrentInfo
except ImportError:
    from app.schemas import TorrentInfo


_SOLVER_SLOTS = threading.BoundedSemaphore(2)
_DISCOVERY_SLOTS = threading.BoundedSemaphore(2)
_DISCOVERY_POOL = ThreadPoolExecutor(max_workers=2, thread_name_prefix="seedhub-discovery")
_CACHE_POOL = ThreadPoolExecutor(max_workers=1, thread_name_prefix="seedhub-cache")
_CACHE_STOP_WAIT_SECONDS = 2
_MAGNET_POOL = ThreadPoolExecutor(max_workers=2, thread_name_prefix="seedhub-magnet")
_MAGNET_SLOTS = threading.BoundedSemaphore(2)
_SOLVER_SEARCH_SECONDS = 60
_SOLVER_SEARCH_PAGE_SECONDS = 22
_SOLVER_PRIMARY_DETAIL_SECONDS = 18
_SOLVER_RESOLVE_RESERVE_SECONDS = 20
_SOLVER_RESOLVE_LIMIT = 4
_SOLVER_MAGNET_ATTEMPT_SECONDS = 22
_SOLVER_NEXT_MAGNET_RESERVE_SECONDS = 5
_CLEARANCE_RETRY_SECONDS = 1800
# Site limit seen per address: ~7 pages at once, then ~1 page/s; exceeding it blocks the address for ~60 s.
_CLEARANCE_BURST = 5
_CLEARANCE_RATE = 0.8
_CLEARANCE_SPACING_SECONDS = 0.25
_CLEARANCE_COOLDOWN_SECONDS = 60
_CLEARANCE_SOLVE_COST = 3
_CLEARANCE_FAILURE_LIMIT = 3
# A plain read given less time than this proves nothing about the path when it times out.
_CLEARANCE_VERDICT_SECONDS = 5
# With a working clearance a search stops asking for more magnets after this long, once it has something to show.
_CLEARANCE_RESOLVE_SECONDS = 8


class _Throttled(requests.RequestException):
    """No room for this request before its deadline; says nothing about the clearance."""


class _Pacer:
    """Token bucket that keeps clearance reads under the site's rate limit."""

    def __init__(self):
        self._lock = threading.Lock()
        self._tokens = float(_CLEARANCE_BURST)
        self._filled_at = time.monotonic()
        self._next_start = 0.0
        self._blocked_until = 0.0

    def _wait(self, now: float) -> Optional[float]:
        # Seconds until one request may start; None while the site is blocking this address.
        if now < self._blocked_until:
            return None
        self._tokens = min(_CLEARANCE_BURST, self._tokens + (now - self._filled_at) * _CLEARANCE_RATE)
        self._filled_at = now
        wait = max(0.0, (1 - self._tokens) / _CLEARANCE_RATE, self._next_start - now)
        # A wait below the clock's resolution would never elapse.
        return wait if wait > 1e-9 else 0.0

    def acquire(self, deadline: Optional[float]) -> bool:
        while True:
            with self._lock:
                now = time.monotonic()
                wait = self._wait(now)
                if wait == 0:
                    self._tokens -= 1
                    self._next_start = now + _CLEARANCE_SPACING_SECONDS
                    return True
            if wait is None or (deadline is not None and now + wait >= deadline):
                return False
            time.sleep(wait)

    def ready_by(self, deadline: float) -> bool:
        with self._lock:
            now = time.monotonic()
            wait = self._wait(now)
        return wait is not None and now + wait < deadline

    def charge(self, cost: float) -> None:
        with self._lock:
            self._wait(time.monotonic())
            self._tokens -= cost

    def penalize(self) -> None:
        with self._lock:
            self._blocked_until = time.monotonic() + _CLEARANCE_COOLDOWN_SECONDS


_PACER = _Pacer()


class _Clearance:
    """What the solver's browser was granted for one origin; kept in memory only."""
    __slots__ = ("origin", "agent", "cookies", "proven", "failures")

    def __init__(self, origin, agent: str, cookies: Dict[str, str]):
        self.origin, self.agent, self.cookies = origin, agent, cookies
        self.proven = False  # set once a plain request has been accepted with it
        self.failures = 0  # consecutive plain requests that got no answer


# What the owner looks for first, in points. Only the order of relay-page reads depends on it.
_PRIORITY_ZH_SUBTITLE = 40
# Subtitles in Chinese must be spelled out: a Chinese title or a Mandarin dub says nothing about them.
_ZH_SUBTITLE = re.compile(
    r"中文字幕|中字|中英(?:[双雙]字|字幕|[双雙][语語]字幕|特效)"
    r"|[简簡繁]{1,2}[体體中日英]{0,2}(?:字幕|[双雙][语語]|[内內][嵌封]|外[挂掛]|特效)"
    r"|(?<![A-Za-z])(?:CHS|CHT|BIG5)(?![A-Za-z])", re.I)
# "无中字", "暂无中文字幕", "不含简繁字幕": the note right before the marker says they are missing.
_ZH_SUBTITLE_DENIED = re.compile(r"(?:[无無非缺未]|不含|不[带帶]|[没沒]有|未[含带帶])[简簡繁体體中日英文]*$")
# One axis, best grade only. Dolby audio (Atmos, TrueHD, the site's own 杜比 tag) is not Dolby Vision.
_PRIORITY_RANGE = (
    (24, re.compile(r"(?<![A-Za-z0-9])(?:DV|DoVi)(?![A-Za-z0-9])|Dolby[ ._-]?Vision|杜比[视視]界", re.I)),
    (20, re.compile(r"(?<![A-Za-z0-9])HDR10(?:\+|Plus|P)(?![A-Za-z0-9])", re.I)),
    (18, re.compile(r"(?<![A-Za-z0-9])(?:HDR(?:10)?|HLG)(?![A-Za-z0-9])", re.I)),
    # Says so itself; an unlabelled row may still be HDR and ranks above it.
    (-4, re.compile(r"(?<![A-Za-z0-9])SDR(?![A-Za-z0-9])", re.I)),
)
# A line count in the release name is taken at its word. A bare 4K/UHD word or the site's 4K tag is trusted a
# little less, and not at all on a row that names a lower line count or says it was downscaled from 4K.
_PRIORITY_LINES = {4320: 22, 2160: 20, 1440: 14, 1080: 10, 720: 4}
_PRIORITY_UHD_UNCONFIRMED = 18
_LINES = re.compile(r"(?<!\d)(4320|2160|1440|1080|720|576|480)[pi](?![A-Za-z0-9])", re.I)
_UHD_WORD = re.compile(r"(?<![A-Za-z0-9])(?:4K|UHD)(?![A-Za-z0-9])", re.I)
_DOWNSCALED = re.compile(r"(?<![A-Za-z0-9])(?:DS4K|4KDS)(?![A-Za-z0-9])", re.I)
# Size: full marks inside the band (GB per film), fading by a third per halving below it and by half per
# doubling above it. It never removes a row, and a size that cannot be judged sits in the middle.
_PRIORITY_SIZE = 16
# GB per film, per 45-minute episode, per 24-minute episode: all the same bitrate as a 20-30 GB film.
_SIZE_BANDS = {"movie": (20.0, 30.0), "tv": (6.0, 10.0), "anime": (3.2, 5.3)}
_EPISODE_SIZE_LIMITS = (0.05, 40.0)  # outside this a row is not what its episode numbers claim
_COLLECTION = re.compile(r"合集|共\s*\d+\s*部|(?<![A-Za-z])(?:Collection|Trilogy|Duology)(?![A-Za-z])", re.I)
_EPISODE_RANGE = re.compile(r"(?<![A-Za-z])EP?(\d{1,4})\s*[-~]\s*(?:S\d{1,2})?(?:EP?)?(\d{1,4})"
                            r"(?:v\d|END|Fin(?:al)?|Complete)?(?![\dA-Za-z])"
                            r"|第\s*(\d{1,4})\s*[-~至到]\s*(\d{1,4})\s*[集话話]", re.I)
_EPISODE_TOTAL = re.compile(r"全\s*(\d{1,4})\s*[集话話]|(\d{1,4})\s*[集话話]全")
_EPISODE_SINGLE = re.compile(r"(?<![A-Za-z])(?:S\d{1,2})?EP?(\d{1,4})(?![\dA-Za-z])|第\s*(\d{1,4})\s*[集话話]"
                             r"|\s-\s(\d{1,4})(?:v\d)?(?=\s*(?:[\[(]|$))", re.I)


def _single_episode(title: str) -> Optional[int]:
    """The episode a row is, when its name plainly says it is one episode and not a pack."""
    if _EPISODE_RANGE.search(title) or _EPISODE_TOTAL.search(title):
        return None
    found = _EPISODE_SINGLE.search(title)
    return int(next(number for number in found.groups() if number is not None)) if found else None


def _episode_count(title: str) -> Optional[int]:
    """Episodes in a row, when its name says so plainly; season packs without a count stay unknown."""
    span = _EPISODE_RANGE.search(title)
    if span:
        first, last = (int(value) for value in span.groups() if value is not None)
        return last - first + 1 if last >= first else None
    total = _EPISODE_TOTAL.search(title)
    if total:
        return int(total.group(1) or total.group(2)) or None
    return 1 if _EPISODE_SINGLE.search(title) else None


def _size_priority(title: str, size: float, kind: Optional[str]) -> float:
    band = _SIZE_BANDS.get(kind or "")
    if kind == "movie":
        parts = None if _COLLECTION.search(title) else 1  # a collection's size says little about each film
    else:
        parts = _episode_count(title)
    gigabytes = size / 1024 ** 3 / parts if parts and size > 0 else 0.0
    if not band or gigabytes <= 0:
        return _PRIORITY_SIZE / 2
    if kind != "movie" and not _EPISODE_SIZE_LIMITS[0] <= gigabytes <= _EPISODE_SIZE_LIMITS[1]:
        return _PRIORITY_SIZE / 2
    low, high = band
    if gigabytes < low:
        fit = 1 - math.log2(low / gigabytes) / 3
    elif gigabytes > high:
        fit = 1 - math.log2(gigabytes / high) / 2
    else:
        fit = 1.0
    return round(_PRIORITY_SIZE * max(0.0, fit), 2)


def _seed_priority(title: str, features: List[str], size: float, kind: Optional[str]) -> float:
    """How much a magnet row matches the owner's preferences; unknown traits cost nothing."""
    score = _size_priority(title, size, kind)
    if any(not _ZH_SUBTITLE_DENIED.search(title[:found.start()]) for found in _ZH_SUBTITLE.finditer(title)):
        score += _PRIORITY_ZH_SUBTITLE
    score += next((points for points, marker in _PRIORITY_RANGE if marker.search(title)), 0)
    lines = {int(found) for found in _LINES.findall(title)}
    if lines:
        score += _PRIORITY_LINES.get(min(lines), 0)
    elif not _DOWNSCALED.search(title) and (_UHD_WORD.search(title) or "4K" in features):
        score += _PRIORITY_UHD_UNCONFIRMED
    return score


class _IPv4Adapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        # The solver's browser leaves through Docker's IPv4 NAT; its clearance is bound to that address.
        kwargs["source_address"] = ("0.0.0.0", 0)
        return super().init_poolmanager(*args, **kwargs)


def _ipv4_get(url: str, headers: Dict[str, str], cookies: Dict[str, str], timeout: float):
    with requests.Session() as session:
        session.trust_env = False
        session.mount("https://", _IPv4Adapter())
        session.mount("http://", _IPv4Adapter())
        return session.get(url, headers=headers, cookies=cookies, timeout=timeout, allow_redirects=False)


class SeedHubIndexer(_PluginBase):
    # 插件名称
    plugin_name = "SeedHub索引"
    # 插件描述
    plugin_desc = "将 SeedHub 接入内建搜索，公开磁力资源进入统一搜索结果，支持镜像域名自动切换。"
    # 插件图标
    plugin_icon = "https://sidhub.cc/favicon.ico"
    # 插件版本
    plugin_version = "1.5.0"
    # 插件作者
    plugin_author = "Anniversor"
    # 作者主页
    author_url = "https://github.com/Anniversor"
    # 插件配置项ID前缀
    plugin_config_prefix = "seedhubindexer_"
    # 加载顺序
    plugin_order = 21
    # 可使用的用户级别
    auth_level = 1

    # 站点标识(注册进索引池;TorrentInfo.site 为 int 型,须用数字)
    SITE_ID = 92101
    SITE_NAME = "SeedHub"

    # 默认镜像(与站点 /worker-json-hosts/ 保持一致)
    DEFAULT_MIRRORS = [
        "https://sidhub.cc",
        "https://seedog.cc",
        "https://seeduck.cc",
        "https://hubdog.cc",
    ]

    UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
          "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")

    # 私有属性
    _enabled = False
    _proxy = False
    _domain = "https://sidhub.cc"
    _max_movies = 5
    _max_seeds = 20
    _resolve_budget = 30
    _timeout = 10
    _flaresolverr_url = ""
    _flaresolverr_timeout = 36
    _registered = False

    def __init__(self):
        super().__init__()
        self._magnet_cache: Dict[str, str] = {}
        self._cache_lock = threading.Lock()
        self._cache_idle = threading.Condition(self._cache_lock)
        self._cache_loaded = False
        self._cache_stopping = False
        self._cache_write_failed = False
        self._cache_dirty = False
        self._cache_pending = False
        self._search_solver: ContextVar[Optional[Tuple[str, int]]] = ContextVar("seedhub_search_solver", default=None)
        self._clearance: Optional[_Clearance] = None
        self._clearance_blocked_until = 0.0
        self._solve_gate = threading.Lock()

    def init_plugin(self, config: dict = None):
        if config:
            self._enabled = bool(config.get("enabled"))
            self._proxy = bool(config.get("proxy"))
            self._domain = (config.get("domain") or "https://sidhub.cc").strip().rstrip("/")
            if not self._domain.startswith("http"):
                self._domain = f"https://{self._domain}"
            self._max_movies = self.__to_int(config.get("max_movies"), 5, 1, 20)
            self._max_seeds = self.__to_int(config.get("max_seeds"), 20, 1, 100)
            self._resolve_budget = self.__to_int(config.get("resolve_budget"), 30, 1, 100)
            self._timeout = self.__to_int(config.get("timeout"), 10, 3, 60)
        config = config or {}
        solver_url = str(config.get("flaresolverr_url") or "").strip().rstrip("/")
        valid_solver_url = self.__origin(solver_url) and not any(c in solver_url for c in "?#")
        self._flaresolverr_url = solver_url if valid_solver_url else ""
        if solver_url and not self._flaresolverr_url:
            logger.warn("SeedHub FlareSolverr 地址无效，使用直连")
        self._flaresolverr_timeout = self.__to_int(config.get("flaresolverr_timeout"), 36, 3, 60)

        # 磁力缓存(seed_id -> magnet,磁力不变可长期复用)
        if not self._cache_loaded:
            self._magnet_cache = self.get_data("magnet_map") or {}
            self._cache_loaded = True

        # 停掉旧的注册确认定时器(重载场景)
        self.__cancel_ensure_timer()

        if self._enabled:
            # 站点索引池在系统启动时晚于插件初始化完成加载,
            # 立即注册通常无效,需延迟注册并确认在列
            self._ensure_attempts = 0
            self.__schedule_ensure(delay=15)

    @staticmethod
    def __to_int(value, default, lo, hi):
        try:
            return max(lo, min(hi, int(str(value).strip())))
        except (TypeError, ValueError):
            return default

    # region 站点注册

    def __build_indexer(self) -> dict:
        """
        构造注册用索引器定义。不含 search/torrents 配置,
        系统通用爬虫对其空转返回 [],结果完全由本插件模块提供。
        """
        return {
            "id": self.SITE_ID,
            "name": self.SITE_NAME,
            "domain": f"{self._domain}/",
            "url": f"{self._domain}/",
            "encoding": "UTF-8",
            "public": True,
            "proxy": self._proxy,
            "language": "zh",
            "ua": self.UA,
        }

    def __domain_key(self) -> str:
        return re.sub(r"^https?://", "", self._domain).strip("/").lower()

    def __cancel_ensure_timer(self):
        timer = getattr(self, "_ensure_timer", None)
        if timer:
            try:
                timer.cancel()
            except Exception:
                pass
            self._ensure_timer = None

    def __schedule_ensure(self, delay: int):
        self.__cancel_ensure_timer()
        timer = threading.Timer(delay, self.__ensure_registered)
        timer.daemon = True
        self._ensure_timer = timer
        timer.start()

    def __pool_entry(self, helper) -> Optional[dict]:
        """
        在索引池中查找本站点(按域名匹配,合并后的 id 为站点表自增 id)。
        """
        key = self.__domain_key()
        for indexer in (helper.get_indexers() or []):
            dom = str(indexer.get("domain") or indexer.get("url") or "").lower()
            if key and key in dom:
                return indexer
        return None

    def __ensure_site_row(self, domain_key: str) -> bool:
        """
        确保站点管理表存在本站记录(get_indexers 只返回站点表内的站点)。
        """
        try:
            from app.db.site_oper import SiteOper
            oper = SiteOper()
            if oper.exists(domain_key):
                return True
            ok, msg = oper.add(
                name=self.SITE_NAME,
                url=f"{self._domain}/",
                domain=domain_key,
                ua=self.UA,
                pri=21,
                rss="",
                cookie="",
                public=1,
                proxy=1 if self._proxy else 0,
                render=0,
                timeout=self._timeout,
            )
            logger.info(f"SeedHub 站点管理记录创建:{ok} {msg}")
            return ok or "已存在" in (msg or "")
        except Exception as e:
            logger.error(f"SeedHub 站点管理记录创建出错:{str(e)}")
            return False

    def __ensure_registered(self):
        """
        确认本站点已进搜索索引池。索引池 = 索引定义 ∩ 站点管理表,
        且认证加载晚于插件初始化,故:池未就绪则重试;就绪后先补
        站点表记录、再注册索引定义,回读确认。
        """
        try:
            helper = SitesHelper()
            pool = helper.get_indexers() or []
            if not pool:
                logger.info("SeedHub 索引池尚未就绪(认证加载未完成),稍后重试注册...")
                self.__retry_ensure()
                return
            entry = self.__pool_entry(helper)
            if entry:
                self._registered = True
                logger.info(f"SeedHub 已在搜索索引池:id={entry.get('id')} "
                            f"name={entry.get('name')} domain={entry.get('domain')}")
                return
            domain_key = self.__domain_key()
            self.__ensure_site_row(domain_key)
            ret = helper.add_indexer(domain_key, self.__build_indexer())
            entry = self.__pool_entry(helper)
            self._registered = entry is not None
            logger.info(f"SeedHub 注册:add_indexer={ret},回读在列={self._registered}"
                        f"{',id=' + str(entry.get('id')) if entry else ''}(池 {len(helper.get_indexers() or [])} 个)")
            if not self._registered:
                self.__retry_ensure()
        except Exception as e:
            logger.error(f"SeedHub 注册确认出错:{str(e)}")
            self.__retry_ensure()

    def __retry_ensure(self):
        self._ensure_attempts = getattr(self, "_ensure_attempts", 0) + 1
        if self._ensure_attempts < 20:
            self.__schedule_ensure(delay=30)
        else:
            logger.error("SeedHub 多次注册后仍未进入索引池,放弃。"
                         "可能当前 MoviePilot 版本限制自定义索引站点。")

    def __register_indexer(self):
        """
        域名切换后重注册入口(池已就绪场景)。
        """
        try:
            helper = SitesHelper()
            domain_key = self.__domain_key()
            self.__ensure_site_row(domain_key)
            ret = helper.add_indexer(domain_key, self.__build_indexer())
            entry = self.__pool_entry(helper)
            self._registered = entry is not None
            logger.info(f"SeedHub 索引站点注册:{domain_key} add_indexer={ret} 在列={self._registered}")
        except Exception as e:
            self._registered = False
            logger.error(f"SeedHub 索引站点注册出错:{str(e)}")

    # endregion

    # region 插件模块(搜索入口)

    def __own_site(self) -> Optional[dict]:
        """索引池里的本站记录(站点 id/名称/优先级/下载器);站点被停用或尚未入池时为 None"""
        try:
            return self.__pool_entry(SitesHelper())
        except Exception as e:
            logger.debug(f"{self.SITE_NAME} 读取索引池失败:{str(e)}")
            return None

    # V3 同步搜索链里带本次站点选择的函数(参数名 sites);上游改名时退回系统"搜索站点"设置
    _SEARCH_FRAMES = ("_search_all_sites", "_iter_torrent_events")

    def __site_selected(self, site_id, selected=None) -> bool:
        """
        V3 对插件资源源不做站点勾选过滤(每次搜索无条件调用一次、结果直接合并),订阅限定了站点时本站
        结果也会混进去,而 V2 只在勾选了本站时才调用。搜索链调用插件时,调用栈上还挂着带本次 sites 参数的
        搜索函数:同步链(订阅搜索等)在同一线程里直接调用,异步链由协程入口 async_search_torrents 先取回。
        与宿主一致:本次未指定站点时用系统"搜索站点"设置,两者都为空表示全部站点。
        """
        if selected is None:
            selected = self.__caller_sites()
        if selected is None:
            selected = self.__indexer_sites()
            if not selected:
                return True
        try:
            return int(site_id) in {int(s) for s in selected}
        except (TypeError, ValueError):
            return True

    def __caller_sites(self) -> Optional[list]:
        """从分页来源或旧搜索入口获取本轮允许的站点，None 表示上下文未知。"""
        selected = None
        frame = sys._getframe(1)
        try:
            for _ in range(40):
                if frame is None:
                    break
                code = frame.f_code
                if (code.co_qualname == "SearchSources.fetch"
                        and frame.f_globals.get("__name__") == "app.chain.search.scan"):
                    # V3 paging builds the allowed indexers before dispatching one common plugin source.
                    indexers = getattr(frame.f_locals.get("self"), "sites", None)
                    if isinstance(indexers, dict):
                        return list(indexers)  # An empty intersection is an explicit deny, not a fallback.
                if code.co_name in self._SEARCH_FRAMES and "sites" in code.co_varnames:
                    selected = frame.f_locals.get("sites")
                    break
                frame = frame.f_back
        except Exception as e:
            logger.debug(f"{self.SITE_NAME} 读取本次搜索站点失败:{str(e)}")
            selected = None
        finally:
            del frame
        return list(selected) if selected else None

    @staticmethod
    def __indexer_sites() -> list:
        """系统"搜索站点"设置(空 = 全部站点)"""
        try:
            from app.application.configuration import get_configured_system_config
            from app.schemas.types import SystemConfigKey
            return list(get_configured_system_config().get(SystemConfigKey.IndexerSites) or [])
        except Exception:
            pass
        try:
            from app.db.systemconfig_oper import SystemConfigOper
            from app.schemas.types import SystemConfigKey
            return list(SystemConfigOper().get(SystemConfigKey.IndexerSites) or [])
        except Exception:
            return []

    def get_module(self) -> Dict[str, Any]:
        """
        声明插件模块:同步与异步搜索共用同一实现(异步链路会自动切线程池)。
        """
        return {
            "search_torrents": self.search_torrents,
            "async_search_torrents": self.async_search_torrents,
        }

    async def async_search_torrents(self, site: dict = None, keyword=None,
                                    mtype: MediaType = None, cat: Optional[str] = None,
                                    page: Optional[int] = 0, **kwargs) -> Optional[List[TorrentInfo]]:
        """
        异步搜索入口:宿主对协程函数直接在事件循环里 await,此刻调用栈上还挂着本次搜索的协程帧,
        先取回站点选择,再把阻塞的搜索交给线程池(直接注册同步函数时宿主在线程池里调用,取不到调用栈)
        """
        kwargs["_selected"] = None if site else self.__caller_sites()
        call = functools.partial(self.search_torrents, site=site, keyword=keyword, mtype=mtype,
                                 cat=cat, page=page, **kwargs)
        try:
            from app.runtime.execution import run_in_threadpool_to_completion
        except Exception:
            return await asyncio.to_thread(call)
        return await run_in_threadpool_to_completion(call)

    def search_torrents(self, site: dict = None, keyword=None,
                        mtype: MediaType = None, cat: Optional[str] = None,
                        page: Optional[int] = 0, **kwargs) -> Optional[List[TorrentInfo]]:
        """
        插件搜索模块:仅处理本站点,其他站点返回 None 放行系统模块。
        """
        if not self.get_state():
            return None
        if mtype is not None and mtype == getattr(MediaType, "MUSIC", None):
            # 影视资源源,音乐搜索不参与
            return None
        if site:
            # V2:搜索链按站点逐个调用;按域名识别本站点(索引池合并后 id 为站点表自增 id,不可预知)
            site_domain = str(site.get("domain") or site.get("url") or "").lower()
            if self.__domain_key() not in site_domain:
                return None
        else:
            # V3:插件资源源模式,每次搜索只调用一次且不传站点(site={});
            # 用索引池里的本站记录填充结果的站点/下载器字段,站点被停用或未入池时不搜
            site = self.__own_site()
            if not site:
                return None
            if not self.__site_selected(site.get("id"), kwargs.pop("_selected", None)):
                # 本次搜索(如限定了站点的订阅)没勾选本站
                return None
        if page:
            return []
        # 关键词可能为列表(批量),取前两个依次尝试
        keywords = [k for k in (keyword if isinstance(keyword, list) else [keyword]) if k]
        if not keywords:
            # 浏览模式(无关键词)不支持
            return []
        solver_config = (self._flaresolverr_url, self._flaresolverr_timeout)
        context_token = self._search_solver.set(solver_config)
        try:
            deadline = time.monotonic() + _SOLVER_SEARCH_SECONDS if solver_config[0] else None
            for index, kw in enumerate(keywords[:2]):
                if deadline is not None and time.monotonic() >= deadline:
                    break
                # One shared deadline. A later keyword can use spare time from a failed first lookup.
                results = (self.__do_search(site, str(kw), mtype, deadline, True) if deadline is not None and index
                           else self.__do_search(site, str(kw), mtype, deadline))
                if results:
                    return results
            return []
        except Exception as e:
            logger.error(f"SeedHub 搜索出错:{str(e)}")
            return []
        finally:
            self._search_solver.reset(context_token)

    def __solver_config(self) -> Tuple[str, int]:
        config = self._search_solver.get()
        return config if config is not None else (self._flaresolverr_url, self._flaresolverr_timeout)

    # endregion

    # region 站点抓取

    @staticmethod
    def __origin(url: str):
        try:
            parts = urlsplit(url)
            if parts.scheme in ("http", "https") and parts.hostname and parts.username is None:
                port = parts.port if parts.port is not None else (443 if parts.scheme == "https" else 80)
                return parts.scheme, parts.hostname, port
        except (ValueError, TypeError, AttributeError):
            pass
        return None

    @staticmethod
    def __challenge(response) -> bool:
        headers = CaseInsensitiveDict(getattr(response, "headers", None) or {})
        if response.status_code == 403 or headers.get("cf-mitigated", "").lower() == "challenge":
            return True
        # Normal pages can also embed Cloudflare's challenge-platform JS.
        return bool(re.search(r'<title[^>]*>\s*Just a moment|<form\b[^>]*\bid\s*=\s*["\']challenge-form["\']',
                              response.text[:32768], re.I))

    def __request(self, url: str, retries: int = 1, deadline: Optional[float] = None):
        """
        瞬时失败(超时/连接异常/非200)自动重试:请求失败不等于站点无结果,
        中文关键词是 SeedHub 唯一有效索引,一次抖动不该让整轮搜索空手而归。
        """
        solver_url, _ = self.__solver_config()
        origin = self.__origin(url)
        if solver_url:
            expected = self.__origin(self._domain)
            if not expected or origin != expected:
                return None
        res = None
        for attempt in range(retries + 1):
            if deadline is not None and time.monotonic() >= deadline:
                return None
            # Only ever the clearance issued for this very origin.
            clearance = self.__usable_clearance(origin) if solver_url else None
            try:
                res, final_url = self.__direct_get(url, deadline, clearance)
            except _Throttled:
                return None
            except requests.RequestException:
                res, final_url = None, url
                if clearance is not None:
                    clearance.failures += 1
                    if not clearance.proven or clearance.failures >= _CLEARANCE_FAILURE_LIMIT:
                        # The plain path does not work (any more): hand the page to the solver.
                        return self.__refresh(url, deadline, clearance)
            if solver_url and res is not None and self.__challenge(res):
                return self.__refresh(final_url, deadline, clearance)
            if res is not None and clearance is not None:
                clearance.failures = 0  # any answer means the path is alive
            if res is not None and res.status_code == 200:
                if clearance is not None:
                    clearance.proven = True
                return res
            if attempt < retries:
                if deadline is not None and deadline - time.monotonic() <= 2:
                    break
                logger.warn(f"SeedHub 请求失败(第{attempt + 1}次),2秒后重试:{url}")
                time.sleep(2)
        return res

    def __usable_clearance(self, origin) -> Optional[_Clearance]:
        clearance = self._clearance
        if clearance is None or clearance.origin != origin or time.monotonic() < self._clearance_blocked_until:
            return None
        return clearance

    def __refresh(self, url: str, deadline: Optional[float], stale: Optional[_Clearance]):
        # One browser launch serves every request that met the same challenge.
        wait = max(0, deadline - time.monotonic()) if deadline is not None else -1
        if not self._solve_gate.acquire(timeout=wait):
            return None
        try:
            current = self.__usable_clearance(self.__origin(url))
            if current is not None and current is not stale:
                try:
                    res, url = self.__direct_get(url, deadline, current)
                except requests.RequestException:
                    return None
                if res is None or not self.__challenge(res):
                    if res is not None and res.status_code == 200:
                        current.proven = True
                    return res
                stale = current
            if stale is not None and self._clearance is stale:
                self._clearance = None
                if not stale.proven or stale.failures >= _CLEARANCE_FAILURE_LIMIT:
                    # Not accepted or not reachable from here (e.g. another egress address): keep to the solver for a while.
                    self._clearance_blocked_until = time.monotonic() + _CLEARANCE_RETRY_SECONDS
                    logger.warn(f"SeedHub 通行凭据直读未被站点接受，{_CLEARANCE_RETRY_SECONDS // 60} 分钟内改为逐页求解")
            if time.monotonic() >= self._clearance_blocked_until:
                res = self.__solve(url, deadline)
                if res is not None and self.__usable_clearance(self.__origin(url)) is None:
                    # The solver handed out nothing reusable: stop queueing solves behind each other.
                    self._clearance_blocked_until = time.monotonic() + _CLEARANCE_RETRY_SECONDS
                return res
        finally:
            self._solve_gate.release()
        # Page by page: nothing to share, so solves run side by side as before.
        return self.__solve(url, deadline)

    def __direct_get(self, url: str, deadline: Optional[float], clearance=None):
        from app.utils.http import RequestUtils
        solver = bool(self.__solver_config()[0])
        expected = self.__origin(url)
        for _ in range(4):
            remaining = deadline - time.monotonic() if deadline is not None else self._timeout
            if remaining <= 0:
                break
            if clearance is not None:
                if not _PACER.acquire(deadline):
                    raise _Throttled()
                if deadline is not None:
                    # Waiting for a turn used up part of the budget.
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise _Throttled()
                granted = min(self._timeout, remaining)
                try:
                    res = _ipv4_get(url, {"User-Agent": clearance.agent, "Referer": f"{self._domain}/"},
                                    clearance.cookies, granted)
                except requests.RequestException:
                    # A stalled body surfaces as a connection error, so the exception type cannot tell.
                    if granted < min(self._timeout, _CLEARANCE_VERDICT_SECONDS):
                        # Cut short by the caller's deadline, not by the path.
                        raise _Throttled()
                    raise
                if res.status_code == 429:
                    clearance.failures = 0  # an answer all the same
                    _PACER.penalize()
                    logger.warn(f"SeedHub 站点限流，{_CLEARANCE_COOLDOWN_SECONDS} 秒内不再请求")
                    raise _Throttled()
            else:
                res = RequestUtils(
                    ua=self.UA, timeout=min(self._timeout, remaining), referer=f"{self._domain}/",
                    proxies=settings.PROXY if self._proxy else None,
                ).get_res(url, allow_redirects=not solver)
            if deadline is not None and time.monotonic() >= deadline:
                break
            if not solver or res is None or res.status_code not in (301, 302, 303, 307, 308):
                return res, url
            headers = CaseInsensitiveDict(getattr(res, "headers", None) or {})
            if not headers.get("Location") or self.__challenge(res):
                return res, url
            try:
                target = urljoin(url, headers["Location"])
            except ValueError:
                break
            if self.__origin(target) != expected:
                break
            url = target
        return None, url

    def __solve(self, url: str, deadline: Optional[float]):
        solver_url, solver_timeout = self.__solver_config()
        started = time.monotonic()
        limit = solver_timeout + 2
        deadline = min(deadline, started + limit) if deadline is not None else started + limit
        if not _SOLVER_SLOTS.acquire(timeout=max(0, deadline - started)):
            logger.warn("SeedHub FlareSolverr 并发队列超时")
            return None
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 1:
                return None
            timeout_ms = min(solver_timeout * 1000, int((remaining - 1) * 1000))
            with requests.Session() as session:
                session.trust_env = False
                # HTTPAdapter accepts urllib3 Timeout; the requests stubs omit it.
                transport_timeout = cast(Any, Timeout(total=remaining, connect=min(2, remaining)))
                response = session.post(f"{solver_url}/v1", json={
                    "cmd": "request.get", "url": url, "maxTimeout": max(1, timeout_ms),
                }, timeout=transport_timeout, allow_redirects=False)
                if response.status_code != 200:
                    raise ValueError("unexpected solver HTTP status")
                body = response.json()
                solution = body.get("solution") if isinstance(body, dict) and body.get("status") == "ok" else None
            if (not isinstance(solution, dict) or solution.get("status") != 200
                    or not isinstance(solution.get("response"), str) or not solution["response"]
                    or self.__origin(solution.get("url", "")) != self.__origin(url)):
                raise ValueError("invalid solver result")
            result = SimpleNamespace(status_code=200, text=solution["response"])
            if self.__challenge(result):
                raise ValueError("challenge response")
            self.__keep_clearance(url, solution)
        except (requests.RequestException, ValueError) as exc:
            logger.warn(f"SeedHub FlareSolverr 请求失败 ({type(exc).__name__})")
            return None
        finally:
            _SOLVER_SLOTS.release()
        if time.monotonic() >= deadline:
            return None
        logger.info(f"SeedHub FlareSolverr {urlsplit(url).path.split('/')[1]} HTTP 200 "
                    f"{time.monotonic() - started:.1f}s")
        return result

    def __keep_clearance(self, url: str, solution: dict) -> None:
        cookies = solution.get("cookies")
        if not isinstance(cookies, list) or time.monotonic() < self._clearance_blocked_until:
            # Plain reads are suspended (or there is nothing to keep): this was a page-by-page solve.
            return
        host = urlsplit(url).hostname or ""
        agent = solution.get("userAgent")
        value = None
        for cookie in cookies:
            if not isinstance(cookie, dict) or cookie.get("name") != "cf_clearance":
                continue
            domain = str(cookie.get("domain") or "").lstrip(".").lower()
            if domain and (host == domain or host.endswith("." + domain)):
                value = cookie.get("value")
        # Header-safe values only: a malformed one would fail every later request instead of this solve.
        if (isinstance(agent, str) and re.fullmatch(r"[\x20-\x7e]{1,512}", agent)
                and isinstance(value, str) and re.fullmatch(r"[\x21\x23-\x2b\x2d-\x3a\x3c-\x5b\x5d-\x7e]{1,4096}", value)):
            self._clearance = _Clearance(self.__origin(url), agent, {"cf_clearance": value})
            # The browser's own page loads count against the same address.
            _PACER.charge(_CLEARANCE_SOLVE_COST)
            logger.info("SeedHub 已取得站点通行凭据，后续页面直读")

    def __discover(self, keyword: str, mtype: Optional[MediaType], deadline: Optional[float],
                   publish: Callable[[List[dict]], None]) -> List[Tuple[str, str]]:
        # 1. 搜索页:取作品条目
        search_url = f"{self._domain}/s/{quote(keyword, safe='')}/"
        search_deadline = min(deadline, time.monotonic() + _SOLVER_SEARCH_PAGE_SECONDS) if deadline is not None else None
        res = self.__request(search_url, deadline=search_deadline)
        if res is None or res.status_code != 200:
            logger.warn(f"SeedHub 搜索页请求失败:{search_url} "
                        f"status={res.status_code if res is not None else None}")
            return []
        movies = self.__parse_search_page(res.text)
        if not movies:
            logger.info(f"SeedHub 搜索无结果:{keyword}")
            return []

        exact_ids = set()
        if deadline is not None:
            # Only reorder on unambiguous title equality, preserving site order within each group.
            normalized = " ".join(keyword.split()).casefold()
            exact_ids = {mid for mid, title in movies if " ".join(unescape(title).split()).casefold() == normalized}
            movies.sort(key=lambda item: item[0] not in exact_ids)

        return self.__discover_details(movies[:self._max_movies], mtype, deadline, publish)

    def __discover_details(self, movies: List[Tuple[str, str]], mtype: Optional[MediaType], deadline: Optional[float],
                           publish: Callable[[List[dict]], None]) -> List[Tuple[str, str]]:
        # Resolve the first batch before fetching other works, unless solver mode is off.
        for index, (mid, mtitle) in enumerate(movies):
            detail_deadline = min(deadline, time.monotonic() + _SOLVER_PRIMARY_DETAIL_SECONDS) if deadline is not None else None
            if detail_deadline is not None and time.monotonic() >= detail_deadline:
                break
            try:
                rows = self.__fetch_movie_rows(mid, mtitle, mtype, detail_deadline)
                if rows and (detail_deadline is None or time.monotonic() < detail_deadline):
                    publish(rows)
                    if deadline is not None:
                        return movies[index + 1:]
            except Exception as e:
                logger.warn(f"SeedHub 作品页解析失败 movies/{mid}:{str(e)}")
        return []

    @staticmethod
    def __gather_discovery(deadline: float, task: Callable, *args) -> Tuple[List[dict], List[Tuple[str, str]]]:
        if time.monotonic() >= deadline or not _DISCOVERY_SLOTS.acquire(blocking=False):
            return [], []
        collected: List[dict] = []
        lock = threading.Lock()

        def publish(batch: List[dict]) -> None:
            with lock:
                if time.monotonic() < deadline:
                    collected.extend(batch)

        try:
            future = _DISCOVERY_POOL.submit(copy_context().run, task, *args, deadline, publish)
        except Exception:
            _DISCOVERY_SLOTS.release()
            raise
        future.add_done_callback(lambda _: _DISCOVERY_SLOTS.release())
        remaining = []
        try:
            remaining = future.result(timeout=max(0, deadline - time.monotonic())) or []
        except TimeoutError:
            future.cancel()
            logger.info("SeedHub 搜索/详情发现达到时间上限，保留已有条目")
        with lock:
            return list(collected), remaining

    def __do_search(self, site: dict, keyword: str, mtype: MediaType = None,
                    deadline: Optional[float] = None, alternate_keyword: bool = False) -> List[TorrentInfo]:
        started = time.monotonic()
        if deadline is None:
            rows: List[dict] = []
            self.__discover(keyword, mtype, None, rows.extend)
            if not rows:
                return []
            resolved, cache_hits, fetched, skipped = self.__resolve_rows(rows)
        else:
            reserve = _SOLVER_RESOLVE_RESERVE_SECONDS
            if alternate_keyword:
                reserve = min(reserve, max(1, (deadline - time.monotonic()) / 3))
            rows, remaining = self.__gather_discovery(deadline - reserve, self.__discover, keyword, mtype)
            tried: set[str] = set()
            resolved, cache_hits, fetched, skipped = [], 0, 0, 0
            returned: set[str] = set()
            # Plain reads work: collect what the site's rate limit allows in a few seconds, across works.
            soft = (time.monotonic() + _CLEARANCE_RESOLVE_SECONDS
                    if self.__usable_clearance(self.__origin(self._domain)) else None)
            while rows:
                # Leave time to look at another work if this work's seed links prove unusable.
                resolve_deadline = deadline - min(6, max(0, (deadline - time.monotonic()) / 4)) if remaining else deadline
                # A seed can be listed under several works; return it once.
                batch = self.__resolve_rows([row for row in rows if row["seed_id"] not in returned],
                                            resolve_deadline, tried, 2 if remaining else None, soft, bool(resolved))
                resolved += batch[0]
                returned.update(row["seed_id"] for row in batch[0])
                cache_hits, fetched, skipped = cache_hits + batch[1], fetched + batch[2], skipped + batch[3]
                if not remaining or time.monotonic() >= deadline:
                    break
                if resolved and (soft is None or not _PACER.ready_by(soft)
                                 or not self.__usable_clearance(self.__origin(self._domain))):
                    break
                reserve = min(_SOLVER_RESOLVE_RESERVE_SECONDS, max(1, (deadline - time.monotonic()) / 3))
                rows, remaining = self.__gather_discovery(deadline - reserve, self.__discover_details, remaining, mtype)

        # 4. 构造 TorrentInfo(站点身份字段取自索引池合并后的 site 字典)
        torrents = []
        for row in resolved:
            torrents.append(TorrentInfo(
                site=site.get("id"),
                site_name=site.get("name") or self.SITE_NAME,
                site_ua=self.UA,
                site_proxy=self._proxy,
                site_order=site.get("pri") or 0,
                # 透传站点配置的下载器,支持定向路由(如 115离线下载器)
                site_downloader=site.get("downloader"),
                title=row["title"],
                description=row["description"],
                enclosure=row["magnet"],
                page_url=row["page_url"],
                size=row["size"],
                seeders=0,
                peers=0,
                grabs=0,
                pubdate=row["pubdate"],
                uploadvolumefactor=1.0,
                downloadvolumefactor=0.0,
            ))
        logger.info(f"SeedHub 搜索 {keyword} 用时 {time.monotonic() - started:.1f} 秒，返回 {len(torrents)} 条"
                    f"(缓存命中 {cache_hits},新解析 {fetched},超预算跳过 {skipped})")
        return torrents

    def __parse_search_page(self, html: str) -> List[Tuple[str, str]]:
        """
        解析搜索页,返回 [(movie_id, 标题)],按页面顺序去重。
        """
        items: List[Tuple[str, str]] = []
        seen = set()
        headings = {}
        if self.__solver_config()[0]:
            # Search cards may put the exact title next to a '#' link, not inside the link.
            headings = {
                mid: re.sub(r"<[^>]+>", "", title).strip()
                for mid, title in re.findall(
                    r'<h2\b[^>]*>\s*<a\b[^>]*\shref="/movies/(\d+)/"[^>]*>\s*#\s*</a>'
                    r'((?:(?!<h2\b).)*?)</h2\s*>', html, re.S
                )
            }
        for m in re.finditer(r'<a[^>]+href="/movies/(\d+)/"[^>]*>(.*?)</a>', html, re.S):
            mid = m.group(1)
            text = headings.get(mid, "").strip() or re.sub(r"<[^>]+>", "", m.group(2)).strip()
            if mid in seen:
                continue
            if not text or text == "#":
                # 海报/锚点链接,标题在同 id 的另一个链接上
                continue
            seen.add(mid)
            items.append((mid, text))
        # 仅有海报链接没抓到标题的兜底
        if not items:
            for m in re.finditer(r'href="/movies/(\d+)/"', html):
                mid = m.group(1)
                if mid not in seen:
                    seen.add(mid)
                    items.append((mid, ""))
        return items

    def __fetch_movie_rows(self, mid: str, mtitle: str, mtype: MediaType = None,
                           deadline: Optional[float] = None) -> List[dict]:
        """
        拉取作品页磁力列表,返回未解析磁力的行信息。
        """
        page_url = f"{self._domain}/movies/{mid}/"
        res = self.__request(page_url, deadline=deadline)
        if res is None or res.status_code != 200:
            logger.warn(f"SeedHub 作品页请求失败:{page_url}")
            return []
        html = res.text

        # 站内分类:1=电影 2=动漫 3=剧集;动漫两类均可能,仅排除明确不符的
        cat_m = re.search(r'href="/categories/(\d)/types/', html)
        cat_id = int(cat_m.group(1)) if cat_m else 0
        if mtype == MediaType.MOVIE and cat_id == 3:
            return []
        if mtype == MediaType.TV and cat_id == 1:
            return []

        # 磁力列表限定在第一个 seeds 列表内(其后的 pan-links 为网盘,不采集)
        block_m = re.search(r'<ul class="seeds".*?</ul>', html, re.S)
        if not block_m:
            return []
        kind = {1: "movie", 3: "tv"}.get(cat_id) or {MediaType.MOVIE: "movie",
                                                      MediaType.TV: "anime" if cat_id == 2 else "tv"}.get(mtype)

        rows = []
        for li in re.finditer(r"<li>(.*?)</li>", block_m.group(0), re.S):
            chunk = li.group(1)
            sid_m = re.search(r"seed_id=(\d+)", chunk)
            title_m = re.search(r'title="([^"]+)"', chunk)
            if not sid_m or not title_m:
                continue
            raw_title = title_m.group(1).strip()
            # 去掉标题尾部的 [62G] 大小标记
            clean_title = re.sub(r"\s*\[[^\[\]]*]$", "", raw_title).strip()
            size_m = re.search(r'<code class="size">([^<]+)</code>', chunk)
            feats = re.findall(r'<code class="seed-feature">([^<]+)</code>', chunk)
            time_m = re.search(r'<span class="create-time"[^>]*>([^<]+)</span>', chunk)
            pubdate = (time_m.group(1).strip() + ":00") if time_m else None
            size = self.__parse_size(size_m.group(1) if size_m else "")
            rows.append({
                "seed_id": sid_m.group(1),
                "title": clean_title,
                "description": " ".join(x for x in [mtitle] + feats if x),
                "size": size,
                "pubdate": pubdate,
                "page_url": page_url,
                # Scored on the name as listed: the bracket cut off above is not always the size.
                "priority": _seed_priority(unescape(raw_title), feats, size, kind),
                "episode": None if kind == "movie" else _single_episode(unescape(raw_title)),
            })
        # A series still airing: its newest few episodes keep one place each (their best row), or the latest
        # episode would never be read behind the better rows of older ones. The site lists newest first.
        held: Dict[int, dict] = {}
        for row in rows:
            if row["episode"] is None:
                continue
            if row["episode"] not in held:
                if len(held) < self._max_seeds // 4:
                    held[row["episode"]] = row
            elif row["priority"] > held[row["episode"]]["priority"]:
                held[row["episode"]] = row
        # A search can afford few relay pages, so the preferred rows go first.
        rows.sort(key=lambda row: -row["priority"])
        kept = {id(row) for row in held.values()}
        kept.update([id(row) for row in rows if id(row) not in kept][:self._max_seeds - len(kept)])
        chosen, rest = ([row for row in rows if (id(row) in kept) is wanted] for wanted in (True, False))
        # Rows resolved on earlier searches cost nothing: they stand in until the chosen ones have a magnet.
        standby = [row for row in rest if self._magnet_cache.get(row["seed_id"])]
        for row in standby:
            row["standby"] = True
        return chosen + standby

    @staticmethod
    def __parse_size(text: str) -> float:
        """
        解析 62G/57.31GB/25.5 GiB/800M 形式的大小为字节数。
        """
        m = re.match(r"([\d.]+)\s*([KMGTP]?)i?B?$", (text or "").strip(), re.I)
        if not m:
            return 0.0
        mult = {"": 1, "K": 1024, "M": 1024 ** 2, "G": 1024 ** 3,
                "T": 1024 ** 4, "P": 1024 ** 5}[m.group(2).upper()]
        try:
            return float(m.group(1)) * mult
        except ValueError:
            return 0.0

    @staticmethod
    def __valid_btih(magnet: Any) -> bool:
        if not isinstance(magnet, str) or not magnet.startswith("magnet:?"):
            return False
        return any(re.fullmatch(r"urn:btih:(?:[a-f0-9]{40}|[a-z2-7]{32})", value, re.I)
                   for value in parse_qs(urlsplit(magnet).query).get("xt", ()))

    def __flush_cache(self) -> None:
        while True:
            with self._cache_lock:
                if not self._cache_dirty:
                    self._cache_pending = False
                    self._cache_idle.notify_all()
                    return
                snapshot = self._magnet_cache.copy()
                self._cache_dirty = False
            try:
                self.save_data("magnet_map", snapshot)
                with self._cache_lock:
                    self._cache_write_failed = False
            except Exception as error:
                logger.warn(f"SeedHub 磁力缓存持久化失败 ({type(error).__name__})")
                with self._cache_lock:
                    self._cache_write_failed = True
                    self._cache_dirty = True
                    self._cache_pending = False
                    self._cache_idle.notify_all()
                return  # Keep the latest in-memory cache; don't loop on an unavailable store.

    def __queue_cache_flush(self) -> None:
        # Called with _cache_lock held, once per dirty batch.
        if self._cache_pending:
            return
        self._cache_pending = True
        try:
            _CACHE_POOL.submit(copy_context().run, self.__flush_cache)
        except RuntimeError:
            self._cache_pending = False
            self._cache_write_failed = True

    def __cache_magnets(self, magnets: Dict[str, str], solver: bool) -> None:
        if not magnets:
            return
        # The search result does not depend on storing/copying the cache while another worker holds the lock.
        if not self._cache_lock.acquire(blocking=not solver):
            return
        try:
            if self._cache_stopping:
                return
            self._magnet_cache.update(magnets)
            if not solver and not self._cache_pending:
                self.save_data("magnet_map", self._magnet_cache)
                self._cache_dirty = False
                self._cache_write_failed = False
                return
            self._cache_dirty = True
            self.__queue_cache_flush()
        finally:
            self._cache_lock.release()

    def __resolve_rows(self, rows: List[dict], deadline: Optional[float] = None,
                       tried: Optional[set[str]] = None, attempt_limit: Optional[int] = None,
                       soft: Optional[float] = None, served: bool = False) -> Tuple[List[dict], int, int, int]:
        """
        为磁力行补齐 magnet:优先取持久缓存,未命中的按预算并发解析。
        soft: 通行凭据可直读时的软截止;此时逐条限速解析并全部返回,而不是拿到首条就停。
        served: 本轮搜索此前的作品已经有结果可返回。
        返回 (成功行, 缓存命中数, 新解析数, 超预算跳过数)
        """
        resolved: List[dict] = []
        to_fetch: List[dict] = []
        cache_hits = 0
        budget = self._resolve_budget
        solver = bool(self.__solver_config()[0])
        fast = solver and soft is not None
        if solver:
            if not fast:
                budget = min(budget, _SOLVER_RESOLVE_LIMIT)
            if tried is not None:
                budget = max(0, budget - len(tried))
            if attempt_limit is not None and not fast:
                budget = min(budget, attempt_limit)
            # Seed IDs are shared across pages; keep the first (preferred) row for each ID.
            unique = {}
            for row in rows:
                unique.setdefault(row["seed_id"], row)
            rows = list(unique.values())

        def cached(row: dict) -> Optional[str]:
            magnet = self._magnet_cache.get(row["seed_id"])
            return magnet if magnet and (not solver or self.__valid_btih(magnet)) else None

        # Cached rows beyond a work's row limit: never fetched, shown only in places the limit leaves free.
        standby = [row for row in rows if row.get("standby") and cached(row)]
        rows = [row for row in rows if not row.get("standby")]

        def with_standby(found: List[dict]) -> int:
            taken: Dict[Any, int] = {}
            for row in found:
                taken[row.get("page_url")] = taken.get(row.get("page_url"), 0) + 1
            used = 0
            for row in standby:
                magnet = cached(row)
                if magnet and taken.get(row["page_url"], 0) < self._max_seeds:
                    row["magnet"] = magnet
                    found.append(row)
                    taken[row["page_url"]] = taken.get(row["page_url"], 0) + 1
                    used += 1
            return used

        for row in rows:
            magnet = cached(row)
            if magnet:
                row["magnet"] = magnet
                resolved.append(row)
                cache_hits += 1
            elif len(to_fetch) < budget and (tried is None or row["seed_id"] not in tried):
                to_fetch.append(row)
        skipped = len(rows) - cache_hits - len(to_fetch)
        if solver and not fast:
            # Page by page a magnet costs a browser launch: anything cached, in the limit or not, is the answer.
            cache_hits += with_standby(resolved)
            if resolved:
                return resolved, cache_hits, 0, skipped + len(to_fetch)
        # A cached row to show is reason enough not to queue behind the rate limit.
        served = served or bool(standby)

        fetched = 0
        new_magnets = {}
        if to_fetch and (deadline is None or time.monotonic() < deadline):
            if tried is not None:
                tried.update(row["seed_id"] for row in to_fetch)
            def resolve_row(row: dict, attempt_deadline: Optional[float] = deadline):
                try:
                    magnet = self.__resolve_magnet(row["seed_id"], attempt_deadline)
                except Exception as e:
                    logger.debug(f"SeedHub 磁力解析异常 seed_id={row['seed_id']}:{str(e)}")
                    magnet = None
                return row, magnet, time.monotonic()

            def resolve_in_turn():
                found = []
                for index, row in enumerate(to_fetch):
                    now = time.monotonic()
                    if deadline is not None and now >= deadline:
                        break
                    if solver and soft is not None and (served or resolved or found) and not _PACER.ready_by(soft):
                        # Something to show already: don't queue behind the site's rate limit.
                        break
                    if (fast and (served or resolved or found or index >= _SOLVER_RESOLVE_LIMIT)
                            and not self.__usable_clearance(self.__origin(self._domain))):
                        # Plain reads stopped working mid-search: back to the page-by-page limits.
                        break
                    attempt_deadline = now + _SOLVER_MAGNET_ATTEMPT_SECONDS
                    if deadline is not None:
                        reserve = min(_SOLVER_NEXT_MAGNET_RESERVE_SECONDS, (deadline - now) / 3) if index + 1 < len(to_fetch) else 0
                        attempt_deadline = min(attempt_deadline, deadline - reserve)
                    if not _MAGNET_SLOTS.acquire(blocking=False):
                        break
                    try:
                        future = _MAGNET_POOL.submit(copy_context().run, resolve_row, row, attempt_deadline)
                    except Exception:
                        _MAGNET_SLOTS.release()
                        raise
                    future.add_done_callback(lambda _: _MAGNET_SLOTS.release())
                    try:
                        result = future.result(timeout=max(0, attempt_deadline - time.monotonic()))
                    except TimeoutError:
                        # Running work still owns its slot and cannot publish a late result.
                        future.cancel()
                        continue
                    if result[2] <= attempt_deadline and self.__valid_btih(result[1]):
                        found.append(result)
                        if not fast:
                            break
                return found

            executor = None if solver else ThreadPoolExecutor(max_workers=4)
            try:
                results = (resolve_in_turn() if executor is None else
                           (future.result() for future in as_completed([
                               executor.submit(copy_context().run, resolve_row, row) for row in to_fetch
                           ])))
                for result in results:
                    row, magnet, completed_at = result
                    if magnet and (deadline is None or completed_at <= deadline):
                        row["magnet"] = magnet
                        resolved.append(row)
                        new_magnets[row["seed_id"]] = magnet
                        fetched += 1
            except TimeoutError:
                logger.info("SeedHub 磁力解析达到搜索时间上限，返回已有结果")
            finally:
                if executor is not None:
                    executor.shutdown(wait=True, cancel_futures=True)
            self.__cache_magnets(new_magnets, solver)
        return resolved, cache_hits + with_standby(resolved), fetched, skipped

    def __resolve_magnet(self, seed_id: str, deadline: Optional[float] = None) -> Optional[str]:
        res = self.__request(f"{self._domain}/link_start/?seed_id={seed_id}", deadline=deadline)
        if res is None or res.status_code != 200:
            return None
        m = re.search(r'const\s+data\s*=\s*"([A-Za-z0-9+/=]+)"', res.text)
        if not m:
            return None
        try:
            magnet = base64.b64decode(m.group(1)).decode("utf-8", "ignore")
        except Exception:
            return None
        if not magnet.startswith("magnet:"):
            return None
        return magnet

    # endregion

    # region 域名巡检

    def __domain_check(self):
        """
        每日巡检:当前域名可用则刷新镜像列表;不可用则依次切换镜像。
        """
        mirrors = self.__probe_mirrors(self._domain)
        if mirrors is not None:
            self.save_data("mirrors", mirrors)
            logger.info(f"SeedHub 域名巡检正常:{self._domain},镜像 {mirrors}")
            return
        if self._flaresolverr_url:
            logger.warn("SeedHub 域名巡检失败，FlareSolverr 模式保留已配置域名和站点")
            return
        logger.warn(f"SeedHub 当前域名不可用:{self._domain},尝试切换镜像...")
        candidates = []
        for host in (self.get_data("mirrors") or []) + self.DEFAULT_MIRRORS:
            url = host if str(host).startswith("http") else f"https://{host}"
            url = url.rstrip("/")
            if url != self._domain and url not in candidates:
                candidates.append(url)
        for url in candidates:
            mirrors = self.__probe_mirrors(url)
            if mirrors is not None:
                old = self._domain
                self._domain = url
                self.update_config({
                    "enabled": self._enabled,
                    "proxy": self._proxy,
                    "domain": self._domain,
                    "max_movies": self._max_movies,
                    "max_seeds": self._max_seeds,
                    "resolve_budget": self._resolve_budget,
                    "timeout": self._timeout,
                })
                self.__register_indexer()
                self.save_data("mirrors", mirrors)
                logger.info(f"SeedHub 域名已切换:{old} -> {self._domain}")
                return
        logger.error("SeedHub 所有镜像域名均不可用")

    def __probe_mirrors(self, base: str) -> Optional[List[str]]:
        """
        探测域名可用性,可用返回镜像列表(可为空列表),不可用返回 None。
        """
        try:
            res = self.__request(f"{base}/worker-json-hosts/")
            if res is not None and res.status_code == 200:
                import json as _json
                hosts = _json.loads(res.text)
                if isinstance(hosts, list):
                    return [str(h) for h in hosts]
            return None
        except Exception:
            return None

    # endregion

    # region 插件框架接口

    def get_state(self) -> bool:
        return self._enabled

    def get_service(self) -> List[Dict[str, Any]]:
        if self._enabled:
            return [{
                "id": "SeedHubDomainCheck",
                "name": "SeedHub 域名巡检",
                "trigger": CronTrigger.from_crontab("40 6 * * *"),
                "func": self.__domain_check,
                "kwargs": {}
            }]
        return []

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return []

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        return [
            {
                'component': 'VForm',
                'content': [
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 4},
                                'content': [{
                                    'component': 'VSwitch',
                                    'props': {'model': 'enabled', 'label': '启用插件'}
                                }]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 4},
                                'content': [{
                                    'component': 'VSwitch',
                                    'props': {'model': 'proxy', 'label': '使用代理访问'}
                                }]
                            },
                        ]
                    },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 6},
                                'content': [{
                                    'component': 'VTextField',
                                    'props': {'model': 'domain', 'label': '站点地址',
                                              'placeholder': 'https://sidhub.cc'}
                                }]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 3},
                                'content': [{
                                    'component': 'VTextField',
                                    'props': {'model': 'max_movies', 'label': '单次解析作品数',
                                              'placeholder': '5'}
                                }]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 3},
                                'content': [{
                                    'component': 'VTextField',
                                    'props': {'model': 'max_seeds', 'label': '单作品磁力上限',
                                              'placeholder': '20'}
                                }]
                            },
                        ]
                    },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 8},
                                'content': [{
                                    'component': 'VTextField',
                                    'props': {'model': 'flaresolverr_url', 'label': 'FlareSolverr 地址（留空关闭）',
                                              'placeholder': 'http://127.0.0.1:8191'}
                                }]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 4},
                                'content': [{
                                    'component': 'VTextField',
                                    'props': {'model': 'flaresolverr_timeout', 'label': 'FlareSolverr 超时上限（秒）',
                                              'placeholder': '36'}
                                }]
                            },
                        ]
                    },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 3},
                                'content': [{
                                    'component': 'VTextField',
                                    'props': {'model': 'resolve_budget',
                                              'label': '单次新解析磁力上限', 'placeholder': '30'}
                                }]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 3},
                                'content': [{
                                    'component': 'VTextField',
                                    'props': {'model': 'timeout', 'label': '请求超时(秒)',
                                              'placeholder': '10'}
                                }]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 6},
                                'content': [{
                                    'component': 'VAlert',
                                    'props': {
                                        'type': 'info',
                                        'variant': 'tonal',
                                        'text': '公开磁力站,注册后自动进入搜索站点范围;'
                                                '磁力解析结果持久缓存,重复搜索开销极低;'
                                                '域名失效时每日巡检自动切换镜像。'
                                    }
                                }]
                            },
                        ]
                    },
                ]
            }
        ], {
            "enabled": False,
            "proxy": False,
            "domain": "https://sidhub.cc",
            "max_movies": 5,
            "max_seeds": 20,
            "resolve_budget": 30,
            "timeout": 10,
            "flaresolverr_url": "",
            "flaresolverr_timeout": 36,
        }

    def get_page(self) -> List[dict]:
        return []

    def stop_service(self):
        deadline = time.monotonic() + _CACHE_STOP_WAIT_SECONDS
        if not self._cache_lock.acquire(timeout=_CACHE_STOP_WAIT_SECONDS):
            return False
        try:
            self._cache_stopping = True
            idle = self._cache_idle.wait_for(lambda: not self._cache_pending,
                                             timeout=max(0, deadline - time.monotonic()))
            if idle and self._cache_dirty and time.monotonic() < deadline:
                # One bounded retry even if all subsequent searches hit the in-memory cache.
                self.__queue_cache_flush()
                idle = self._cache_idle.wait_for(lambda: not self._cache_pending,
                                                 timeout=max(0, deadline - time.monotonic()))
            if not idle or self._cache_write_failed or self._cache_dirty:
                self._cache_stopping = False
                return False
        finally:
            self._cache_lock.release()
        self.__cancel_ensure_timer()
        return True

    # endregion
