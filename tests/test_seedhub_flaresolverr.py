import base64
import importlib
import importlib.util
import json
import os
import socket
import sys
import threading
import time
import unittest
from collections.abc import Callable
from contextlib import contextmanager
from enum import Enum
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock, patch


PLUGIN = Path(__file__).parents[1] / 'plugins.v3/seedhubindexer/__init__.py'
TARGET = 'https://sidhub.cc/s/test/'


class MediaType(Enum):
    TV = 'TV'
    MOVIE = 'MOVIE'


class ImportIsolation(unittest.TestCase):
    def test_lazy_runtime_dependency_is_shared_with_test_runner(self):
        module = load_plugin()
        self.assertIs(module.requests, importlib.import_module('requests'))
        self.assertIs(module.Timeout, importlib.import_module('urllib3.util').Timeout)


@contextmanager
def injected_modules(stubs: dict[str, ModuleType]):
    # Restore only the stubs; patch.dict would also evict dependencies imported
    # during the test, leaving requests and urllib3 with mismatched classes.
    absent = object()
    previous = {name: sys.modules.get(name, absent) for name in stubs}
    sys.modules.update(stubs)
    try:
        yield
    finally:
        for name, original in previous.items():
            if original is absent:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = cast(ModuleType, original)


def load_plugin():
    stubs = {
        'apscheduler.triggers.cron': {'CronTrigger': object},
        'app.core.config': {'settings': SimpleNamespace(PROXY=None)},
        'app.helper.sites': {'SitesHelper': object},
        'app.log': {'logger': Mock()},
        'app.plugins': {'_PluginBase': object},
        'app.schemas.types': {'MediaType': MediaType},
        'app.core.context': {'TorrentInfo': SimpleNamespace},
    }
    modules = {}
    for name, attrs in stubs.items():
        modules[name] = ModuleType(name)
        vars(modules[name]).update(attrs)
    spec = importlib.util.spec_from_file_location('seedhub_under_test', PLUGIN)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    with injected_modules(modules):
        spec.loader.exec_module(module)
    return module


class SolverServer(ThreadingHTTPServer):
    calls: list[tuple[str, dict]]
    response: Callable[[dict], Any]


class SolverHTTP(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        server = cast(SolverServer, self.server)
        server.calls.append((self.path, data))
        body = json.dumps(server.response(data)).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class PlainHTTP(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        cast(Any, self.server).seen.append((self.path, self.headers.get('Cookie'), self.headers.get('User-Agent')))
        self.send_response(302)
        self.send_header('Location', '/elsewhere')
        self.send_header('Content-Length', '0')
        self.end_headers()


class LoopbackV6(ThreadingHTTPServer):
    address_family = socket.AF_INET6


class SeedHubTransport(unittest.TestCase):
    def setUp(self):
        self.server = SolverServer(('127.0.0.1', 0), SolverHTTP)
        self.server.calls = []
        self.server.response = lambda data: {
            'status': 'ok',
            'solution': {'status': 200, 'url': data['url'], 'response': '<title>SeedHub</title>'},
        }
        thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': .01}, daemon=True)
        thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(self.server.shutdown)
        self.url = f'http://127.0.0.1:{self.server.server_port}'
        self.module = load_plugin()
        self.plugin = self.module.SeedHubIndexer()
        self.plugin.get_data = lambda _key: None
        self.direct = Mock(return_value=SimpleNamespace(status_code=403, headers={}, text='blocked'))
        stub = ModuleType('app.utils.http')
        setattr(stub, 'RequestUtils', lambda **_kwargs: SimpleNamespace(get_res=self.direct))
        self.enterContext(injected_modules({stub.__name__: stub}))

    def request(self, url=TARGET, **kwargs):
        return self.plugin._SeedHubIndexer__request(url, retries=0, **kwargs)

    def plain_site(self, kind=ThreadingHTTPServer, host='127.0.0.1'):
        try:
            server = kind((host, 0), PlainHTTP)
        except OSError:
            self.skipTest(f'{host} is not available here')
        setattr(server, 'seen', [])
        thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .01}, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        return server

    def test_plain_clearance_read_ignores_proxy_settings_and_follows_no_redirect(self):
        server = self.plain_site()
        self.enterContext(patch.dict(os.environ, {name: 'http://127.0.0.1:9' for name in ('HTTP_PROXY', 'http_proxy')}))
        response = self.module._ipv4_get(f'http://127.0.0.1:{server.server_port}/page', {'User-Agent': 'Agent/1'},
                                         {'cf_clearance': 'token-1'}, 2)
        self.assertEqual(response.status_code, 302)
        self.assertEqual(getattr(server, 'seen'), [('/page', 'cf_clearance=token-1', 'Agent/1')])

    def test_plain_clearance_read_never_leaves_over_ipv6(self):
        server = self.plain_site(LoopbackV6, '::1')
        with self.assertRaises(self.module.requests.ConnectionError):
            self.module._ipv4_get(f'http://[::1]:{server.server_port}/page', {'User-Agent': 'Agent/1'},
                                  {'cf_clearance': 'token-1'}, 2)
        self.assertEqual(getattr(server, 'seen'), [])

    def clearance_solver(self, body='<title>SeedHub</title>', value='token-1', domain='.sidhub.cc'):
        self.server.response = lambda data: {'status': 'ok', 'solution': {
            'status': 200, 'url': data['url'], 'response': body, 'userAgent': 'Mozilla/5.0 Test Chrome/152',
            'cookies': [{'name': 'cf_clearance', 'value': value, 'domain': domain},
                        {'name': 'cf_clearance', 'value': 'foreign', 'domain': '.example.com'},
                        {'name': '_ga', 'value': 'tracking', 'domain': '.sidhub.cc'}]}}

    def fast_pages(self, first, *rest, paced=False):
        if not paced:
            for name, value in (('SPACING_SECONDS', 0), ('RATE', 1e6), ('SOLVE_COST', 0)):
                setattr(self.module, f'_CLEARANCE_{name}', value)
        fast = Mock(side_effect=[first, *rest]) if rest else Mock(side_effect=first if callable(first) else None,
                                                                  return_value=first)
        setattr(self.module, '_ipv4_get', fast)
        return fast

    @staticmethod
    def page(text='<title>Detail</title>', status=200, **headers):
        return SimpleNamespace(status_code=status, headers=headers, text=text)

    def fake_clock(self):
        clock = SimpleNamespace(now=1000.0)
        clock.monotonic = lambda: clock.now
        clock.sleep = lambda seconds: setattr(clock, 'now', clock.now + seconds)
        setattr(self.module, 'time', clock)
        setattr(self.module, '_PACER', getattr(self.module, '_Pacer')())
        return clock

    def test_rate_limited_clearance_cools_down_without_launching_a_browser(self):
        clock = self.fake_clock()
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        self.request()
        limited = self.page('slow down', 429, **{'cf-mitigated': 'challenge'})
        fast = self.fast_pages(limited, self.page())
        self.assertIsNone(self.request('https://sidhub.cc/link_start/?seed_id=1'))
        self.assertIsNone(self.request('https://sidhub.cc/link_start/?seed_id=2'))
        self.assertEqual((fast.call_count, len(self.server.calls)), (1, 1))
        clock.now += getattr(self.module, '_CLEARANCE_COOLDOWN_SECONDS')
        self.assertEqual(self.request('https://sidhub.cc/link_start/?seed_id=2').text, '<title>Detail</title>')
        self.assertEqual(len(self.server.calls), 1)

    def test_clearance_reads_are_paced_under_the_site_rate_limit(self):
        clock = self.fake_clock()
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        self.request()
        starts = []
        setattr(self.module, '_ipv4_get', lambda *_: starts.append(clock.now) or self.page())
        began = clock.now
        for seed in range(12):
            self.assertIsNotNone(self.request(f'https://sidhub.cc/link_start/?seed_id={seed}'))
        # Observed limit: about 7 pages at once, then about one per second; the browser's own loads count too.
        self.assertLessEqual(len([s for s in starts if s < began + 1]), 2, starts)
        self.assertGreaterEqual(min(later - earlier for earlier, later in zip(starts, starts[1:])), .249, starts)
        self.assertTrue(all(len([s for s in starts if at <= s < at + 5]) <= 5 for at in starts), starts)
        self.assertTrue(11 <= starts[-1] - began <= 14, starts)

    def test_clearance_read_gives_up_rather_than_wait_past_its_deadline(self):
        clock = self.fake_clock()
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        self.request()
        fast = self.fast_pages(self.page(), paced=True)
        for seed in range(6):
            self.request(f'https://sidhub.cc/link_start/?seed_id={seed}')
        served, began = fast.call_count, clock.now
        self.assertIsNone(self.request('https://sidhub.cc/link_start/?seed_id=9', deadline=clock.now + .3))
        self.assertEqual((fast.call_count, clock.now), (served, began))

    def test_plain_read_does_not_outlive_its_deadline_after_waiting_for_the_rate_limit(self):
        clock = self.fake_clock()
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        self.request()
        fast = self.fast_pages(self.page(), paced=True)
        for seed in range(4):
            self.request(f'https://sidhub.cc/link_start/?seed_id={seed}')
        began = clock.now
        self.request('https://sidhub.cc/link_start/?seed_id=9', deadline=began + 1.4)
        self.assertGreater(clock.now, began)  # it did wait for its turn
        self.assertLessEqual(fast.call_args.args[3], began + 1.4 - clock.now + 1e-6)

    def test_rate_limit_wait_below_the_clock_resolution_does_not_spin(self):
        self.fake_clock()
        setattr(self.module, '_CLEARANCE_RATE', 1.5)
        pacer, finished = getattr(self.module, '_Pacer')(), threading.Event()
        threading.Thread(target=lambda: [pacer.acquire(None) for _ in range(12)] and finished.set(), daemon=True).start()
        self.assertTrue(finished.wait(2))

    def site_pages(self, works: dict[str, list], paced=False, category=None):
        """Solver serves the list page (and a clearance); plain reads serve details and relay pages.

        A seed is its id, or (id, release name, size as the site prints it, *site tags).
        """
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.plugin._enabled = True
        self.plugin.save_data = Mock()
        listing = ''.join(f'<a href="/movies/{mid}/">Work {mid}</a>' for mid in works)
        self.clearance_solver(listing)

        def fast(url, *_):
            if '/s/' in url:
                return self.page(listing)
            if '/movies/' in url:
                return self.page(self.detail(works[url.rstrip('/').rsplit('/', 1)[1]], category))
            return self.page(self.relay(url.rsplit('=', 1)[1]))

        return self.fast_pages(fast, paced=paced)

    @staticmethod
    def detail(seeds, category=None):
        def row(seed):
            seed, title, size, *tags = seed if isinstance(seed, tuple) else (seed, f'Seed {seed}', '')
            return (f'<li><a href="/link_start/?seed_id={seed}" title="{title}">x</a>'
                    + (f'<code class="size">{size}</code>' if size else '')
                    + ''.join(f'<code class="seed-feature">{tag}</code>' for tag in tags) + '</li>')

        return ((f'<a href="/categories/{category}/types/1/">c</a>' if category else '')
                + '<ul class="seeds">' + ''.join(map(row, seeds)) + '</ul>')

    @classmethod
    def relay(cls, seed):
        return '<script>const data = "%s"</script>' % base64.b64encode(cls.magnet(seed).encode()).decode()

    def page_by_page_site(self, seeds, category=1, solver=True):
        """No clearance to reuse: every page costs a browser launch (or, without a solver, a plain request).

        Returns the paths requested.
        """
        self.plugin.init_plugin({'flaresolverr_url': self.url} if solver else {})
        self.plugin._enabled = True
        self.plugin.save_data = Mock()
        asked = []

        def request(url, deadline=None):
            path = url.removeprefix('https://sidhub.cc')
            asked.append(path)
            return SimpleNamespace(status_code=200, text=(
                '<a href="/movies/11/">Test</a>' if path.startswith('/s/') else
                self.detail(seeds, category) if path.startswith('/movies/') else self.relay(path.rsplit('=', 1)[1])))

        self.plugin._SeedHubIndexer__request = request
        return asked

    @staticmethod
    def magnet(seed):
        return f'magnet:?xt=urn:btih:{int(seed):040x}'

    def search(self):
        return self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword='test')

    @staticmethod
    def relay_reads(fast):
        """Seed ids whose relay page was read, in the order the reads were made."""
        return [int(call.args[0].rsplit('=', 1)[1]) for call in fast.call_args_list if 'seed_id=' in call.args[0]]

    def test_preferred_rows_far_down_a_long_list_are_resolved_first(self):
        plain = [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', '9.5G') for seed in range(1, 31)]
        wanted = [(seed, f'作品[中文字幕].The.Work.2026.2160p.HDR10.x265-G{seed}', '25.5GB') for seed in range(31, 36)]
        fast = self.site_pages({'11': plain[:25] + wanted + plain[25:]}, category=1)
        found = [row.enclosure for row in self.search()]
        # Twenty rows as before: the five preferred ones, then the list's own order.
        self.assertEqual(self.relay_reads(fast), [31, 32, 33, 34, 35, *range(1, 16)])
        self.assertEqual(sorted(found), sorted(self.magnet(seed) for seed in (*range(31, 36), *range(1, 16))))

    def test_size_is_judged_the_same_in_whatever_unit_the_site_prints_it(self):
        sizes = ('', '25.5GB', '25.5G', '25.5 GiB', '26112MB', '26112 MiB', '0.0249TB', '26738688 KB', '25.5 gb')
        fast = self.site_pages({'11': [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', size)
                                       for seed, size in enumerate(sizes, 1)]}, category=1)
        self.search()
        # Every stated size is the same well-sized film; only the row without a size waits behind them.
        self.assertEqual(self.relay_reads(fast), [2, 3, 4, 5, 6, 7, 8, 9, 1])

    def test_cached_ordinary_rows_do_not_hold_the_places_of_preferred_rows_not_yet_resolved(self):
        plain = [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', '9.5G') for seed in range(1, 21)]
        wanted = [(seed, f'作品[中文字幕].The.Work.2026.2160p.HDR10.x265-G{seed}', '25.5GB') for seed in range(31, 36)]
        fast = self.site_pages({'11': plain + wanted}, category=1)
        # What the plugin had cached before it knew about preferences: the list's first twenty rows.
        self.plugin._magnet_cache = {str(seed): self.magnet(seed) for seed in range(1, 21)}
        found = [row.enclosure for row in self.search()]
        self.assertEqual(self.relay_reads(fast), [31, 32, 33, 34, 35])
        # Still twenty rows: the preferred ones take the places of the last ordinary ones.
        self.assertEqual(sorted(found), sorted(self.magnet(seed) for seed in (*range(31, 36), *range(1, 16))))

    def test_cached_rows_fill_the_result_while_preferred_rows_are_still_being_resolved(self):
        clock = self.fake_clock()
        plain = [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', '9.5G') for seed in range(1, 21)]
        wanted = [(seed, f'作品[中文字幕].The.Work.2026.2160p.HDR10.x265-G{seed}', '25.5GB') for seed in range(31, 61)]
        fast = self.site_pages({'11': plain + wanted}, paced=True, category=1)
        self.plugin._magnet_cache = {str(seed): self.magnet(seed) for seed in range(1, 21)}
        began, shown = clock.now, []
        for _ in range(4):
            shown.append({row.enclosure for row in self.search()})
        self.assertLessEqual(clock.now - began, 4 * (getattr(self.module, '_CLEARANCE_RESOLVE_SECONDS') + 2))
        self.assertEqual([len(found) for found in shown], [20] * 4)
        # Each search adds preferred rows in their order and gives up as many of the cached ordinary ones.
        self.assertEqual(self.relay_reads(fast), list(range(31, 51)))
        preferred = [len(found & {self.magnet(seed) for seed in range(31, 61)}) for found in shown]
        self.assertTrue(0 < preferred[0] < preferred[1] < 20 and preferred[-1] == 20, preferred)
        self.assertEqual(shown[0], {self.magnet(seed) for seed in (*range(31, 31 + preferred[0]),
                                                                   *range(1, 21 - preferred[0]))})

    def test_cached_rows_are_returned_without_waiting_out_preferred_rows_whose_links_are_dead(self):
        clock = self.fake_clock()
        plain = [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', '9.5G') for seed in range(1, 21)]
        wanted = [(seed, f'作品[中文字幕].The.Work.2026.2160p.HDR10.x265-G{seed}', '25.5GB') for seed in range(31, 61)]
        fast = self.site_pages({'11': plain + wanted}, paced=True, category=1)
        pages = fast.side_effect
        fast.side_effect = lambda url, *rest: (self.page('<p>link removed</p>') if 'seed_id=' in url
                                               else pages(url, *rest))
        self.plugin._magnet_cache = {str(seed): self.magnet(seed) for seed in range(1, 21)}
        began = clock.now
        self.assertEqual({row.enclosure for row in self.search()}, {self.magnet(seed) for seed in range(1, 21)})
        self.assertLessEqual(clock.now - began, getattr(self.module, '_CLEARANCE_RESOLVE_SECONDS') + 2)

    def test_unusable_cached_rows_are_not_a_reason_to_stop_looking_for_a_first_result(self):
        clock = self.fake_clock()
        plain = [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', '9.5G') for seed in range(1, 21)]
        wanted = [(seed, f'作品[中文字幕].The.Work.2026.2160p.HDR10.x265-G{seed}', '25.5GB') for seed in range(31, 61)]
        fast = self.site_pages({'11': plain + wanted}, paced=True, category=1)
        pages = fast.side_effect
        fast.side_effect = lambda url, *rest: (self.page('<p>link removed</p>') if 'seed_id=' in url
                                               and int(url.rsplit('=', 1)[1]) < 43 else pages(url, *rest))
        self.plugin._magnet_cache = {str(seed): 'magnet:?xt=urn:btih:not-a-hash' for seed in range(1, 21)}
        began = clock.now
        self.assertIn(self.magnet(43), {row.enclosure for row in self.search()})
        self.assertGreater(clock.now - began, getattr(self.module, '_CLEARANCE_RESOLVE_SECONDS') + 2)

    def test_page_by_page_search_spends_its_one_magnet_read_on_the_preferred_row(self):
        plain = [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', '9.5G') for seed in range(1, 31)]
        asked = self.page_by_page_site(plain + [(31, '作品[中文字幕].The.Work.2026.2160p.HDR10.x265-G31', '25.5GB')])
        self.assertEqual([row.enclosure for row in self.search()], [self.magnet(31)])
        self.assertEqual(asked, ['/s/test/', '/movies/11/', '/link_start/?seed_id=31'])

    def test_page_by_page_search_with_anything_cached_launches_no_browser_for_a_magnet(self):
        plain = [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', '9.5G') for seed in range(1, 21)]
        wanted = [(seed, f'作品[中文字幕].The.Work.2026.2160p.HDR10.x265-G{seed}', '25.5GB') for seed in range(31, 61)]
        asked = self.page_by_page_site(plain + wanted)
        self.plugin._magnet_cache = {str(seed): self.magnet(seed) for seed in range(1, 21)}
        self.assertEqual({row.enclosure for row in self.search()}, {self.magnet(seed) for seed in range(1, 21)})
        self.assertEqual(asked, ['/s/test/', '/movies/11/'])

    def test_search_without_a_solver_also_keeps_the_preferred_row_within_its_row_limit(self):
        plain = [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', '9.5G') for seed in range(1, 31)]
        asked = self.page_by_page_site(plain + [(31, '作品[中文字幕].The.Work.2026.2160p.HDR10.x265-G31', '25.5GB')],
                                       solver=False)
        self.assertEqual({row.enclosure for row in self.search()},
                         {self.magnet(seed) for seed in (31, *range(1, 20))})
        self.assertEqual(len(asked), 2 + 20)

    @staticmethod
    def airing(newest, older=range(12, 0, -1)):
        """A series page, newest first: plain rows for the newest episodes, two preferred rows for each older one."""
        rows = [(1000 + number, f'Show.S01E{number:02d}.1080p.WEB-DL.H264-GRP', '1.8G') for number in newest]
        return rows + [(number * 10 + copy, f'剧[简繁英字幕].Show.S01E{number:02d}.2160p.HDR.x265-G{copy}', '7.5G')
                       for number in older for copy in (1, 2)]

    def test_an_episode_that_just_aired_is_not_crowded_out_by_better_rows_of_older_episodes(self):
        for category, mtype in ((3, None), (2, MediaType.TV), (2, None)):
            with self.subTest(category=category, mtype=mtype):
                asked = self.page_by_page_site(self.airing([13]), category=category, solver=False)
                self.plugin._magnet_cache = {}
                found = {row.enclosure for row in self.plugin.search_torrents(
                    site={'id': 8, 'domain': 'sidhub.cc'}, keyword='test', mtype=mtype)}
                self.assertIn(self.magnet(1013), found)
                self.assertEqual((len(found), len(asked)), (20, 2 + 20))

    def test_only_a_quarter_of_the_row_limit_is_held_for_the_newest_episodes(self):
        self.page_by_page_site(self.airing(range(30, 12, -1)), category=3, solver=False)
        found = {row.enclosure for row in self.search()}
        self.assertEqual({seed for seed in range(1013, 1031) if self.magnet(seed) in found}, set(range(1026, 1031)))
        self.assertEqual(len(found), 20)
        # The better row of an episode is the one held, and a pack is not an episode.
        rows = [(1, 'Show.S01E13.720p.WEB-DL.H264-GRP', '1G'), (2, 'Show.S01E13.1080p.WEB-DL.H264-GRP', '1.8G'),
                (3, 'Show.S01E01-E13.720p.WEB-DL.H264-GRP', '13G')] + self.airing([], older=range(12, 1, -1))
        self.page_by_page_site(rows, category=3, solver=False)
        self.plugin._magnet_cache = {}
        found = {row.enclosure for row in self.search()}
        self.assertEqual({seed for seed in (1, 2, 3) if self.magnet(seed) in found}, {2})

    def test_a_film_page_holds_no_rows_back_for_what_looks_like_an_episode_number(self):
        plain = [(seed, f'The.Work.2026.E{seed:02d}.1080p.BluRay.x264-GRP', '9.5G') for seed in range(1, 6)]
        wanted = [(seed, f'作品[中文字幕].The.Work.2026.2160p.HDR10.x265-G{seed}', '25.5GB') for seed in range(31, 61)]
        self.page_by_page_site(plain + wanted, category=1, solver=False)
        self.assertEqual({row.enclosure for row in self.search()}, {self.magnet(seed) for seed in range(31, 51)})

    def cached_plain_rows_behind_preferred_ones(self, solver):
        plain = [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', '9.5G') for seed in range(1, 21)]
        wanted = [(seed, f'作品[中文字幕].The.Work.2026.2160p.HDR10.x265-G{seed}', '25.5GB') for seed in range(31, 61)]
        asked = self.page_by_page_site(plain + wanted, solver=solver)
        self.plugin._magnet_cache = {str(seed): self.magnet(seed) for seed in range(1, 21)}
        return asked

    def test_search_without_a_solver_fills_the_places_its_budget_leaves_with_cached_rows(self):
        asked = self.cached_plain_rows_behind_preferred_ones(solver=False)
        self.plugin._resolve_budget = 5
        self.assertEqual({row.enclosure for row in self.search()},
                         {self.magnet(seed) for seed in (*range(31, 36), *range(1, 16))})
        self.assertEqual(len(asked), 2 + 5)

    def test_page_by_page_search_adds_cached_rows_to_a_cached_preferred_one(self):
        asked = self.cached_plain_rows_behind_preferred_ones(solver=True)
        self.plugin._magnet_cache['31'] = self.magnet(31)
        self.assertEqual({row.enclosure for row in self.search()}, {self.magnet(seed) for seed in (31, *range(1, 20))})
        self.assertEqual(asked, ['/s/test/', '/movies/11/'])

    def test_a_page_of_unknown_category_is_sized_as_the_kind_of_work_searched_for(self):
        rows = [(1, 'Show.S01E07.1080p.WEB-DL-GRP', '25G'), (2, 'Show.S01E07.1080p.WEB-DL-G2', '9G')]
        for mtype, order in ((MediaType.TV, [2, 1]), (MediaType.MOVIE, [1, 2]), (None, [1, 2])):
            with self.subTest(mtype=mtype):
                fast = self.site_pages({'11': rows})
                self.plugin._magnet_cache = {}
                self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword='test', mtype=mtype)
                self.assertEqual(self.relay_reads(fast), order)

    def test_a_better_looking_row_of_another_work_does_not_jump_ahead_of_the_first_work(self):
        fast = self.site_pages({'11': [(seed, f'The.Work.2026.1080p.BluRay.x264-G{seed}', '9.5G') for seed in (1, 2, 3)],
                                '12': [(seed, f'别的作品[中文字幕].Other.2026.2160p.DV.x265-G{seed}', '25.5GB')
                                       for seed in (4, 5, 6)]}, category=1)
        self.assertEqual(len(self.search()), 6)
        self.assertEqual(self.relay_reads(fast), [1, 2, 3, 4, 5, 6])

    def test_episode_size_is_judged_by_the_kind_of_work_the_page_and_the_search_say_it_is(self):
        episode = [(1, '[GRP] Show - 07 [1080p]', '9G'), (2, '[GRP] Show - 07 [1080p][v2]', '4G'),
                   (3, '[GRP] Show - 07 [1080p][v3]', '25G')]
        for category, mtype, order in ((3, None, [1, 2, 3]),  # a drama episode: 9 GB fits, 4 GB is small
                                       (2, MediaType.TV, [2, 1, 3]),  # a half-hour cartoon episode: 4 GB fits
                                       (2, MediaType.MOVIE, [3, 1, 2]),  # an animated film
                                       (2, None, [1, 2, 3])):  # cartoon of unknown length: left in site order
            with self.subTest(category=category, mtype=mtype):
                fast = self.site_pages({'11': episode}, category=category)
                self.plugin._magnet_cache = {}
                self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword='test', mtype=mtype)
                self.assertEqual(self.relay_reads(fast), order)

    def measured_search(self, seeds):
        """A first search on a fresh plugin under the real pacing: (relay reads, other pages, launches, seconds)."""
        self.module = load_plugin()
        self.plugin = self.module.SeedHubIndexer()
        self.plugin.get_data = lambda _key: None
        clock, launches = self.fake_clock(), len(self.server.calls)
        fast = self.site_pages({'11': seeds}, paced=True, category=1)
        began = clock.now
        self.search()
        reads = len(self.relay_reads(fast))
        return reads, fast.call_count - reads, len(self.server.calls) - launches, round(clock.now - began, 6)

    def test_a_long_list_costs_no_more_requests_or_time_than_its_first_twenty_rows_used_to(self):
        seeds = [(seed, (f'作品[中文字幕].The.Work.2026.2160p.DV.x265-G{seed}' if seed % 7 == 0
                         else f'The.Work.2026.1080p.BluRay.x264-G{seed}'), '25.5GB') for seed in range(1, 197)]
        before, now = self.measured_search(seeds[:20]), self.measured_search(seeds)
        self.assertTrue(4 <= now[0] <= before[0], (before, now))
        self.assertEqual(now[1:3], before[1:3])
        self.assertLessEqual(now[3], before[3])
        self.assertLessEqual(now[3], getattr(self.module, '_CLEARANCE_RESOLVE_SECONDS') + 2)

    def test_search_with_working_clearance_returns_every_seed_after_one_browser_launch(self):
        self.site_pages({'11': [1, 2, 3]})
        self.assertEqual(sorted(row.enclosure for row in self.search()), [self.magnet(seed) for seed in (1, 2, 3)])
        self.assertEqual(len(self.server.calls), 1)

    def test_fast_search_returns_within_its_time_budget_and_later_searches_add_to_it(self):
        clock = self.fake_clock()
        fast = self.site_pages({'11': list(range(1, 21))}, paced=True)
        began = clock.now
        first = {row.enclosure for row in self.search()}
        self.assertLessEqual(clock.now - began, getattr(self.module, '_CLEARANCE_RESOLVE_SECONDS') + 2)
        self.assertTrue(4 <= len(first) < 20, len(first))
        requested = fast.call_count
        second = {row.enclosure for row in self.search()}
        self.assertTrue(first < second, (len(first), len(second)))
        # Cached magnets are not requested again: one list page, one detail page, then only new seeds.
        self.assertEqual(fast.call_count - requested, 2 + len(second - first))
        self.assertEqual(len(self.server.calls), 1)

    def test_fast_search_moves_on_to_the_next_work_while_time_remains(self):
        self.site_pages({'11': [1], '12': [2]})
        self.assertEqual(sorted(row.enclosure for row in self.search()), [self.magnet(1), self.magnet(2)])

    def test_seed_listed_under_two_works_is_returned_once(self):
        self.site_pages({'11': [1, 2], '12': [1, 3]})
        self.assertEqual(sorted(row.enclosure for row in self.search()), [self.magnet(seed) for seed in (1, 2, 3)])

    def test_fast_search_with_a_result_does_not_wait_out_a_later_work_whose_links_are_dead(self):
        clock = self.fake_clock()
        fast = self.site_pages({'11': [1], '12': list(range(2, 26))}, paced=True)
        pages = fast.side_effect
        fast.side_effect = lambda url, *rest: (
            self.page('<p>link removed</p>') if 'seed_id=' in url and not url.endswith('=1') else pages(url, *rest))
        began = clock.now
        self.assertEqual([row.enclosure for row in self.search()], [self.magnet(1)])
        self.assertLessEqual(clock.now - began, getattr(self.module, '_CLEARANCE_RESOLVE_SECONDS') + 2)

    def test_fast_search_with_a_result_stops_when_its_clearance_is_lost_inside_a_later_work(self):
        fast = self.site_pages({'11': [1], '12': [2, 3, 4]})
        pages, first = fast.side_effect, self.server.response
        fast.side_effect = lambda url, *rest: (
            pages(url, *rest) if '/s/' in url or url.endswith(('/movies/11/', '=1')) else self.page('blocked', 403))

        def solver(data):
            answer = first(data)
            if '/movies/12/' in data['url']:
                answer['solution']['response'] = pages(data['url']).text
            return answer

        self.server.response = solver
        self.assertEqual([row.enclosure for row in self.search()], [self.magnet(1)])
        self.assertEqual([data['url'].split('sidhub.cc')[1] for _path, data in self.server.calls],
                         ['/s/test/', '/movies/12/', '/link_start/?seed_id=2'])

    def test_fast_search_that_loses_its_clearance_returns_what_it_has(self):
        fast = self.site_pages({'11': list(range(1, 11))})
        pages = fast.side_effect
        fast.side_effect = lambda url, *rest: (
            self.page('blocked', 403) if 'seed_id=' in url and int(url.rsplit('=', 1)[1]) > 1 else pages(url, *rest))
        self.assertEqual([row.enclosure for row in self.search()], [self.magnet(1)])
        self.assertLessEqual(len(self.server.calls), 3)

    def test_fast_search_that_loses_its_clearance_empty_handed_keeps_to_the_page_by_page_limit(self):
        fast = self.site_pages({'11': list(range(1, 11))})
        pages = fast.side_effect
        fast.side_effect = lambda url, *rest: self.page('blocked', 403) if 'seed_id=' in url else pages(url, *rest)
        self.assertEqual(self.search(), [])
        self.assertEqual(len(self.server.calls), 1 + getattr(self.module, '_SOLVER_RESOLVE_LIMIT'))

    def test_fast_search_does_not_open_another_work_after_losing_its_clearance(self):
        fast = self.site_pages({'11': [1, 2, 3], '12': [4, 5, 6]})
        pages = fast.side_effect
        fast.side_effect = lambda url, *rest: (
            self.page('blocked', 403) if 'seed_id=' in url and int(url.rsplit('=', 1)[1]) > 1 else pages(url, *rest))
        self.assertEqual([row.enclosure for row in self.search()], [self.magnet(1)])
        self.assertNotIn('https://sidhub.cc/movies/12/', [data['url'] for _path, data in self.server.calls])
        self.assertNotIn('https://sidhub.cc/movies/12/', [call.args[0] for call in fast.call_args_list])

    def test_fast_search_does_not_open_another_work_once_its_time_budget_is_spent(self):
        clock = self.fake_clock()
        fast = self.site_pages({'11': list(range(1, 21)), '12': [30]}, paced=True)
        began = clock.now
        rows = self.search()
        self.assertTrue(rows)
        self.assertNotIn('https://sidhub.cc/movies/12/', [call.args[0] for call in fast.call_args_list])
        self.assertLessEqual(clock.now - began, getattr(self.module, '_CLEARANCE_RESOLVE_SECONDS') + 1)

    def test_clearance_stays_with_the_origin_and_solver_it_was_issued_for(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        fast = self.fast_pages(self.page('', 302, Location='https://example.com/next'), self.page())
        self.request()
        self.assertIsNone(self.request('https://sidhub.cc/movies/1/'))  # cross-origin redirect is not followed
        self.plugin.init_plugin({'domain': 'https://seedog.cc', 'flaresolverr_url': self.url})
        self.request('https://seedog.cc/s/test/')
        self.plugin.init_plugin({'domain': 'https://sidhub.cc'})
        self.request('https://sidhub.cc/movies/2/')
        self.assertEqual([call.args[0] for call in fast.call_args_list], ['https://sidhub.cc/movies/1/'])

    def test_malformed_solver_cookie_or_agent_is_not_kept(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        fast = self.fast_pages(self.page())
        for value, agent in (('a\r\nX-Injected: 1', 'Mozilla/5.0'), ('token', 'Mozilla\r\nX-Injected: 1'), ('', 'Mozilla/5.0')):
            self.server.response = lambda data, value=value, agent=agent: {'status': 'ok', 'solution': {
                'status': 200, 'url': data['url'], 'response': '<title>SeedHub</title>', 'userAgent': agent,
                'cookies': [{'name': 'cf_clearance', 'value': value, 'domain': '.sidhub.cc'}]}}
            self.request()
        self.assertEqual(fast.call_count, 0)

    def test_solver_clearance_is_reused_for_later_pages_without_another_browser(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        fast = self.fast_pages(self.page())
        self.request()
        response = self.request('https://sidhub.cc/movies/11/')
        self.assertEqual(response.text, '<title>Detail</title>')
        self.assertEqual(len(self.server.calls), 1)
        self.assertEqual(self.direct.call_count, 1)
        url, headers, cookies, _timeout = fast.call_args.args
        self.assertEqual((url, headers['User-Agent'], cookies),
                         ('https://sidhub.cc/movies/11/', 'Mozilla/5.0 Test Chrome/152', {'cf_clearance': 'token-1'}))

    def test_concurrent_requests_with_an_expired_clearance_share_one_browser_launch(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        challenged, both_challenged = [], threading.Event()

        def fast(url, _headers, cookies, _timeout):
            if cookies['cf_clearance'] == 'token-2' or not expired:
                return self.page(url)
            challenged.append(url)
            if len(challenged) == 2:
                both_challenged.set()
            return self.page('blocked', 403)

        expired = False
        self.fast_pages(fast)
        self.request()
        self.request('https://sidhub.cc/movies/1/')  # token-1 worked once from this address
        expired = True

        def refresh(data):
            both_challenged.wait(2)
            return {'status': 'ok', 'solution': {
                'status': 200, 'url': data['url'], 'response': data['url'], 'userAgent': 'Mozilla/5.0 Test',
                'cookies': [{'name': 'cf_clearance', 'value': 'token-2', 'domain': 'sidhub.cc'}]}}

        self.server.response = refresh
        urls = ['https://sidhub.cc/movies/2/', 'https://sidhub.cc/movies/3/']
        results = {}
        workers = [threading.Thread(target=lambda u=u: results.update({u: self.request(u, deadline=time.monotonic() + 3)}))
                   for u in urls]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(4)
        self.assertEqual({u: r.text for u, r in results.items()}, {u: u for u in urls})
        self.assertEqual(len(self.server.calls), 2)

    def test_clearance_that_never_works_from_this_address_falls_back_to_the_solver(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        fast = self.fast_pages(self.page('blocked', 403))
        self.request()
        for index in (2, 3):
            self.assertEqual(self.request(f'https://sidhub.cc/movies/{index}/').text, '<title>SeedHub</title>')
        self.assertEqual(fast.call_count, 1)
        self.assertEqual(len(self.server.calls), 3)

    def test_clearance_path_that_never_connects_falls_back_to_the_solver(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        fast = Mock(side_effect=self.module.requests.ConnectionError('no IPv4 route'))
        setattr(self.module, '_ipv4_get', fast)
        self.request()
        for index in (2, 3):
            self.assertEqual(self.request(f'https://sidhub.cc/movies/{index}/').text, '<title>SeedHub</title>')
        self.assertEqual(fast.call_count, 1)

    def test_unaccepted_clearance_is_tried_again_after_the_retry_window(self):
        clock = self.fake_clock()
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        fast = self.fast_pages(self.page('blocked', 403), self.page(), self.page())
        for index in range(3):
            self.request(f'https://sidhub.cc/movies/{index}/')
        self.assertEqual(fast.call_count, 1)
        clock.now += getattr(self.module, '_CLEARANCE_RETRY_SECONDS')
        self.request('https://sidhub.cc/movies/4/')
        solved = len(self.server.calls)
        self.assertEqual(self.request('https://sidhub.cc/movies/5/').text, '<title>Detail</title>')
        self.assertEqual((fast.call_count >= 2, len(self.server.calls)), (True, solved))

    def test_page_by_page_solves_do_not_announce_plain_reads_while_they_are_suspended(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        self.fast_pages(self.page('blocked', 403))
        for index in range(4):
            self.request(f'https://sidhub.cc/movies/{index}/')
        announced = [call for call in self.module.logger.info.call_args_list if '后续页面直读' in str(call)]
        self.assertEqual(len(announced), 1)

    def solves_side_by_side(self, solution, site='https://sidhub.cc'):
        """Two requests at once; the peak number of solver calls in flight together."""
        lock, together, flight = threading.Lock(), threading.Event(), SimpleNamespace(now=0, peak=0)

        def respond(data):
            with lock:
                flight.now += 1
                flight.peak = max(flight.peak, flight.now)
                if flight.now == 2:
                    together.set()
            together.wait(1)
            with lock:
                flight.now -= 1
            return {'status': 'ok', 'solution': {'status': 200, 'url': data['url'], 'response': '<title>SeedHub</title>',
                                                 **solution}}

        self.server.response = respond
        workers = [threading.Thread(target=self.request, args=(f'{site}/movies/{index}/',),
                                    kwargs={'deadline': time.monotonic() + 5}) for index in (8, 9)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(6)
        return flight.peak

    def test_page_by_page_solves_run_side_by_side_while_plain_reads_are_suspended(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        self.fast_pages(self.page('blocked', 403))
        self.request()
        self.request('https://sidhub.cc/movies/1/')  # refused from here: plain reads are now suspended
        self.assertEqual(self.solves_side_by_side({
            'userAgent': 'Mozilla/5.0', 'cookies': [{'name': 'cf_clearance', 'value': 'token-2', 'domain': 'sidhub.cc'}]}), 2)

    def test_page_by_page_solves_run_side_by_side_when_the_solver_hands_out_no_clearance(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.request()
        self.assertEqual(self.solves_side_by_side({}), 2)

    def test_clearance_for_a_former_domain_does_not_queue_page_by_page_solves_for_the_new_one(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        self.fast_pages(self.page())
        self.request()
        self.plugin.init_plugin({'domain': 'https://seedog.cc', 'flaresolverr_url': self.url})
        self.server.response = lambda data: {'status': 'ok', 'solution': {
            'status': 200, 'url': data['url'], 'response': '<title>SeedHub</title>'}}
        self.request('https://seedog.cc/s/test/')
        self.assertEqual(self.solves_side_by_side({}, 'https://seedog.cc'), 2)

    def test_plain_path_that_times_out_within_a_search_stage_falls_back_to_the_solver(self):
        clock = self.fake_clock()
        self.plugin.init_plugin({'flaresolverr_url': self.url, 'timeout': 30})
        self.clearance_solver()
        fast = Mock(side_effect=self.module.requests.ConnectTimeout('no answer'))
        setattr(self.module, '_ipv4_get', fast)
        self.request()
        for index in (1, 2):  # an 18-second stage is a real verdict even though the configured timeout is longer
            self.assertEqual(self.request(f'https://sidhub.cc/movies/{index}/', deadline=clock.now + 18).text,
                             '<title>SeedHub</title>')
        self.assertEqual(fast.call_count, 1)

    def test_first_success_is_not_undone_by_a_concurrent_failure_of_the_same_clearance(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        failing, succeeded = threading.Event(), threading.Event()

        def fast(url, *_):
            if url.endswith('/slow/'):
                failing.set()
                succeeded.wait(2)
                raise self.module.requests.ConnectionError('reset')
            return self.page()

        fast = self.fast_pages(fast)
        self.request()
        slow = threading.Thread(target=self.request, args=('https://sidhub.cc/slow/',))
        slow.start()
        failing.wait(2)
        self.request('https://sidhub.cc/movies/1/')
        succeeded.set()
        slow.join(4)
        served = fast.call_count
        self.assertEqual(self.request('https://sidhub.cc/movies/2/').text, '<title>Detail</title>')
        self.assertEqual(fast.call_count, served + 1)

    def test_first_plain_read_cut_short_by_the_search_deadline_does_not_condemn_the_clearance(self):
        clock = self.fake_clock()
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        fast = self.fast_pages(self.module.requests.Timeout('read timed out'), self.page())
        self.request()
        self.assertIsNone(self.request('https://sidhub.cc/movies/1/', deadline=clock.now + .1))
        self.assertEqual(self.request('https://sidhub.cc/movies/1/').text, '<title>Detail</title>')
        self.assertEqual((fast.call_count, len(self.server.calls)), (2, 1))

    def test_plain_read_cut_short_while_its_body_arrives_does_not_condemn_the_clearance(self):
        clock = self.fake_clock()
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        fast = self.fast_pages(self.module.requests.ConnectionError('Read timed out.'), self.page())
        self.request()
        self.assertIsNone(self.request('https://sidhub.cc/movies/1/', deadline=clock.now + .4))
        self.assertEqual(self.request('https://sidhub.cc/movies/1/').text, '<title>Detail</title>')
        self.assertEqual((fast.call_count, len(self.server.calls)), (2, 1))

    def test_shortest_configured_timeout_still_gets_a_verdict_on_the_plain_path(self):
        clock = self.fake_clock()
        self.plugin.init_plugin({'flaresolverr_url': self.url, 'timeout': 3})
        self.clearance_solver()
        fast = Mock(side_effect=self.module.requests.ConnectTimeout('no answer'))
        setattr(self.module, '_ipv4_get', fast)
        self.request()
        for index in (1, 2):
            self.assertEqual(self.request(f'https://sidhub.cc/movies/{index}/', deadline=clock.now + 18).text,
                             '<title>SeedHub</title>')
        self.assertEqual(fast.call_count, 1)

    def test_any_answer_from_the_site_shows_the_plain_path_is_alive(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        down = self.module.requests.ConnectionError('reset')
        fast = self.fast_pages(self.page(), down, down, self.page('gone', 404), down, down, self.page())
        self.request()
        for index in range(6):
            self.request(f'https://sidhub.cc/movies/{index}/')
        self.assertEqual(self.request('https://sidhub.cc/movies/7/').text, '<title>Detail</title>')
        self.assertEqual((fast.call_count, len(self.server.calls)), (7, 1))

    def test_rate_limit_answer_also_shows_the_plain_path_is_alive(self):
        clock = self.fake_clock()
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        down = self.module.requests.ConnectionError('reset')
        fast = self.fast_pages(self.page(), down, down, self.page('slow down', 429), down, self.page())
        self.request()
        for index in range(4):
            self.request(f'https://sidhub.cc/movies/{index}/')
        clock.now += getattr(self.module, '_CLEARANCE_COOLDOWN_SECONDS')
        self.assertIsNone(self.request('https://sidhub.cc/movies/5/'))
        self.assertEqual(self.request('https://sidhub.cc/movies/6/').text, '<title>Detail</title>')
        self.assertEqual((fast.call_count, len(self.server.calls)), (6, 1))

    def test_working_clearance_rides_out_a_network_blip_but_not_a_dead_path(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.clearance_solver()
        down = self.module.requests.ConnectionError('network unreachable')
        fast = self.fast_pages(self.page(), down, self.page(), down, down, down)
        self.request()
        self.request('https://sidhub.cc/movies/1/')
        self.assertIsNone(self.request('https://sidhub.cc/movies/2/'))
        self.assertEqual(self.request('https://sidhub.cc/movies/3/').text, '<title>Detail</title>')
        self.assertEqual(len(self.server.calls), 1)
        self.assertEqual([self.request(f'https://sidhub.cc/movies/{index}/') for index in (4, 5)], [None, None])
        self.assertEqual(len(self.server.calls), 1)
        for index in (6, 7, 8):  # the path is gone: the solver takes over and plain reads stop
            self.assertEqual(self.request(f'https://sidhub.cc/movies/{index}/').text, '<title>SeedHub</title>')
        self.assertEqual(fast.call_count, 6)

    def test_solver_page_is_still_returned_when_its_cookie_list_is_unusable(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.server.response = lambda data: {'status': 'ok', 'solution': {
            'status': 200, 'url': data['url'], 'response': '<title>SeedHub</title>', 'userAgent': 'Mozilla/5.0',
            'cookies': 5}}
        self.assertEqual(self.request().text, '<title>SeedHub</title>')

    def test_403_falls_back_and_returns_real_solver_body(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url, 'flaresolverr_timeout': 22})
        response = self.request()
        self.assertEqual((response.status_code, response.text), (200, '<title>SeedHub</title>'))
        self.assertEqual(self.server.calls, [('/v1', {'cmd': 'request.get', 'url': TARGET, 'maxTimeout': 22000})])
        self.assertEqual(self.direct.call_count, 1)

    def test_empty_solver_configuration_preserves_direct_access(self):
        self.plugin.init_plugin({})
        self.assertIs(self.request(), self.direct.return_value)
        self.assertEqual(self.server.calls, [])

    def test_clean_direct_response_does_not_launch_a_browser(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.direct.return_value = SimpleNamespace(status_code=200, headers={}, text='<title>SeedHub</title>')
        self.assertIs(self.request(), self.direct.return_value)
        self.assertEqual(self.server.calls, [])

    def test_direct_same_origin_redirect_is_followed_without_solver(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        body = SimpleNamespace(status_code=200, headers={}, text='<title>SeedHub</title>')
        self.direct.side_effect = [SimpleNamespace(status_code=302, headers={'Location': '/s/normalized/'}, text=''), body]
        self.assertIs(self.request(), body)
        self.assertEqual([call.args[0] for call in self.direct.call_args_list], [TARGET, 'https://sidhub.cc/s/normalized/'])
        self.assertEqual(self.server.calls, [])

    def test_direct_redirect_to_another_origin_is_not_contacted(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.direct.return_value = SimpleNamespace(status_code=302,
                                                   headers={'Location': '//example.invalid/'}, text='')
        self.assertIsNone(self.request())
        self.assertEqual(self.direct.call_count, 1)
        self.assertEqual(self.server.calls, [])

    def test_challenge_header_triggers_fallback_even_on_503(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.direct.return_value = SimpleNamespace(status_code=503, headers={'CF-Mitigated': 'challenge'}, text='blocked')
        self.assertEqual(self.request().text, '<title>SeedHub</title>')

    def test_challenge_body_is_not_a_success_even_on_200(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.direct.return_value = SimpleNamespace(status_code=200, headers={}, text='<title>Just a moment...</title>')
        self.assertEqual(self.request().text, '<title>SeedHub</title>')

    def test_cf_script_on_a_real_seedhub_page_is_not_a_challenge(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        page = ('<title>SeedHub</title><a href="/movies/1/">Example</a>'
                '<script src="/cdn-cgi/challenge-platform/scripts/jsd/main.js"></script>')
        self.server.response = lambda req: {'status': 'ok', 'solution': {
            'status': 200, 'url': req['url'], 'response': page,
        }}
        self.assertEqual(self.request().text, page)

    def test_solver_error_never_leaks_payload_to_logs(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.server.response = lambda _data: {'status': 'error', 'message': 'test-private-response'}
        self.assertIsNone(self.request())
        self.assertTrue(self.module.logger.warn.called)
        self.assertNotIn('test-private-response', str(self.module.logger.mock_calls))

    def test_unreachable_solver_is_contained(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url, 'flaresolverr_timeout': 3})
        self.server.server_close()
        self.assertIsNone(self.request())

    def test_solver_does_not_receive_other_origins(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.assertIsNone(self.request('https://sidhub.cc.example.invalid/s/test/'))
        self.direct.assert_not_called()
        self.assertEqual(self.server.calls, [])

    def test_solver_drops_unexpected_final_origin(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.server.response = lambda _data: {'status': 'ok', 'solution': {
            'status': 200, 'url': 'https://example.invalid/', 'response': '<title>wrong site</title>',
        }}
        self.assertIsNone(self.request())

    def test_expired_deadline_does_not_send_a_request(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.assertIsNone(self.request(deadline=time.monotonic() - 1))
        self.direct.assert_not_called()
        self.assertEqual(self.server.calls, [])

    def test_solver_timeout_is_clamped_to_the_remaining_search_budget(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.assertEqual(self.request(deadline=time.monotonic() + 6).status_code, 200)
        self.assertGreater(self.server.calls[0][1]['maxTimeout'], 3000)
        self.assertLessEqual(self.server.calls[0][1]['maxTimeout'], 6000)

    def test_deadline_limits_waiting_for_a_solver_slot(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        slot = threading.BoundedSemaphore(1)
        slot.acquire()
        setattr(self.module, '_SOLVER_SLOTS', slot)
        start = time.monotonic()
        self.assertIsNone(self.request(deadline=start + .1))
        self.assertLess(time.monotonic() - start, 1)
        self.assertEqual(self.server.calls, [])

    def test_resolve_budget_caps_new_requests_but_keeps_cached_rows(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url, 'resolve_budget': 1})
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        self.plugin.save_data = Mock()
        data64 = base64.b64encode(stamp.encode()).decode()
        self.server.response = lambda data: {'status': 'ok', 'solution': {
            'status': 200, 'url': data['url'], 'response': f'<script>const data = "{data64}"</script>',
        }}
        rows = [{'seed_id': str(n)} for n in range(1, 8)]
        resolved, hits, fetched, skipped = self.plugin._SeedHubIndexer__resolve_rows(rows, deadline=time.monotonic() + 6)
        self.assertEqual((len(resolved), hits, fetched, skipped), (1, 0, 1, 6))
        self.assertEqual(len(self.server.calls), 1)
        getattr(self.module, '_CACHE_POOL').submit(lambda: None).result(1)
        self.plugin.save_data.assert_called_once()

    def test_solver_mode_keeps_existing_domain_on_failed_probe(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.server.response = lambda _data: {'status': 'error'}
        self.plugin.update_config = Mock()
        self.plugin._SeedHubIndexer__domain_check()
        self.plugin.update_config.assert_not_called()
        self.assertEqual(self.direct.call_count, 1)
        self.assertEqual(len(self.server.calls), 1)
        self.assertNotIn('尝试切换镜像', str(self.module.logger.mock_calls))

    def test_slow_list_and_exact_detail_leave_time_for_first_magnet(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url, 'resolve_budget': 1})
        self.plugin._enabled = True
        self.plugin.save_data = Mock()
        clock = 100.0
        setattr(self.module, 'time', SimpleNamespace(monotonic=lambda: clock))
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        encoded = base64.b64encode(stamp.encode()).decode()
        pages = {
            '/s/test/': (15, '<a href="/movies/22/">Unrelated</a>'
                            '<h2><a href="/movies/11/">#</a> Test</h2>'),
            '/movies/11/': (16, '<ul class="seeds"><li><a href="/link_start/?seed_id=1" title="Test">Test</a></li></ul>'),
            '/movies/22/': (16, '<title>Slow unrelated work</title>'),
            '/link_start/?seed_id=1': (11, f'<script>const data = "{encoded}"</script>'),
        }
        calls = []

        def request(url: str, deadline: float | None = None):
            nonlocal clock
            path = url.removeprefix('https://sidhub.cc')
            calls.append(path)
            latency, body = pages[path]
            if deadline is not None and clock + latency >= deadline:
                clock = deadline
                return None
            clock += latency
            return SimpleNamespace(status_code=200, text=body)

        self.plugin._SeedHubIndexer__request = request
        rows = self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword='test')
        self.assertEqual([r.enclosure for r in rows], [stamp])
        self.assertEqual(calls, ['/s/test/', '/movies/11/', '/link_start/?seed_id=1'])
        self.assertEqual(clock, 142)

    def test_first_uncached_magnet_does_not_compete_with_speculative_solves(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url, 'resolve_budget': 2})
        self.plugin.save_data = Mock()
        first_entered, release, second_entered = (threading.Event() for _ in range(3))
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40

        def resolve(seed, _deadline):
            if seed == '1':
                first_entered.set()
                release.wait(2)
            else:
                second_entered.set()
            return stamp

        self.plugin._SeedHubIndexer__resolve_magnet = resolve
        with self.module.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(self.plugin._SeedHubIndexer__resolve_rows,
                                 [{'seed_id': '1'}, {'seed_id': '2'}], deadline=time.monotonic() + 4)
            try:
                self.assertTrue(first_entered.wait(1))
                self.assertFalse(second_entered.wait(.2))
            finally:
                release.set()
            rows, _, _, _ = future.result(timeout=2)
        self.assertEqual([r['seed_id'] for r in rows], ['1'])
        self.assertFalse(second_entered.is_set())

    def test_solver_search_can_finish_realistic_three_slow_stages_under_sixty(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.plugin._enabled = True
        self.plugin.save_data = Mock()
        now = 100.0
        setattr(self.module, 'time', SimpleNamespace(monotonic=lambda: now))
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        encoded = base64.b64encode(stamp.encode()).decode()
        pages = {
            '/s/test/': (16, '<a href="/movies/11/">Test</a>'),
            '/movies/11/': (17, '<ul class="seeds"><li><a href="/link_start/?seed_id=1" title="Test">Test</a></li></ul>'),
            '/link_start/?seed_id=1': (19, f'<script>const data = "{encoded}"</script>'),
        }

        def request(url: str, deadline: float | None = None):
            nonlocal now
            latency, body = pages[url.removeprefix('https://sidhub.cc')]
            if deadline is not None and now + latency >= deadline:
                now = deadline
                return None
            now += latency
            return SimpleNamespace(status_code=200, text=body)

        self.plugin._SeedHubIndexer__request = request
        rows = self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword='test')
        self.assertEqual([r.enclosure for r in rows], [stamp])
        self.assertEqual(now, 152)

    def test_solver_warm_exact_cache_returns_without_any_new_magnet_requests(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        self.plugin._magnet_cache['2'] = stamp
        self.plugin.save_data = Mock()
        self.plugin._SeedHubIndexer__resolve_magnet = Mock(side_effect=AssertionError('Unexpected solve'))
        rows = [{'seed_id': '1'}, {'seed_id': '2'}]
        found, hits, fetched, _ = self.plugin._SeedHubIndexer__resolve_rows(rows, deadline=time.monotonic() + 5)
        self.assertEqual(([r['seed_id'] for r in found], hits, fetched), (['2'], 1, 0))
        self.plugin._SeedHubIndexer__resolve_magnet.assert_not_called()
        self.plugin.save_data.assert_not_called()

    def test_duplicate_seed_id_does_not_use_another_solver_slot_or_budget(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url, 'resolve_budget': 2})
        self.plugin.save_data = Mock()
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        data64 = base64.b64encode(stamp.encode()).decode()
        self.server.response = lambda req: {'status': 'ok', 'solution': {
            'status': 200, 'url': req['url'], 'response': f'<script>const data = "{data64}"</script>' if req['url'].endswith('=2') else '<title>Expired</title>',
        }}
        rows = [{'seed_id': '1', 'title': 'Preferred'}, {'seed_id': '1', 'title': 'Duplicate'}, {'seed_id': '2'}]
        resolved, _, fetched, _ = self.plugin._SeedHubIndexer__resolve_rows(rows, deadline=time.monotonic() + 6)
        self.assertEqual([row['seed_id'] for row in resolved], ['2'])
        self.assertEqual([call['url'].rsplit('=', 1)[1] for _, call in self.server.calls], ['1', '2'])
        self.assertEqual(fetched, 1)
        getattr(self.module, '_CACHE_POOL').submit(lambda: None).result(1)
        self.plugin.save_data.assert_called_once_with('magnet_map', {'2': stamp})

    def test_exact_title_with_broken_magnet_does_not_hide_cached_alias(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.plugin._enabled = True
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        self.plugin._magnet_cache['2'] = stamp
        self.plugin.save_data = Mock()
        pages = {
            '/s/test/': '<a href="/movies/11/">Test</a><a href="/movies/22/">Test (2026)</a>',
            '/movies/11/': '<ul class="seeds"><li><a href="/link_start/?seed_id=1" title="Broken">Broken</a></li></ul>',
            '/movies/22/': '<ul class="seeds"><li><a href="/link_start/?seed_id=2" title="Cached">Cached</a></li></ul>',
        }
        self.plugin._SeedHubIndexer__request = lambda url, deadline=None: SimpleNamespace(
            status_code=200, text=pages.get(url.removeprefix('https://sidhub.cc'), ''))
        rows = self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword='test')
        self.assertEqual([r.enclosure for r in rows], [stamp])
        self.plugin.save_data.assert_not_called()

    def test_heading_suffix_in_nested_markup_is_not_an_exact_title(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        page = ('<a href="/movies/22/">Test Part II</a>'
                '<h2><a href="/movies/22/">#</a> Test <em>Part II</em></h2>'
                '<h2><a href="/movies/11/">#</a> Test</h2>')
        self.assertEqual(self.plugin._SeedHubIndexer__parse_search_page(page), [('22', 'Test Part II'), ('11', 'Test')])

    def test_slow_secondary_does_not_spend_the_reserved_magnet_time(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url, 'resolve_budget': 1})
        self.plugin._enabled = True
        self.plugin.save_data = Mock()
        now = 100.0
        setattr(self.module, 'time', SimpleNamespace(monotonic=lambda: now))
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        encoded = base64.b64encode(stamp.encode()).decode()
        pages = {
            '/s/test/': (20, '<a href="/movies/11/">First match</a><a href="/movies/22/">Second match</a>'),
            '/movies/11/': (6, '<ul class="seeds"><li><a href="/link_start/?seed_id=1" '
                                'title="First">First</a></li></ul>'),
            '/movies/22/': (30, '<title>Very slow secondary work</title>'),
            '/link_start/?seed_id=1': (15, f'<script>const data = "{encoded}"</script>'),
        }
        starts = []

        def request(url: str, deadline: float | None = None):
            nonlocal now
            path = url.removeprefix('https://sidhub.cc')
            starts.append((path, now, deadline))
            latency, body = pages[path]
            if deadline is not None and now + latency >= deadline:
                now = deadline
                return None
            now += latency
            return SimpleNamespace(status_code=200, text=body)

        self.plugin._SeedHubIndexer__request = request
        rows = self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword='test')
        self.assertEqual([r.enclosure for r in rows], [stamp])
        self.assertEqual(starts[-2:], [('/movies/11/', 120, 138), ('/link_start/?seed_id=1', 126, 148)])
        self.assertEqual(now, 141)

    def test_slow_discovery_does_not_hold_search_past_deadline(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.plugin._enabled = True
        setattr(self.module, '_SOLVER_RESOLVE_RESERVE_SECONDS', .1)
        setattr(self.module, '_SOLVER_SEARCH_SECONDS', .2)
        entered = threading.Event()
        release = threading.Event()

        def slow_direct(*args, **kwargs):
            entered.set()
            release.wait(.6)
            return SimpleNamespace(status_code=200, headers={}, text='<title>SeedHub</title>')

        self.direct.side_effect = slow_direct
        start = time.monotonic()
        try:
            self.assertEqual(self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword='slow'), [])
            self.assertTrue(entered.is_set())
            self.assertLess(time.monotonic() - start, .4)
        finally:
            release.set()

    def test_magnet_that_finishes_after_search_deadline_is_not_cached(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        release = threading.Event()
        completed = threading.Event()
        self.plugin.save_data = Mock()
        resolve = self.plugin._SeedHubIndexer__resolve_magnet
        stamp = 'magnet:?xt=urn:btih:' + 'b' * 40

        def slow_direct(*args, **kwargs):
            release.wait(1)
            data64 = base64.b64encode(stamp.encode()).decode()
            return SimpleNamespace(status_code=200, headers={}, text=f'<script>const data = "{data64}"</script>')

        def resolve_with_signal(*args, **kwargs):
            try:
                return resolve(*args, **kwargs)
            finally:
                completed.set()

        self.direct.side_effect = slow_direct
        self.plugin._SeedHubIndexer__resolve_magnet = resolve_with_signal
        try:
            results, *_ = self.plugin._SeedHubIndexer__resolve_rows([{'seed_id': '1'}], deadline=time.monotonic() + .1)
            self.assertEqual(results, [])
        finally:
            release.set()
        self.assertTrue(completed.wait(1))
        self.assertEqual(self.plugin._magnet_cache, {})
        self.plugin.save_data.assert_not_called()

    def test_warm_nonexact_hit_does_not_request_another_detail(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.plugin._enabled = True
        setattr(self.module, '_SOLVER_RESOLVE_RESERVE_SECONDS', .2)
        setattr(self.module, '_SOLVER_SEARCH_SECONDS', .35)
        release = threading.Event()
        late_detail = threading.Event()
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        self.plugin._magnet_cache['1'] = stamp

        def direct(url, **kwargs):
            if '/s/' in url:
                text = '<a href="/movies/11/">First</a><a href="/movies/22/">Second</a>'
            elif url.endswith('/11/'):
                text = '<ul class="seeds"><li><a href="/link_start/?seed_id=1" title="First">First</a></li></ul>'
            else:
                late_detail.set()
                release.wait(.6)
                text = ''
            return SimpleNamespace(status_code=200, headers={}, text=text)

        self.direct.side_effect = direct
        try:
            rows = self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword='multi')
            self.assertFalse(late_detail.is_set())
            self.assertEqual([row.enclosure for row in rows], [stamp])
        finally:
            release.set()

    def test_second_keyword_can_use_remaining_time_after_first_discovery_window(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.plugin._enabled = True
        now = 100.0
        setattr(self.module, 'time', SimpleNamespace(monotonic=lambda: now))
        self.plugin._magnet_cache['2'] = stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        calls = []

        def request(url, deadline=None):
            nonlocal now
            path = url.removeprefix('https://sidhub.cc')
            calls.append(path)
            if path == '/s/primary/':
                now += 22
                return SimpleNamespace(status_code=200, text='<a href="/movies/11/">primary</a>')
            if path == '/movies/11/':
                assert deadline is not None
                now = deadline
                return None
            now += 1
            body = ('<a href="/movies/22/">alias</a>' if path == '/s/alias/' else
                    '<ul class="seeds"><li><a href="/link_start/?seed_id=2" title="Alias">Alias</a></li></ul>')
            return SimpleNamespace(status_code=200, text=body)

        self.plugin._SeedHubIndexer__request = request
        rows = self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword=['primary', 'alias'])
        self.assertEqual(calls, ['/s/primary/', '/movies/11/', '/s/alias/', '/movies/22/'])
        self.assertEqual([r.enclosure for r in rows], [stamp])
        self.assertEqual(now, 142)

    def test_slow_first_link_leaves_time_for_second_and_rejects_a_fragment_xt(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.plugin.save_data = Mock()
        now = 100.0
        setattr(self.module, 'time', SimpleNamespace(monotonic=lambda: now))
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        calls = []

        def resolve(seed_id, deadline):
            nonlocal now
            calls.append((seed_id, deadline))
            if seed_id == '1':
                now = deadline
                return 'magnet:?dn=broken#fragment&xt=urn:btih:' + 'a' * 40
            now += .1
            return stamp

        self.plugin._SeedHubIndexer__resolve_magnet = resolve
        rows, *_ = self.plugin._SeedHubIndexer__resolve_rows([{'seed_id': '1'}, {'seed_id': '2'}], deadline=120)
        self.assertEqual(calls, [('1', 115), ('2', 120)])
        self.assertEqual([r['seed_id'] for r in rows], ['2'])
        getattr(self.module, '_CACHE_POOL').submit(lambda: None).result(1)
        self.plugin.save_data.assert_called_once_with('magnet_map', {'2': stamp})

    def test_slow_cache_persistence_does_not_extend_search_deadline(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        started, release = threading.Event(), threading.Event()
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        self.plugin._SeedHubIndexer__resolve_magnet = lambda *_: stamp

        def save(*_args):
            started.set()
            release.wait(2)

        self.plugin.save_data = Mock(side_effect=save)
        with self.module.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(self.plugin._SeedHubIndexer__resolve_rows, [{'seed_id': '1'}], time.monotonic() + .6)
            try:
                self.assertTrue(started.wait(.5))
                rows, *_ = future.result(timeout=.4)
                self.assertEqual([r['magnet'] for r in rows], [stamp])
            finally:
                release.set()
        getattr(self.module, '_CACHE_POOL').submit(lambda: None).result(1)
        self.plugin.save_data.assert_called_once_with('magnet_map', {'1': stamp})

    def test_completed_future_after_deadline_is_not_returned_or_cached(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.plugin.save_data = Mock()
        deadline = time.monotonic() + .1
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40

        def resolve_after_deadline(_seed_id, limit):
            time.sleep(max(0, limit - time.monotonic()) + .02)
            return stamp

        def collect_completed(futures, timeout):
            for future in futures:
                future.result(timeout=1)
                yield future

        self.plugin._SeedHubIndexer__resolve_magnet = resolve_after_deadline
        setattr(self.module, 'as_completed', collect_completed)
        rows, *_ = self.plugin._SeedHubIndexer__resolve_rows([{'seed_id': '1'}], deadline=deadline)
        self.assertEqual(rows, [])
        self.assertEqual(self.plugin._magnet_cache, {})
        self.plugin.save_data.assert_not_called()

    def test_cache_survives_reinit_and_blocked_writer_prevents_unload(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        started, release = threading.Event(), threading.Event()
        setattr(self.module, '_CACHE_STOP_WAIT_SECONDS', .05)
        self.plugin._SeedHubIndexer__resolve_magnet = lambda *_: stamp

        def save(*_args):
            started.set()
            release.wait(2)

        self.plugin.save_data = Mock(side_effect=save)
        try:
            self.plugin._SeedHubIndexer__resolve_rows([{'seed_id': '2'}], time.monotonic() + .5)
            self.assertTrue(started.wait(1))
            self.plugin.init_plugin({'flaresolverr_url': self.url})
            self.assertEqual(self.plugin._magnet_cache.get('2'), stamp)
            self.assertIs(self.plugin.stop_service(), False)
        finally:
            release.set()
        getattr(self.module, '_CACHE_POOL').submit(lambda: None).result(1)
        self.assertIsNot(self.plugin.stop_service(), False)
        self.plugin._SeedHubIndexer__resolve_rows([{'seed_id': '3'}], time.monotonic() + .5)
        self.assertNotIn('3', self.plugin._magnet_cache)

    def test_transient_cache_write_failure_retries_on_stop_without_new_magnets(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        self.plugin._SeedHubIndexer__resolve_magnet = lambda *_: stamp
        self.plugin.save_data = Mock(side_effect=[OSError('transient disk failure'), None])
        rows, *_ = self.plugin._SeedHubIndexer__resolve_rows([{'seed_id': '2'}], time.monotonic() + .5)
        self.assertEqual([row['magnet'] for row in rows], [stamp])
        getattr(self.module, '_CACHE_POOL').submit(lambda: None).result(1)
        self.plugin.save_data.assert_called_once()
        self.assertIs(self.plugin.stop_service(), True)
        self.assertEqual(self.plugin.save_data.call_count, 2)
        self.plugin.save_data.assert_called_with('magnet_map', {'2': stamp})

    def test_live_config_toggle_does_not_change_inflight_solver_or_block_return(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        self.plugin._enabled = True
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        encoded = base64.b64encode(stamp.encode()).decode()
        self.plugin.save_data = Mock(side_effect=lambda *_: time.sleep(.5))
        setattr(self.module, '_SOLVER_SEARCH_SECONDS', .35)
        setattr(self.module, '_SOLVER_RESOLVE_RESERVE_SECONDS', .15)

        def direct(url, **kwargs):
            if '/s/' in url:
                text = '<a href="/movies/11/">Test</a>'
            elif '/movies/' in url:
                self.plugin.init_plugin({'enabled': True, 'flaresolverr_url': ''})
                text = '<ul class="seeds"><li><a href="/link_start/?seed_id=1" title="Test">Test</a></li></ul>'
            else:
                self.assertFalse(kwargs['allow_redirects'])
                text = f'<script>const data = "{encoded}"</script>'
            return SimpleNamespace(status_code=200, headers={}, text=text)

        self.direct.side_effect = direct
        start = time.monotonic()
        rows = self.plugin.search_torrents(site={'id': 8, 'domain': 'sidhub.cc'}, keyword='test')
        self.assertLess(time.monotonic() - start, .35)
        self.assertEqual([row.enclosure for row in rows], [stamp])

    def test_blocked_first_io_does_not_prevent_second_attempt(self):
        self.plugin.init_plugin({'flaresolverr_url': self.url})
        stamp = 'magnet:?xt=urn:btih:' + 'a' * 40
        blocked, release, second = threading.Event(), threading.Event(), threading.Event()
        setattr(self.module, '_SOLVER_MAGNET_ATTEMPT_SECONDS', .15)

        def resolve(seed, _deadline):
            if seed == '1':
                blocked.set()
                release.wait(2)
            else:
                second.set()
            return stamp

        self.plugin._SeedHubIndexer__resolve_magnet = resolve
        try:
            rows, *_ = self.plugin._SeedHubIndexer__resolve_rows([{'seed_id': '1'}, {'seed_id': '2'}],
                                                                time.monotonic() + .5)
            self.assertTrue(blocked.is_set())
            self.assertTrue(second.is_set())
            self.assertEqual([r['seed_id'] for r in rows], ['2'])
        finally:
            release.set()
        self.assertNotIn('1', self.plugin._magnet_cache)
