import base64
import importlib
import importlib.util
import json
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
from unittest.mock import Mock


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
