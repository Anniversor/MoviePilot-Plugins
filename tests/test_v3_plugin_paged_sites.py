"""Regress the MoviePilot V3 SearchSources.fetch -> synchronous plugin ABI."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import FunctionType, SimpleNamespace
import unittest
from unittest.mock import patch

from test_seedhub_flaresolverr import load_plugin


ROOT = Path(__file__).parents[1]
SITES = {8: {'id': 8, 'domain': 'sidhub.cc'}, 9: {'id': 9, 'domain': 'pansou.local'}}


def load_candidates(paths=None):
    result = []
    for name, class_name in [('seedhubindexer', 'SeedHubIndexer'), ('pansouindexer', 'PanSouIndexer')]:
        path = paths[name] if paths else ROOT / 'plugins.v3' / name / '__init__.py'
        with patch.dict(load_plugin.__globals__, {'PLUGIN': path}):
            result.append(getattr(load_plugin(), class_name)())
    return result


# Runtime ABI: the provider receives site={}, not the selection. The SearchSources
# instance on the stack has already intersected requested IDs with enabled sites.
class SearchSources:
    def __init__(self, owner, sites):
        self.owner = owner
        self.sites = sites

    def fetch(self, key, page):
        return self.owner.search_plugin_torrents(keyword=key, mtype=None)


_fetch = FunctionType(SearchSources.fetch.__code__, {'__name__': 'app.chain.search.scan'})


class Dispatcher:
    def __init__(self, plugins):
        self.plugins = plugins

    def search_plugin_torrents(self, keyword, mtype):
        return [row for plugin in self.plugins for row in (
            plugin.get_module()['search_torrents'](site={}, keyword=keyword, mtype=mtype, page=0) or [])]


class SiteGating(unittest.TestCase):
    def setUp(self):
        self.plugins = load_candidates()
        self.calls = []
        seedhub, pansou = self.plugins
        seedhub._enabled = pansou._enabled = True
        pansou._probe_size = False
        seedhub._SeedHubIndexer__own_site = lambda: SITES[8]
        pansou._PanSouIndexer__own_site = lambda: SITES[9]
        seedhub._SeedHubIndexer__indexer_sites = lambda: []
        pansou._PanSouIndexer__indexer_sites = lambda: []

        def resources(site):
            self.calls.append(site['id'])
            stamp = 'a' if site['id'] == 8 else 'b'
            return [SimpleNamespace(site=site['id'], enclosure='magnet:?xt=urn:btih:' + stamp * 40, title='fixture')]

        seedhub._SeedHubIndexer__do_search = lambda site, *_args: resources(site)
        pansou._PanSouIndexer__search_with_retry = lambda site, _keyword: resources(site)
        self.dispatcher = Dispatcher(self.plugins)

    def paged(self, sites, configured=()):
        effective = sites or configured
        indexers = {str(s): row for s, row in SITES.items() if not effective or s in effective}
        sources = SearchSources(self.dispatcher, indexers)
        with ThreadPoolExecutor(max_workers=1) as pool:
            return pool.submit(_fetch, sources, 'fixture', 0).result(timeout=5)

    def test_paged_site_selection_matches_dispatch_and_results(self):
        for requested, expected in [([8], [8]), ([9], [9]), ([8, 9], [8, 9]), (None, [8, 9]), ([77], [])]:
            with self.subTest(requested=requested):
                self.calls.clear()
                rows = self.paged(requested)
                self.assertEqual(self.calls, expected)
                self.assertEqual([item.site for item in rows], expected)

    def test_legacy_sync_and_async_still_use_their_explicit_selection(self):
        def _search_all_sites(sites):
            return self.dispatcher.search_plugin_torrents('fixture', None)

        async def _iter_torrent_events(sites):
            rows = []
            for plugin in self.plugins:
                rows.extend(await plugin.get_module()['async_search_torrents'](site={}, keyword='fixture') or [])
            return rows

        self.assertEqual([r.site for r in _search_all_sites([8])], [8])
        self.assertEqual([r.site for r in asyncio.run(_iter_torrent_events([9]))], [9])

    def test_legacy_unknown_scope_uses_configured_default(self):
        self.plugins[0]._SeedHubIndexer__indexer_sites = lambda: [9]
        self.plugins[1]._PanSouIndexer__indexer_sites = lambda: [9]
        self.assertEqual([item.site for item in self.dispatcher.search_plugin_torrents('fixture', None)], [9])
        self.assertEqual(self.calls, [9])

    def test_paged_global_default_can_be_overridden_by_explicit_selection(self):
        for requested, expected in [(None, [9]), ([8], [8]), ([77], [])]:
            with self.subTest(requested=requested):
                self.calls.clear()
                rows = self.paged(requested, configured=[9])
                self.assertEqual(self.calls, expected)
                self.assertEqual([item.site for item in rows], expected)
