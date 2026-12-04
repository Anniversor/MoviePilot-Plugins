"""Offline tests of the real CLM methods, with deletion and host APIs intercepted."""
import ast
from contextlib import chdir, nullcontext
import os
from pathlib import Path
import re
import tempfile
import time
import traceback
from types import SimpleNamespace
from typing import Any
import unittest
from unittest.mock import Mock, patch


SOURCE = Path(os.environ.get('CLM_TEST_SOURCE',
                            Path(__file__).resolve().parents[1] / 'plugins.v3/cloudlinkmonitor/__init__.py')).resolve()
AD = '【更多高清影视请访问 www.5BT0.com】'
CASES = ('The.Odyssey.DreamHD.mkv', 'Trailer.mkv', 'Sample.mp4', 'Readme.txt', 'Website.url')


def load(source=SOURCE) -> dict[str, Any]:
    tree = ast.parse(source.read_text(encoding='utf-8'))
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef)
               and node.name == 'CloudLinkMonitor')
    methods = {'sync_reconcile', '__clean_junk_dirs', '__clean_leftover_dirs',
               '__exclude_patterns', '__match_any', '__batch_rels', '__handle_file',
               '__after_transfer'}
    cls.bases = []
    cls.body = [node for node in cls.body if getattr(node, 'name', None) in methods or (
        isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id == '_builtin_junk_patterns')]
    ns = dict(Path=Path, List=list, SystemUtils=SimpleNamespace(list_files=_list_files),
              settings=SimpleNamespace(RMT_MEDIAEXT=['.mkv', '.mp4'], RMT_SUBEXT=['.srt', '.ass'],
                                       RMT_AUDIOEXT=['.mka', '.flac'], DOWNLOAD_TMPEXT=['.part']),
              SystemConfigKey=SimpleNamespace(TransferExcludeWords='transfer_exclude'),
              EventType=SimpleNamespace(PluginAction='action', TransferComplete='complete'),
              TransferInfo=object, lock=nullcontext(), re=re, time=time, traceback=traceback,
              logger=Mock(), shutil=SimpleNamespace(rmtree=Mock(), move=Mock()))
    exec(compile(ast.Module(body=[cls], type_ignores=[]), str(source), 'exec'), ns)
    return ns


def _list_files(root, extensions):
    return sorted(p for p in root.rglob('*') if p.is_file() and p.suffix.lower() in extensions)


def set_private(plugin, name, value):
    setattr(plugin, '_CloudLinkMonitor' + name, value)


class CleanupSafety(unittest.TestCase):
    def setUp(self):
        self.ns = load()
        self.plugin = self.ns['CloudLinkMonitor']()
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        # Absolute scratch path includes /.hermes, which the real plugin deliberately ignores.
        self.enterContext(chdir(temp.name))
        self.root = Path('monitor')
        self.child = self.root / (AD + '奥德赛-DreamHD')
        self.child.mkdir(parents=True)
        self.plugin._busy = None
        self.plugin._dirconf = {str(self.root): self.root.parent / 'library'}
        self.plugin._junk_clean = True
        self.plugin._junk_exts = '.txt,.url'
        self.plugin._leftover_policy = 'off'
        self.plugin._leftover_dir = ''
        self.plugin._transfer_type = 'move'
        self.plugin._transferconf = {str(self.root): 'move'}
        self.plugin._exclude_keywords = '【更多\n更多.*访问'
        self.plugin._handoffs = {}
        self.plugin._manifests = {}
        self.plugin._recheck_pending = set()
        self.plugin._retry_counts = {}
        self.plugin.transferhis = SimpleNamespace(get_by_src=Mock(return_value=None))
        self.plugin.systemconfig = SimpleNamespace(get=Mock(return_value=[]))
        set_private(self.plugin, '__refresh_sources', Mock())
        set_private(self.plugin, '__group_by_batch', lambda _, group: [(self.child, group)] if group else [])
        set_private(self.plugin, '__order_batch', lambda _manifest, _batch, group: group)
        self.recheck = Mock()
        set_private(self.plugin, '__schedule_batch_recheck', self.recheck)

    def make_files(self, *names):
        for name in names:
            (self.child / name).write_bytes(b'fixture')

    def reconcile(self):
        rmtree = self.ns['shutil'].rmtree
        with patch.object(Path, 'unlink') as unlink, patch.object(Path, 'rmdir') as rmdir:
            self.plugin.sync_reconcile()
        self.assertEqual([rmtree.call_count, self.ns['shutil'].move.call_count,
                          unlink.call_count, rmdir.call_count], [0, 0, 0, 0],
                         f'unexpected mutation: {rmtree.call_args_list}; {unlink.call_args_list}')

    def test_pending_ad_parent_batch_is_not_deleted_in_same_reconcile(self):
        self.make_files(*CASES)
        set_private(self.plugin, '__get_manifest', lambda _: {'pending': True, 'retry_in': 123})
        set_private(self.plugin, '__handle_file', Mock(side_effect=AssertionError('pending batch was handled')))
        self.reconcile()
        self.recheck.assert_called_once_with(self.child, str(self.root), 123)

    def test_ad_parent_does_not_exclude_media_from_manifest(self):
        self.make_files(*CASES)
        batch_rels = self.plugin._CloudLinkMonitor__batch_rels
        self.assertEqual(batch_rels(self.child, ['The.Odyssey.DreamHD.mkv', 'Website.url']),
                         ['The.Odyssey.DreamHD.mkv'])

    def test_global_transfer_excludes_still_use_the_path(self):
        self.make_files(CASES[0])
        self.plugin.systemconfig.get.return_value = [r'monitor/']
        rels = self.plugin._CloudLinkMonitor__batch_rels(self.child, [CASES[0]])
        self.assertEqual(rels, [])
        get_manifest = Mock()
        set_private(self.plugin, '__batch_root', lambda *_: self.child)
        set_private(self.plugin, '__get_manifest', get_manifest)
        self.plugin._CloudLinkMonitor__handle_file(str(self.child / CASES[0]), str(self.root))
        get_manifest.assert_not_called()

    def test_ad_parent_does_not_stop_per_file_before_recognition(self):
        self.make_files(CASES[0])
        set_private(self.plugin, '__batch_root', lambda *_: self.child)
        get_manifest = Mock(return_value={'pending': True, 'retry_in': 60})
        set_private(self.plugin, '__get_manifest', get_manifest)
        self.plugin._CloudLinkMonitor__handle_file(str(self.child / CASES[0]), str(self.root))
        get_manifest.assert_called_once_with(self.child)
        self.recheck.assert_called_once_with(self.child, str(self.root), 60)

    def test_legacy_leftover_actions_preserve_subtitle_and_audio(self):
        self.plugin._junk_clean = False
        self.make_files('film.ass', 'soundtrack.flac', 'Website.url')
        for path in self.child.iterdir():
            os.utime(path, (1, 1))
        set_private(self.plugin, '__get_manifest', Mock(return_value=None))
        handle = Mock()
        set_private(self.plugin, '__handle_file', handle)
        for policy in ('quarantine', 'delete'):
            with self.subTest(policy=policy):
                self.plugin._leftover_policy = policy
                self.ns['shutil'].move.reset_mock()
                self.ns['shutil'].rmtree.reset_mock()
                self.reconcile()
        self.assertEqual(handle.call_count, 2)

    def test_scan_error_never_falls_through_to_leftover_delete(self):
        self.plugin._junk_clean = False
        self.make_files('Readme.txt')
        os.utime(self.child / 'Readme.txt', (1, 1))
        self.plugin._leftover_policy = 'delete'
        self.ns['SystemUtils'].list_files = Mock(side_effect=OSError('injected scan failure'))
        self.reconcile()
        self.ns['logger'].error.assert_called()

    def test_late_partial_upload_is_not_cleaned(self):
        self.plugin._junk_clean = False
        self.make_files('Readme.txt')
        os.utime(self.child / 'Readme.txt', (1, 1))
        self.plugin._leftover_policy = 'delete'
        list_files = self.ns['SystemUtils'].list_files

        def list_with_upload(root, exts):
            files = list_files(root, exts)
            if exts == ['.srt', '.ass']:
                self.make_files('The.Odyssey.DreamHD.mkv.part')
                os.utime(self.child / 'The.Odyssey.DreamHD.mkv.part', (1, 1))
            return files

        self.ns['SystemUtils'].list_files = list_with_upload
        self.reconcile()

    def test_failed_media_is_not_cleaned_after_retry_exhaustion(self):
        # New plugin instance, no pending manifest or handoff; only a failed MP history row.
        self.make_files(CASES[0], 'Readme.txt')
        self.plugin.transferhis.get_by_src.return_value = SimpleNamespace(status=False)
        self.plugin._retry_counts[str(self.child / CASES[0])] = 3
        set_private(self.plugin, '__get_manifest', Mock(return_value=None))
        self.reconcile()
        self.plugin.transferhis.get_by_src.assert_called_once_with(str(self.child / CASES[0]))

    def test_handoff_pending_is_not_cleaned(self):
        self.make_files(CASES[0], 'Readme.txt')
        self.plugin._handoffs[str(self.child / CASES[0])] = {'pending': True}
        set_private(self.plugin, '__get_manifest', Mock(return_value=None))
        self.reconcile()
        self.plugin.transferhis.get_by_src.assert_not_called()

    def test_start_without_completion_evidence_retains_apparently_pure_junk(self):
        self.make_files('Readme.txt', 'Website.url')
        for path in self.child.iterdir():
            os.utime(path, (1, 1))
        self.plugin._leftover_policy = 'quarantine'
        self.reconcile()

    def test_after_transfer_does_not_remove_source_on_empty_or_stale_scan(self):
        self.make_files('Readme.txt', 'late.ass')
        # TransferInfo alone does not establish readable target bytes, nor completion of the source batch.
        info = SimpleNamespace(target_item=SimpleNamespace(path='library/film.mkv'))
        self.plugin._scrape = self.plugin._notify = self.plugin._refresh = self.plugin._softlink = False
        self.plugin._strm = True
        self.plugin.eventmanager = SimpleNamespace(send_event=Mock())
        set_private(self.plugin, '__refresh_target_dir', Mock())
        self.plugin._best_version_replace = False
        inventory = Mock(return_value=[])
        self.ns['SystemUtils'].list_files = inventory
        with patch.object(Path, 'unlink') as unlink, patch.object(Path, 'rmdir') as rmdir:
            for mode in ('move', 'rclone_move', 'copy', 'rclone_copy', 'link', 'softlink'):
                with self.subTest(mode=mode):
                    self.plugin._CloudLinkMonitor__after_transfer(
                        self.child / 'original.mkv', str(self.root), None, None, info, mode, False,
                        None, None, None)
        self.ns['shutil'].rmtree.assert_not_called()
        unlink.assert_not_called()
        rmdir.assert_not_called()
        self.assertEqual(self.plugin.eventmanager.send_event.call_count, 6)


if __name__ == '__main__':
    unittest.main()
