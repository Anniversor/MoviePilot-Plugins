import unittest

from test_seedhub_flaresolverr import load_plugin

GB = 1024 ** 3


class SeedPriority(unittest.TestCase):
    """Which magnet rows are worth one of the few relay-page reads a search can afford."""

    def setUp(self):
        self.module = load_plugin()

    def score(self, title, size=0.0, kind=None, features=()):
        return getattr(self.module, '_seed_priority')(title, list(features), size, kind)

    def gain(self, title, plain='The.Work.2026.BluRay.x264-GRP', **row):
        return round(self.score(title, **row) - self.score(plain, **row), 2)

    def test_explicit_chinese_subtitles_outweigh_every_other_preference(self):
        for title in ('作品[中文字幕/特效字幕].The.Work.2026.BluRay.x264-GRP',
                      '作品[简繁英字幕].The.Work.2026.BluRay.x264-GRP',
                      '作品[简繁英双语字幕].The.Work.2026.BluRay.x264-GRP',
                      '作品.2026.BD.AAC.H264.CHS-ENG.GRP',
                      'The.Work.2026.BluRay.x264.CHT-GRP',
                      '作品 导演版.蓝光版.BD中英双字.mp4',
                      '[字幕组] 作品 [简日双语][BIG5]',
                      '作品.2026.BluRay.x264.中字-GRP'):
            with self.subTest(title=title):
                self.assertEqual(self.gain(title), 40)

    def test_chinese_title_or_chinese_audio_is_not_taken_for_chinese_subtitles(self):
        for title in ('作品.2026.BluRay.x264-GRP',
                      '作品 导演版.国英双语.BluRay.x264-GRP',
                      '作品[国英多音轨].The.Work.2026.BluRay.x264-GRP',
                      '作品.2026.国语配音.粤语.BluRay.x264-GRP',
                      '作品[双语字幕].The.Work.2026.BluRay.x264-GRP',
                      'The.Work.2026.MULTi.SUBS.BluRay.x264-CHSTEAM',
                      'The.Chtonic.Work.2026.BluRay.x264-GRP'):
            with self.subTest(title=title):
                self.assertEqual(self.gain(title), 0)

    def test_a_note_that_chinese_subtitles_are_missing_is_not_taken_for_chinese_subtitles(self):
        for note in ('无中字', '無中字', '暂无中文字幕', '不含中文字幕', '非中字', '无中英字幕', '没有中文字幕', '無簡繁字幕',
                     '未含简体字幕', '不带中字', '缺中字', '无简体中文字幕', '无简繁中字'):
            with self.subTest(note=note):
                self.assertEqual(self.gain(f'作品[{note}].The.Work.2026.BluRay.x264-GRP'), 0)
        # What is missing may be something else, and a later note may still promise them.
        for title in ('作品[无水印中字].The.Work.2026.BluRay.x264-GRP', '作品[无删减/中文字幕].The.Work.2026.BluRay.x264-GRP',
                      '作品[无中字].The.Work.2026.BluRay.x264.CHS-GRP'):
            with self.subTest(title=title):
                self.assertEqual(self.gain(title), 40)

    def test_dynamic_range_counts_once_at_its_best_grade(self):
        for marker, points in (('DV', 24), ('DoVi', 24), ('Dolby.Vision', 24), ('Dolby Vision', 24), ('杜比视界', 24),
                               ('HDR10+', 20), ('HDR10Plus', 20), ('HDR10P', 20),
                               ('HDR10', 18), ('HDR', 18), ('HLG', 18),
                               ('DV.HDR10Plus', 24), ('HDR10/DV', 24), ('HDR10.HDR10+', 20), ('HDR.HDR10', 18)):
            with self.subTest(marker=marker):
                self.assertEqual(self.gain(f'The.Work.2026.{marker}.BluRay.x264-GRP'), points)

    def test_dolby_audio_and_lookalike_words_are_not_dolby_vision_or_hdr(self):
        for marker in ('Dolby.Atmos.TrueHD.7.1', 'Dolby.Digital.Plus', 'DD5.1', 'DDP5.1.Atmos', 'DVDRip', 'DVD9',
                       'HDRip', 'HDTV', 'HDTVRip', 'ADVD'):
            with self.subTest(marker=marker):
                self.assertEqual(self.gain(f'The.Work.2026.{marker}.BluRay.x264-GRP'), 0)
        # The site's own 杜比 tag appears on rows whose title only promises Dolby audio.
        plain = 'The.Work.2026.BluRay.x264-GRP'
        self.assertEqual(self.score(plain, features=['蓝光', '杜比']), self.score(plain, features=['蓝光']))

    def test_unlabelled_dynamic_range_ranks_above_a_release_that_says_it_is_sdr(self):
        self.assertLess(self.gain('The.Work.2026.SDR.BluRay.x264-GRP'), 0)
        self.assertEqual(self.gain('The.Work.2026.HLG.HDR.SDR.BluRay.x264-GRP'), 18)

    def test_resolution_is_read_from_the_release_name_before_the_site_tag(self):
        for marker, points in (('4320p', 22), ('2160p', 20), ('BD2160P', 20), ('1440p', 14), ('1080p', 10),
                               ('BD1080P', 10), ('1080i', 10), ('720p', 4), ('480p', 0),
                               ('4K', 18), ('UHD', 18)):
            with self.subTest(marker=marker):
                self.assertEqual(self.gain(f'The.Work.2026.{marker}.BluRay.x264-GRP'), points)
        plain = 'The.Work.2026.BluRay.x264-GRP'
        self.assertEqual(self.score(plain, features=['蓝光', '4K']) - self.score(plain, features=['蓝光']), 18)

    def test_downscaled_or_mislabelled_4k_is_scored_at_its_real_resolution(self):
        for title in ('The.Work.2026.IMAX.1080p.10bit.DS4K.BluRay.x265-GRP',
                      'The Work IMAX HDR10 4KDS 1080p SVT-AV1-GRP',
                      'The Work (2026) UHD BDRip 1080p AV1-GRP'):
            with self.subTest(title=title):
                self.assertEqual(self.gain(title, plain=title.replace('1080p', '480p'), features=['4K']), 10)
        # No line count at all, but the name itself says the 4K was scaled down: the site's 4K tag is not believed.
        scaled = 'The.Work.2026.DS4K.BluRay.x265-GRP'
        self.assertEqual(self.score(scaled, features=['4K']), self.score(scaled))
        # Two line counts in one name: the encode is the lower one.
        self.assertEqual(self.gain('The.Work.2026.2160p.Source.1080p.Encode.BluRay.x265-GRP'), 10)

    def test_film_size_scores_best_at_twenty_to_thirty_gigabytes_and_fades_either_side(self):
        points = {size: self.score('The.Work.2026.BluRay.x264-GRP', size * GB, 'movie')
                  for size in (1, 5, 10, 15, 20, 25, 30, 41, 60, 82, 200)}
        self.assertEqual({points[size] for size in (20, 25, 30)}, {16})
        self.assertTrue(points[5] < points[10] < points[15] < points[20], points)
        self.assertTrue(points[30] > points[41] > points[60] > points[82], points)
        self.assertTrue(10 < points[10] < 12 and 12 < points[41] < 13 and 4 < points[82] < 5, points)
        self.assertEqual((points[1], points[200]), (0, 0))  # never negative: size alone removes no row

    def test_size_that_is_unknown_or_cannot_be_judged_is_neither_rewarded_nor_punished(self):
        plain = 'The.Work.2026.BluRay.x264-GRP'
        self.assertEqual(self.score(plain, 0, 'movie'), 8)
        self.assertEqual(self.score(plain, 25 * GB, None), 8)
        # A collection's size says little about each film in it.
        self.assertEqual(self.score('作品[共2部合集].The.Work.2026.BluRay.x264-GRP', 64 * GB, 'movie'), 8)

    def test_a_size_too_small_to_measure_is_unknown_rather_than_an_error(self):
        for kind in ('movie', 'tv'):
            with self.subTest(kind=kind):
                self.assertEqual(self.score('Show.S01E05.BluRay.x264-GRP', size=1e-316, kind=kind),
                                 self.score('Show.S01E05.BluRay.x264-GRP', kind=kind))

    def test_what_follows_an_episode_number_is_not_read_as_the_end_of_a_range(self):
        for tail in ('-1080p.WEB-DL', '-10bit.1080p.WEB-DL', ' - 10bit 1080p WEB-DL'):
            with self.subTest(tail=tail):
                self.assertEqual(self.score(f'Show.S01E05{tail}', 8 * GB, 'tv'),
                                 self.score('Show.S01E05.1080p.WEB-DL', 8 * GB, 'tv'))

    def test_a_range_with_a_version_or_a_finished_mark_is_still_a_pack(self):
        for title in ('Show.S01E01-E10END.1080p.WEB-DL', 'Show.S01E01-E10Fin.1080p.WEB-DL', 'Show.EP01-EP10Complete.1080p',
                      'Show.E01-E10v2.1080p.WEB-DL', 'Show.S01E01-S01E10.1080p.WEB-DL'):
            with self.subTest(title=title):
                self.assertEqual(getattr(self.module, '_episode_count')(title), 10)
                self.assertIsNone(getattr(self.module, '_single_episode')(title))

    def test_a_line_count_in_the_name_is_not_topped_up_by_a_4k_word_or_tag(self):
        plain = self.score('The.Work.2026.BluRay.x264-GRP')
        self.assertEqual(self.score('The.Work.2026.2160p.UHD.BluRay.x265-GRP', features=['4K']), plain + 20)
        self.assertEqual(self.score('The.Work.2026.1080p.BluRay.x265-GRP', features=['4K']), plain + 10)

    def test_series_size_is_judged_per_episode_when_the_episode_count_is_clear(self):
        for title, size in (('The.Show.S01E05.2160p.WEB-DL-GRP', 8),
                            ('The.Show.S01E01-E10.2160p.WEB-DL-GRP', 80),
                            ('The.Show.S02.EP01-EP12.2160p.WEB-DL-GRP', 96),
                            ('剧集.第一季.全10集.2160p.WEB-DL-GRP', 60),
                            ('剧集.第3集.2160p.WEB-DL-GRP', 9.9),
                            ('剧集.第01-08集.2160p.WEB-DL-GRP', 64),
                            ('剧集.2026.12集全.2160p.WEB-DL-GRP', 110)):
            with self.subTest(title=title):
                self.assertEqual(self.score(title, size * GB, 'tv') - self.score(title, 0, 'tv'), 8)
        # A half-hour cartoon episode is about half the size of a 45-minute drama episode.
        self.assertEqual(self.score('[GRP] Show - 07 [1080p]', 4 * GB, 'anime'), self.score('[GRP] Show - 07 [1080p]', 8 * GB, 'tv'))
        small = self.score('The.Show.S01E05.1080p.WEB-DL-GRP', 1.5 * GB, 'tv')
        self.assertTrue(self.score('The.Show.S01E05.1080p.WEB-DL-GRP', 3 * GB, 'tv') > small > 0)

    def test_series_size_is_left_alone_when_episodes_are_unclear_or_the_numbers_disagree(self):
        for title, size in (('The.Show.S01.2160p.WEB-DL-GRP', 80),
                            ('剧集.第一季.2160p.WEB-DL-GRP', 4),
                            ('The.Show.Complete.Series.1080p.BluRay-GRP', 300),
                            ('The.Show.2026.2160p.WEB-DL-GRP', 8),
                            ('The.Show.S01E05.2160p.WEB-DL-GRP', 95),  # one episode cannot be this large: a mislabelled pack
                            ('剧集.全40集.1080p.WEB-DL-GRP', 0.9),  # nor forty episodes this small
                            ('The.Show.S01E10-E01.2160p.WEB-DL-GRP', 80)):
            with self.subTest(title=title):
                self.assertEqual(self.score(title, size * GB, 'tv'), self.score(title, 0, 'tv'))


if __name__ == '__main__':
    unittest.main()
