import base64
import unittest

import addon


def _enc(plain, seed_hex, rounds):
    x = int(seed_hex, 16) & 0xFFFFFFFF
    for _ in range(rounds):
        x = (x * 1103515245 + 12345) & 0xFFFFFFFF
    raw = plain.encode("utf-8")
    out = bytearray()
    for b in raw:
        x = (x * 1103515245 + 12345) & 0xFFFFFFFF
        out.append(b ^ ((x >> 16) & 255))
    return base64.b64encode(bytes(out)).decode("ascii")


class UnitTests(unittest.TestCase):
    def test_token_decode_roundtrip(self):
        tok = "/file/ABCdef1234567890_token"
        enc = _enc(tok, "a1b2c3d4", 7)
        self.assertEqual(addon._mlbd_dec(enc, "a1b2c3d4", 7), tok)

    def test_tokens_and_labels(self):
        url = "/file/ABCDEFGH12345678"
        enc = _enc(url, "ffeeddcc", 3)
        html = (
            '<a data-dl="%s" data-ds="ffeeddcc" data-dr="3" '
            'href="/file/x">1080p [1080p • 4.5 GB]</a>'
            % enc
        )
        toks = addon._toks_lab(html)
        self.assertEqual(len(toks), 1)
        self.assertEqual(toks[0]["t"], url)
        self.assertEqual(toks[0]["q"], 1080)
        self.assertIn("4.5 GB", toks[0]["size"])

    def test_identity_matching(self):
        self.assertTrue(addon._same_movie(
            "The Odyssey", "The Odyssey (2026) [Hindi ORG IMaX BluRay Version]"))
        self.assertFalse(addon._same_movie("The Odyssey", "The Odyssey 2 (2026)"))
        self.assertTrue(addon._same_series(
            "Breaking Bad", "Breaking Bad (2008) S04 [Ep 01-08 Added]"))
        self.assertFalse(addon._same_series(
            "Breaking Bad", "Better Call Saul (2015) S01"))

    def test_season_and_quality(self):
        self.assertEqual(addon._season_of("Breaking Bad (2008) S04 [Ep 01-08 Added]"), 4)
        self.assertEqual(addon._season_of("Game of Thrones Season 4 Completed"), 4)
        self.assertEqual(addon._movie_quality("Movie 1080p.mkv"), 1080)
        self.assertEqual(addon._movie_quality("Movie 4K-HD"), 2160)

    def test_search_parse_and_picks(self):
        html = (
            '<a href="/movie/mKs_abc1234567890"><img alt="The Odyssey (2026)">'
            '<span class="mlbd-lm-title">The Odyssey (2026)</span></a>'
            '<a href="/series/mKs_ser1234567890">'
            '<span class="mlbd-lm-title">Breaking Bad (2008) S01</span></a>'
        )
        items = addon._parse_search(html)
        self.assertEqual(len(items), 2)
        movie_picks = addon._picks(items, "The Odyssey", "2026", "movie", 0, 0)
        self.assertEqual([p["path"] for p in movie_picks],
                         ["/movie/mKs_abc1234567890"])
        ser_picks = addon._picks(items, "Breaking Bad", "2008", "series", 1, 1)
        self.assertEqual([p["path"] for p in ser_picks],
                         ["/series/mKs_ser1234567890"])

    def test_episode_groups_and_match(self):
        html = (
            '<div data-ep="s01e01 s01 • episode 1"><a data-episode-number="1" '
            'data-season-number="1"></a></div>'
            '<div data-ep="s01e02 s01 • episode 2"></div>'
        )
        groups = addon._ep_groups(html)
        self.assertEqual([(g["s"], g["e"]) for g in groups], [(1, 1), (1, 2)])
        self.assertTrue(addon._ep_file_match("Show.S01E02.1080p.mkv", 1, 2))
        self.assertTrue(addon._ep_file_match("Show.S01E01-E04.1080p.mkv", 1, 3))
        self.assertFalse(addon._ep_file_match("Show.S02E02.1080p.mkv", 1, 2))

    def test_links_and_buttons(self):
        html = (
            '<a href="/file/ABCDEFGHIJK1234567890" data-host="fsl">FSL</a>'
            '<a href="/file/ABCDEFGHIJK1234567891" data-host="telegram-entry">TG</a>'
            '<a class="x" data-host="xcloud" data-g="abc">XC</a>'
            '<p>https://fsl.movielink.tv/d/TOKEN123</p>'
        )
        btns = addon._buttons(html)
        self.assertEqual(len(btns), 1)
        self.assertEqual(btns[0]["host"], "fsl")
        links = addon._links_in(html)
        self.assertTrue(any(l["s"] == "FSL" for l in links))

    def test_moviebox_naming(self):
        self.assertEqual(addon.display_name("The Odyssey", "Hindi"),
                         "The Odyssey")
        self.assertEqual(addon.display_name("Breaking Bad", "Hindi", "S1"),
                         "Breaking Bad S1")
        self.assertEqual(addon.display_name("The Odyssey (Hindi)", "Hindi"),
                         "The Odyssey")
        self.assertEqual(addon.display_name("The Odyssey (Marathi)", "Marathi"),
                         "The Odyssey")
        self.assertEqual(
            addon.build_description("Hindi", "1080p", "BluRay", "S1",
                                    ["Codec: H.264", "Size: 1.2 GB"]),
            "Language: Hindi | Quality: 1080p | Type: BluRay | Season: S1 | "
            "Codec: H.264 | Size: 1.2 GB")
        self.assertEqual(addon.stream_filename("The Odyssey [Hindi]", "1080p", "mkv"),
                         "The Odyssey [Hindi] 1080p.mkv")

    def test_cards_remove_2160_and_priority_1080_720_480(self):
        results = [
            {"name": "Movie.2026.2160p.Hindi.mkv", "size": "20 GB", "q": 2160,
             "mirrors": [{"u": "https://x/2160", "s": "FSL Worker"}]},
            {"name": "Movie.2026.480p.Hindi.mkv", "size": "500 MB", "q": 480,
             "mirrors": [{"u": "https://x/480", "s": "FSL Worker"}]},
            {"name": "Movie.2026.720p.Hindi.mkv", "size": "1.5 GB", "q": 720,
             "mirrors": [{"u": "https://x/720", "s": "FSL Worker"}]},
            {"name": "Movie.2026.1080p.Hindi.h264.mkv", "size": "4 GB", "q": 1080,
             "mirrors": [{"u": "https://x/1080", "s": "FSL Worker"}]},
        ]
        cards = addon._make_cards(results, "Movie", "movie", "tt1", 0, 0)
        self.assertEqual([c["url"] for c in cards],
                         ["https://x/1080", "https://x/720", "https://x/480"])
        self.assertEqual(cards[0]["name"], "Movie")
        self.assertEqual(cards[0]["description"],
                         "Language: Hindi | Quality: 1080p | Codec: H.264 | Size: 4 GB")
        self.assertEqual(cards[0]["behaviorHints"]["filename"],
                         "Movie 1080p.mkv")
        self.assertTrue(all("2160" not in c["url"] for c in cards))

    def test_manifest_shape(self):
        self.assertEqual(addon.MANIFEST["resources"], ["stream"])
        self.assertEqual(addon.MANIFEST["types"], ["movie", "series"])
        self.assertIn("tt", addon.MANIFEST["idPrefixes"])

    def test_beamup_host_suffix(self):
        handler = addon.Handler.__new__(addon.Handler)
        handler.headers = {
            "Host": "aef24bf329f9-movielinkbd",
            "X-Forwarded-Proto": "https",
        }
        self.assertEqual(
            handler._host_base(),
            "https://aef24bf329f9-movielinkbd.baby-beamup.club")


if __name__ == "__main__":
    unittest.main(verbosity=2)
