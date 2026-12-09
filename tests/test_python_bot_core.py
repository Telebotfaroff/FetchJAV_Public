import os
import unittest
from unittest.mock import patch

from bot.config import apply_private_config
from bot.pipeline import FetchPipeline
from bot.store import GitHubStore


class PythonBotCoreTests(unittest.TestCase):
    def test_database_url_normalization(self):
        self.assertEqual(
            GitHubStore.canonical_url("HTTPS://MissAV.WS/ABF-399/?utm_source=x"),
            "https://missav.ws/ABF-399",
        )

    def test_video_identity_for_missav(self):
        self.assertEqual(
            FetchPipeline._identity("https://missav.ws/ABF-399"),
            ("ABF-399", "MISSAV"),
        )

    def test_video_identity_for_jable(self):
        self.assertEqual(
            FetchPipeline._identity("https://jable.tv/videos/ROYD-392/"),
            ("ROYD-392", "JABLE"),
        )

    def test_video_identity_fallback_is_stable(self):
        first = FetchPipeline._identity("https://missav.ws/watch/unknown")
        second = FetchPipeline._identity("https://missav.ws/watch/unknown")
        self.assertEqual(first, second)
        self.assertTrue(first[0].startswith("URL-"))

    def test_existing_secret_aliases_are_loaded(self):
        with patch.dict(os.environ, {}, clear=True):
            apply_private_config({
                "secrets": {
                    "TG_BOT_TOKEN": "test-token",
                    "TG_API_ID": 12345,
                    "TG_API_HASH": "test-hash",
                    "TG_ADMIN_IDS": [111, 222],
                }
            })
            self.assertEqual(os.environ["BOT_TOKEN"], "test-token")
            self.assertEqual(os.environ["API_ID"], "12345")
            self.assertEqual(os.environ["API_HASH"], "test-hash")
            self.assertEqual(os.environ["ALLOWED_USERS"], "111,222")


if __name__ == "__main__":
    unittest.main()
