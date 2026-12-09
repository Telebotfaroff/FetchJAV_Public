import asyncio
import os
import unittest
from unittest.mock import patch

from bot.config import apply_private_config
from bot.pipeline import AdjustableSemaphore, FetchPipeline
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


class PythonBotAsyncTests(unittest.IsolatedAsyncioTestCase):
    async def test_adjustable_semaphore_can_raise_limit_live(self):
        gate = AdjustableSemaphore(1)
        async with gate:
            await gate.resize(2)
            async with gate:
                self.assertEqual(gate._active, 2)

    async def test_cancel_for_chat_only_cancels_matching_jobs(self):
        pipeline = FetchPipeline.__new__(FetchPipeline)
        task_a = asyncio.create_task(asyncio.sleep(30))
        task_b = asyncio.create_task(asyncio.sleep(30))
        pipeline._active = {
            "a": {"chat_id": 100, "task": task_a},
            "b": {"chat_id": 200, "task": task_b},
        }
        self.assertEqual(pipeline.cancel_for_chat(100), 1)
        await asyncio.gather(task_a, return_exceptions=True)
        self.assertTrue(task_a.cancelled())
        self.assertFalse(task_b.done())
        task_b.cancel()
        await asyncio.gather(task_b, return_exceptions=True)


if __name__ == "__main__":
    unittest.main()
