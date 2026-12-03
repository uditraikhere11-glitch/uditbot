import asyncio
import unittest


class WatcherBackgroundRolloverTests(unittest.TestCase):
    def test_background_recovery_after_watcher_poll_at_cutoff(self):
        from tests.test_pr144_live_recovery_and_rollover import LiveRecoveryAndRollover

        replay = LiveRecoveryAndRollover(methodName="runTest")
        self.addCleanup(replay.doCleanups)
        replay.setUp()
        replay.startup()
        replay.overnight()
        replay.poll()
        replay.move(26, 8, 30)
        replay.blocked()
        replay.settle()
        # The historical fixture disables the automatic worker for its manually
        # driven cases. Restore normal scheduling only after the cutoff block.
        replay.gate._historical_background_retry_after = 0

        async def watch_until_recovered():
            task = asyncio.create_task(replay.f.watcher.run())
            try:
                async with asyncio.timeout(10):
                    while not replay.gate.is_accepting_entries:
                        await asyncio.sleep(0.02)
                replay.healthy("VERIFIED_SETTLED_HOLDINGS")
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                # The background thread is independent of the scheduling task.
                lock = replay.gate._historical_background_lock
                self.assertTrue(await asyncio.to_thread(lock.acquire, True, 5))
                lock.release()

        asyncio.run(watch_until_recovered())
