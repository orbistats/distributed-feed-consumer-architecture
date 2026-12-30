import asyncio
import unittest
from unittest.mock import AsyncMock
from feed_arch import (FeedMessage, PartitionRouter, RetryPolicy,
                       SQLiteStore, DistributedFeedConsumer)

def msg(mid="m-1", event="event-1", payload=None):
    return FeedMessage(mid, event, "Livescore", payload or {"score": "synthetic"})

class ArchitectureTests(unittest.TestCase):
    def test_partition_is_stable(self):
        router = PartitionRouter(7)
        self.assertEqual(router.partition_for("event-X"), router.partition_for("event-X"))
        self.assertIn(router.partition_for("event-X"), range(7))

    def test_partition_count_validation(self):
        with self.assertRaises(ValueError):
            PartitionRouter(0)

    def test_store_deduplicates_message_id(self):
        with SQLiteStore() as store:
            self.assertTrue(store.process_once(msg()))
            self.assertFalse(store.process_once(msg()))
            self.assertEqual(store.get_projection("event-1")["message_count"], 1)

    def test_different_messages_for_same_event_both_apply(self):
        with SQLiteStore() as store:
            store.process_once(msg("m-1"))
            store.process_once(msg("m-2"))
            self.assertEqual(store.get_projection("event-1")["message_count"], 2)

    def test_checkpoint_round_trip(self):
        with SQLiteStore() as store:
            self.assertEqual(store.get_checkpoint("feed"), "0")
            store.save_checkpoint("feed", 123)
            self.assertEqual(store.get_checkpoint("feed"), "123")

    def test_retry_delay_is_bounded(self):
        policy = RetryPolicy(max_attempts=4, base_delay=0.1, max_delay=0.25)
        self.assertAlmostEqual(policy.delay_for(1), 0.1)
        self.assertAlmostEqual(policy.delay_for(2), 0.2)
        self.assertAlmostEqual(policy.delay_for(3), 0.25)

class AsyncArchitectureTests(unittest.IsolatedAsyncioTestCase):
    async def test_batch_processes_and_checkpoints(self):
        with SQLiteStore() as store:
            consumer = DistributedFeedConsumer(store, partitions=2)
            await consumer.start()
            results = await consumer.process_batch([msg("a"), msg("b", "event-2")], 99, "feed")
            await consumer.stop()
            self.assertEqual(results, ["processed", "processed"])
            self.assertEqual(store.get_checkpoint("feed"), "99")

    async def test_redelivery_is_duplicate(self):
        with SQLiteStore() as store:
            consumer = DistributedFeedConsumer(store, partitions=2)
            results = await consumer.process_batch([msg(), msg()], 2)
            await consumer.stop()
            self.assertEqual(results, ["processed", "duplicate"])
            self.assertEqual(store.get_projection("event-1")["message_count"], 1)

    async def test_retry_then_success(self):
        with SQLiteStore() as store:
            handler = AsyncMock(side_effect=[RuntimeError("temporary"), None])
            consumer = DistributedFeedConsumer(store, handler=handler,
                retry_policy=RetryPolicy(max_attempts=2, base_delay=0, max_delay=0))
            result = await consumer.submit(msg())
            await consumer.stop()
            self.assertEqual(result, "processed")
            self.assertEqual(handler.await_count, 2)

    async def test_exhausted_retries_go_to_dead_letter(self):
        with SQLiteStore() as store:
            handler = AsyncMock(side_effect=RuntimeError("permanent"))
            consumer = DistributedFeedConsumer(store, handler=handler,
                retry_policy=RetryPolicy(max_attempts=2, base_delay=0, max_delay=0))
            result = await consumer.process_batch([msg()], 10)
            await consumer.stop()
            self.assertEqual(result, ["dead_letter"])
            self.assertEqual(store.dead_letter_count(), 1)
            self.assertEqual(store.get_checkpoint("orbistats-provider-data"), "10")

    async def test_same_partition_preserves_submission_order(self):
        seen = []
        async def handler(message):
            seen.append(message.message_id)
        with SQLiteStore() as store:
            consumer = DistributedFeedConsumer(store, handler=handler, partitions=1)
            await consumer.process_batch([msg("first"), msg("second"), msg("third")], 3)
            await consumer.stop()
        self.assertEqual(seen, ["first", "second", "third"])

if __name__ == "__main__":
    unittest.main()
