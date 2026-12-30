"""Synthetic multi-partition consumer demonstration."""
import asyncio
from feed_arch import FeedMessage, SQLiteStore, DistributedFeedConsumer

async def main():
    synthetic_messages = [
        FeedMessage("SYN-MSG-001", "SYN-EVENT-001", "Livescore",
                    {"score": {"home": 1, "away": 0}}),
        FeedMessage("SYN-MSG-002", "SYN-EVENT-002", "PreMatch",
                    {"markets": [{"name": "synthetic-market"}]}),
        FeedMessage("SYN-MSG-003", "SYN-EVENT-001", "Livescore",
                    {"score": {"home": 1, "away": 1}}),
        FeedMessage("SYN-MSG-004", "SYN-EVENT-003", "InPlay",
                    {"status": "synthetic-live"}),
        FeedMessage("SYN-MSG-001", "SYN-EVENT-001", "Livescore",
                    {"score": {"home": 1, "away": 0}}),  # synthetic redelivery
    ]
    with SQLiteStore(":memory:") as store:
        consumer = DistributedFeedConsumer(store, partitions=3)
        await consumer.start()
        results = await consumer.process_batch(synthetic_messages, cursor="SYN-CURSOR-005",
                                               checkpoint_name="synthetic-feed")
        await consumer.stop()
        print("results:", results)
        print("event projection:", store.get_projection("SYN-EVENT-001"))
        print("saved checkpoint:", store.get_checkpoint("synthetic-feed"))
        print("dead letters:", store.dead_letter_count())

if __name__ == "__main__":
    asyncio.run(main())
