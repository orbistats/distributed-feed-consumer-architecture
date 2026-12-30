"""Partitioned asynchronous feed consumer."""
import asyncio
from collections.abc import Awaitable, Callable
from .partition import PartitionRouter
from .retry import RetryPolicy

Handler = Callable[[object], Awaitable[None]]

class DistributedFeedConsumer:
    def __init__(self, store, handler: Handler | None = None,
                 partitions: int = 4, retry_policy: RetryPolicy | None = None):
        self.store = store
        self.router = PartitionRouter(partitions)
        self.retry_policy = retry_policy or RetryPolicy()
        self.handler = handler or self._default_handler
        self.queues = [asyncio.Queue() for _ in range(partitions)]
        self._workers = []
        self._stopping = False

    async def _default_handler(self, message):
        # Keep application processing side effects inside the store transaction.
        # This hook is for validation/enrichment that is safe to retry.
        return None

    async def start(self):
        if self._workers:
            return
        self._stopping = False
        self._workers = [
            asyncio.create_task(self._worker(i, queue), name=f"feed-worker-{i}")
            for i, queue in enumerate(self.queues)
        ]

    async def submit(self, message):
        if not self._workers:
            await self.start()
        partition = self.router.partition_for(message.event_key)
        future = asyncio.get_running_loop().create_future()
        await self.queues[partition].put((message, future))
        return await future

    async def _worker(self, partition, queue):
        while True:
            item = await queue.get()
            if item is None:
                queue.task_done()
                return
            message, future = item
            try:
                status = await self._process(message)
                if not future.done():
                    future.set_result(status)
            except Exception as exc:
                if not future.done():
                    future.set_exception(exc)
            finally:
                queue.task_done()

    async def _process(self, message):
        last_error = None
        for attempt in range(1, self.retry_policy.max_attempts + 1):
            try:
                await self.handler(message)
                applied = self.store.process_once(message)
                return "processed" if applied else "duplicate"
            except Exception as exc:
                last_error = exc
                if attempt < self.retry_policy.max_attempts:
                    await self.retry_policy.wait(attempt)
        self.store.save_dead_letter(message, repr(last_error),
                                    self.retry_policy.max_attempts)
        return "dead_letter"

    async def process_batch(self, messages, cursor, checkpoint_name="orbistats-provider-data"):
        """Process all messages; checkpoint only after each is durable or in DLQ."""
        results = await asyncio.gather(*(self.submit(m) for m in messages))
        self.store.save_checkpoint(checkpoint_name, cursor)
        return results

    async def stop(self):
        if not self._workers:
            return
        await asyncio.gather(*(q.join() for q in self.queues))
        for q in self.queues:
            await q.put(None)
        await asyncio.gather(*self._workers)
        self._workers.clear()
