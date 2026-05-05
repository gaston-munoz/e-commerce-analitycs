from __future__ import annotations

import asyncio
import time

import aio_pika

from shared.application.ports.event_consumer import BatchHandler, IncomingMessage


class RabbitMQConsumer:
    """Pull-based batching consumer.

    Loop:
      1. Pull up to `batch_size` messages, capped at `max_wait_ms` total.
      2. Hand the batch to the application handler.
      3. ACK / NACK each message based on the returned BatchOutcome.
    """

    _POLL_INTERVAL_S = 0.05

    def __init__(self, channel: aio_pika.abc.AbstractChannel, queue_name: str) -> None:
        self._channel = channel
        self._queue_name = queue_name
        self._stopped = False

    async def run(self, handler: BatchHandler, batch_size: int, max_wait_ms: int) -> None:
        queue = await self._channel.get_queue(self._queue_name)
        while not self._stopped:
            batch = await self._pull_batch(queue, batch_size, max_wait_ms)
            if not batch:
                continue
            await self._process_batch(batch, handler)

    async def _pull_batch(
        self,
        queue: aio_pika.abc.AbstractQueue,
        batch_size: int,
        max_wait_ms: int,
    ) -> list[aio_pika.abc.AbstractIncomingMessage]:
        batch: list[aio_pika.abc.AbstractIncomingMessage] = []
        deadline = time.monotonic() + (max_wait_ms / 1000)
        while len(batch) < batch_size and not self._stopped:
            message = await queue.get(no_ack=False, fail=False)
            if message is None:
                if time.monotonic() >= deadline:
                    break
                await asyncio.sleep(self._POLL_INTERVAL_S)
                continue
            batch.append(message)
        return batch

    async def _process_batch(
        self,
        batch: list[aio_pika.abc.AbstractIncomingMessage],
        handler: BatchHandler,
    ) -> None:
        envelopes: list[IncomingMessage] = []
        for amqp_msg in batch:
            mid = amqp_msg.message_id or str(amqp_msg.delivery_tag)
            envelopes.append(IncomingMessage(message_id=mid, payload=amqp_msg.body))

        try:
            outcome = await handler(envelopes)
        except Exception:
            # Application crashed mid-batch — requeue everything for at-least-once.
            for amqp_msg in batch:
                await amqp_msg.nack(requeue=True)
            raise

        acked = set(outcome.acked)
        rejected = set(outcome.rejected)
        for amqp_msg, env in zip(batch, envelopes):
            if env.message_id in acked:
                await amqp_msg.ack()
            elif env.message_id in rejected:
                await amqp_msg.nack(requeue=False)  # → DLX → DLQ
            else:
                await amqp_msg.nack(requeue=True)

    async def stop(self) -> None:
        self._stopped = True

    async def close(self) -> None:
        if not self._channel.is_closed:
            await self._channel.close()
