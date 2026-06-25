"""
Kafka Consumer implementation for event processing.
"""
import json
import asyncio
from typing import Any, Optional, Dict, Callable, List, Awaitable
from datetime import datetime
import uuid
import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException

from config import get_settings

logger = structlog.get_logger(__name__)


class KafkaConsumerClient:
    """
    Async Kafka consumer for processing events.
    """
    
    def __init__(
        self,
        topics: List[str],
        group_id: Optional[str] = None,
        bootstrap_servers: Optional[str] = None,
        auto_offset_reset: str = "earliest"
    ):
        settings = get_settings()
        self.topics = topics
        self.group_id = group_id or settings.kafka.group_id
        self.bootstrap_servers = bootstrap_servers or settings.kafka.bootstrap_servers
        self.auto_offset_reset = auto_offset_reset
        self._consumer: Optional[Consumer] = None
        self._running = False
        
    def _get_consumer(self) -> Consumer:
        """Initialize and return consumer."""
        if self._consumer is None:
            self._consumer = Consumer({
                'bootstrap.servers': self.bootstrap_servers,
                'group.id': self.group_id,
                'auto.offset.reset': self.auto_offset_reset,
                'enable.auto.commit': True,
                'auto.commit.interval.ms': 5000,
                'session.timeout.ms': 30000,
                'max.poll.interval.ms': 300000,
            })
            self._consumer.subscribe(self.topics)
            logger.info(
                "Consumer initialized",
                topics=self.topics,
                group_id=self.group_id
            )
        return self._consumer
    
    async def consume_one(self, timeout: float = 1.0) -> Optional[Dict[str, Any]]:
        """
        Consume a single message.
        
        Args:
            timeout: Poll timeout in seconds
            
        Returns:
            Parsed message or None if no message available
        """
        consumer = self._get_consumer()
        
        # Poll is blocking, run in executor
        loop = asyncio.get_event_loop()
        msg = await loop.run_in_executor(
            None, 
            lambda: consumer.poll(timeout)
        )
        
        if msg is None:
            return None
            
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                logger.debug("Reached end of partition", partition=msg.partition())
                return None
            else:
                raise KafkaException(msg.error())
        
        # Parse message
        try:
            value = json.loads(msg.value().decode('utf-8'))
        except json.JSONDecodeError:
            logger.error("Failed to decode message", raw=msg.value())
            value = {"raw": msg.value().decode('utf-8', errors='replace')}
        
        # Extract headers
        headers = {}
        if msg.headers():
            headers = {k: v.decode('utf-8') for k, v in msg.headers()}
        
        return {
            "topic": msg.topic(),
            "partition": msg.partition(),
            "offset": msg.offset(),
            "key": msg.key().decode('utf-8') if msg.key() else None,
            "value": value,
            "headers": headers,
            "timestamp": msg.timestamp()[1] if msg.timestamp()[0] else None,
        }
    
    async def consume(
        self,
        handler: Callable[[Dict[str, Any]], Awaitable[None]],
        poll_timeout: float = 1.0,
        batch_size: int = 1
    ) -> None:
        """
        Start consuming messages in a loop.
        
        Args:
            handler: Async function to handle each message
            poll_timeout: Timeout for each poll operation
            batch_size: Number of messages to process before committing
        """
        self._running = True
        logger.info("Starting consumer loop", topics=self.topics)
        
        processed_count = 0
        
        try:
            while self._running:
                message = await self.consume_one(poll_timeout)
                
                if message:
                    try:
                        await handler(message)
                        processed_count += 1
                        
                        logger.debug(
                            "Message processed",
                            topic=message["topic"],
                            offset=message["offset"],
                            event_type=message.get("value", {}).get("event_type")
                        )
                        
                    except Exception as e:
                        logger.error(
                            "Error processing message",
                            error=str(e),
                            message=message,
                            exc_info=True
                        )
                        # Could implement dead letter queue here
                        
                else:
                    # No message, yield control
                    await asyncio.sleep(0.01)
                    
        except asyncio.CancelledError:
            logger.info("Consumer cancelled")
        finally:
            self.close()
            logger.info("Consumer stopped", total_processed=processed_count)
    
    def stop(self):
        """Signal the consumer to stop."""
        self._running = False
    
    def close(self):
        """Close the consumer."""
        if self._consumer:
            self._consumer.close()
            self._consumer = None


async def consume_events(
    topics: List[str],
    handler: Callable[[Dict[str, Any]], Awaitable[None]],
    group_id: Optional[str] = None
) -> None:
    """
    Convenience function to consume events from topics.
    
    Args:
        topics: List of topics to subscribe to
        handler: Async handler for each message
        group_id: Optional consumer group ID
    """
    consumer = KafkaConsumerClient(topics=topics, group_id=group_id)
    await consumer.consume(handler)

