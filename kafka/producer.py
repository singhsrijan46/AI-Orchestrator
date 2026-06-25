"""
Kafka Producer implementation for event publishing.
"""
import json
import asyncio
from typing import Any, Optional, Dict
from datetime import datetime
import uuid
import structlog
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient

from config import get_settings, Topics

logger = structlog.get_logger(__name__)


class KafkaProducerClient:
    """
    Async-friendly Kafka producer for publishing events.
    """
    
    def __init__(self, bootstrap_servers: Optional[str] = None):
        settings = get_settings()
        self.bootstrap_servers = bootstrap_servers or settings.kafka.bootstrap_servers
        self._producer: Optional[Producer] = None
        self._loop = asyncio.get_event_loop()
        
    def _get_producer(self) -> Producer:
        """Lazy initialization of producer."""
        if self._producer is None:
            self._producer = Producer({
                'bootstrap.servers': self.bootstrap_servers,
                'client.id': f'orchestrator-producer-{uuid.uuid4().hex[:8]}',
                'acks': 'all',
                'retries': 3,
                'retry.backoff.ms': 100,
            })
        return self._producer
    
    def _delivery_callback(self, err, msg):
        """Callback for delivery confirmation."""
        if err:
            logger.error("Message delivery failed", error=str(err), topic=msg.topic())
        else:
            logger.debug(
                "Message delivered",
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset()
            )
    
    async def produce(
        self,
        topic: str,
        value: Dict[str, Any],
        key: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None
    ) -> None:
        """
        Produce a message to a Kafka topic.
        
        Args:
            topic: Target topic name
            value: Message payload (will be JSON serialized)
            key: Optional message key for partitioning
            headers: Optional message headers
        """
        producer = self._get_producer()
        
        # Enrich message with metadata
        enriched_value = {
            **value,
            "_metadata": {
                "timestamp": datetime.utcnow().isoformat(),
                "message_id": str(uuid.uuid4()),
                "source": "orchestrator",
            }
        }
        
        # Serialize
        value_bytes = json.dumps(enriched_value).encode('utf-8')
        key_bytes = key.encode('utf-8') if key else None
        
        # Convert headers
        kafka_headers = [(k, v.encode('utf-8')) for k, v in (headers or {}).items()]
        
        # Produce (this is sync but non-blocking)
        producer.produce(
            topic=topic,
            value=value_bytes,
            key=key_bytes,
            headers=kafka_headers,
            callback=self._delivery_callback
        )
        
        # Poll to trigger callbacks
        producer.poll(0)
        
        logger.info(
            "Event produced",
            topic=topic,
            key=key,
            message_id=enriched_value["_metadata"]["message_id"]
        )
    
    async def flush(self, timeout: float = 10.0) -> int:
        """
        Flush pending messages.
        
        Returns:
            Number of messages still in queue (0 means all flushed)
        """
        producer = self._get_producer()
        remaining = producer.flush(timeout)
        if remaining > 0:
            logger.warning("Some messages were not delivered", remaining=remaining)
        return remaining
    
    def close(self):
        """Close the producer."""
        if self._producer:
            self._producer.flush()
            self._producer = None


# Singleton instance for convenience
_default_producer: Optional[KafkaProducerClient] = None


def get_producer() -> KafkaProducerClient:
    """Get the default producer instance."""
    global _default_producer
    if _default_producer is None:
        _default_producer = KafkaProducerClient()
    return _default_producer


async def produce_event(
    topic: str,
    event_type: str,
    payload: Dict[str, Any],
    task_id: Optional[str] = None,
    correlation_id: Optional[str] = None
) -> None:
    """
    Convenience function to produce an event.
    
    Args:
        topic: Target topic
        event_type: Type of event (e.g., 'task_created', 'task_completed')
        payload: Event payload
        task_id: Optional task identifier
        correlation_id: Optional correlation ID for tracing
    """
    producer = get_producer()
    
    event = {
        "event_type": event_type,
        "task_id": task_id or str(uuid.uuid4()),
        "correlation_id": correlation_id or str(uuid.uuid4()),
        "payload": payload,
    }
    
    await producer.produce(
        topic=topic,
        value=event,
        key=task_id,
        headers={
            "event_type": event_type,
            "correlation_id": event.get("correlation_id", ""),
        }
    )

