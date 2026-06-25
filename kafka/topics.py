"""
Kafka Topic Management.
"""
import structlog
from typing import List, Optional, Dict
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException

from config import get_settings, Topics

logger = structlog.get_logger(__name__)


class TopicManager:
    """
    Manages Kafka topics for the orchestrator.
    """
    
    # Default topic configurations
    DEFAULT_TOPICS: Dict[str, Dict] = {
        Topics.TASKS: {"partitions": 3, "replication_factor": 1},
        Topics.PLANNER: {"partitions": 1, "replication_factor": 1},
        Topics.RESEARCH: {"partitions": 3, "replication_factor": 1},
        Topics.CODE: {"partitions": 3, "replication_factor": 1},
        Topics.SUMMARIZE: {"partitions": 1, "replication_factor": 1},
        Topics.RESULTS: {"partitions": 3, "replication_factor": 1},
        Topics.EVENTS: {"partitions": 3, "replication_factor": 1},
        Topics.DEAD_LETTER: {"partitions": 1, "replication_factor": 1},
    }
    
    def __init__(self, bootstrap_servers: Optional[str] = None):
        settings = get_settings()
        self.bootstrap_servers = bootstrap_servers or settings.kafka.bootstrap_servers
        self._admin: Optional[AdminClient] = None
    
    def _get_admin(self) -> AdminClient:
        """Get admin client."""
        if self._admin is None:
            self._admin = AdminClient({
                'bootstrap.servers': self.bootstrap_servers,
            })
        return self._admin
    
    def list_topics(self) -> List[str]:
        """List all topics in the cluster."""
        admin = self._get_admin()
        metadata = admin.list_topics(timeout=10)
        return list(metadata.topics.keys())
    
    def create_topics(
        self,
        topics: Optional[Dict[str, Dict]] = None,
        timeout: float = 30.0
    ) -> Dict[str, bool]:
        """
        Create topics if they don't exist.
        
        Args:
            topics: Dict mapping topic name to config (partitions, replication_factor)
            timeout: Operation timeout
            
        Returns:
            Dict mapping topic name to success status
        """
        admin = self._get_admin()
        topics_config = topics or self.DEFAULT_TOPICS
        
        existing = set(self.list_topics())
        results = {}
        
        # Filter to only non-existing topics
        new_topics = []
        for topic_name, config in topics_config.items():
            if topic_name in existing:
                logger.info("Topic already exists", topic=topic_name)
                results[topic_name] = True
            else:
                new_topic = NewTopic(
                    topic=topic_name,
                    num_partitions=config.get("partitions", 1),
                    replication_factor=config.get("replication_factor", 1),
                )
                new_topics.append(new_topic)
        
        if not new_topics:
            logger.info("All topics already exist")
            return results
        
        # Create new topics
        futures = admin.create_topics(new_topics, operation_timeout=timeout)
        
        for topic, future in futures.items():
            try:
                future.result()
                logger.info("Topic created", topic=topic)
                results[topic] = True
            except KafkaException as e:
                logger.error("Failed to create topic", topic=topic, error=str(e))
                results[topic] = False
        
        return results
    
    def delete_topics(self, topics: List[str], timeout: float = 30.0) -> Dict[str, bool]:
        """
        Delete topics.
        
        Args:
            topics: List of topic names to delete
            timeout: Operation timeout
            
        Returns:
            Dict mapping topic name to success status
        """
        admin = self._get_admin()
        results = {}
        
        futures = admin.delete_topics(topics, operation_timeout=timeout)
        
        for topic, future in futures.items():
            try:
                future.result()
                logger.info("Topic deleted", topic=topic)
                results[topic] = True
            except KafkaException as e:
                logger.error("Failed to delete topic", topic=topic, error=str(e))
                results[topic] = False
        
        return results
    
    def topic_exists(self, topic: str) -> bool:
        """Check if a topic exists."""
        return topic in self.list_topics()


def ensure_topics_exist(bootstrap_servers: Optional[str] = None) -> Dict[str, bool]:
    """
    Ensure all orchestrator topics exist.
    
    Convenience function to create all required topics.
    """
    manager = TopicManager(bootstrap_servers)
    return manager.create_topics()

