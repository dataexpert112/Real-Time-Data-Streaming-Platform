from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


def create_topics(bootstrap_servers: str, topic_config: dict) -> list[str]:
    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id="topic-manager",
    )
    names = list(topic_config["topics"].values())
    topics = [
        NewTopic(
            name=name,
            num_partitions=topic_config["partitions"],
            replication_factor=topic_config["replication_factor"],
        )
        for name in names
    ]
    created = []
    try:
        admin.create_topics(topics)
        created = names
    except TopicAlreadyExistsError:
        pass
    admin.close()
    return created
