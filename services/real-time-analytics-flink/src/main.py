import time
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, NoBrokersAvailable

def create_topics(bootstrap_servers, topics, retries=5, delay=10):
    """
    Create topics in Kafka if they do not already exist.
    
    :param bootstrap_servers: Kafka bootstrap servers (e.g., "kafka:9092")
    :param topics: A list of tuples (topic_name, num_partitions, replication_factor)
    """
    for attempt in range(retries):
        try:
            admin_client = KafkaAdminClient(bootstrap_servers=bootstrap_servers, client_id='topic_creator')
            break  # Successful connection
        except NoBrokersAvailable as e:
            print(f"Attempt {attempt+1}/{retries}: No brokers available. Retrying in {delay} seconds...", flush=True)
            time.sleep(delay)
    else:
        raise Exception("Could not connect to Kafka brokers after multiple attempts.")
 
    # Prepare new topics list
    new_topics = []
    for topic_name, num_partitions, replication_factor in topics:
        new_topic = NewTopic(name=topic_name, num_partitions=num_partitions, replication_factor=replication_factor)
        new_topics.append(new_topic)
    
    try:
        admin_client.create_topics(new_topics=new_topics, validate_only=False)
        print("Topics created successfully!")
    except TopicAlreadyExistsError:
        print("Some topics already exist, skipping creation for those.")
    except Exception as e:
        print(f"Error creating topics: {e}")
    finally:
        admin_client.close()


def main():
    # Create required topics
    bootstrap_servers = "kafka:9092"
    topics_to_create = [
        ("raw.transit.schedule_adherence", 1, 1),
        ("raw.transit.vehicle_metrics", 1, 1)
    ]
    create_topics(bootstrap_servers, topics_to_create)
    

if __name__ == "__main__":
    main()

