import time
from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.cimpl import KafkaException
import json

def main():
    topic = 'user-signups'

    schema_registry_conf = {'url': 'http://localhost:8081'}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    avro_deserializer = AvroDeserializer(schema_registry_client)

    consumer_conf = {
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'user-signup-consumers',
        'auto.offset.reset': 'earliest',
        'value.deserializer': avro_deserializer
    }

    consumer = DeserializingConsumer(consumer_conf)
    consumer.subscribe([topic])

    print(f"Consuming user signup events from topic '{topic}'. Press Ctrl-C to exit.")
    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())

            message = msg.value()
            if message is not None:
                print(f"Consumed message: key={msg.key().decode('utf-8')}, value={json.dumps(message)}")

    except KeyboardInterrupt:
        print("Closing consumer.")
    finally:
        consumer.close()

if __name__ == '__main__':
    main()
