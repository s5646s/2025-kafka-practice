import time
import uuid
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
import json

def load_avro_schema_from_file(schema_file):
    with open(schema_file, 'r') as f:
        return f.read()

def main():
    topic = 'user-signups'
    schema_str = load_avro_schema_from_file('avro/user-signup-event.avsc')

    schema_registry_conf = {'url': 'http://localhost:8081'}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    avro_serializer = AvroSerializer(schema_registry_client, schema_str)

    producer_conf = {
        'bootstrap.servers': 'localhost:9092',
        'value.serializer': avro_serializer,
        'acks': 'all' # Delivery semantics
    }

    producer = SerializingProducer(producer_conf)

    print(f"Producing user signup events to topic '{topic}'. Press Ctrl-C to exit.")
    try:
        while True:
            user_id = str(uuid.uuid4())
            email = f'user-{user_id[:6]}@example.com'

            message = {
                'user_id': user_id,
                'email': email,
                'timestamp': int(time.time() * 1000)
            }

            producer.produce(topic=topic, key=user_id, value=message, on_delivery=lambda err, msg: print(f'Delivered message to {msg.topic()} [{msg.partition()}]'))
            producer.poll(0)
            time.sleep(2)
    except KeyboardInterrupt:
        print("Flushing producer and shutting down.")

    producer.flush()

if __name__ == '__main__':
    main()
