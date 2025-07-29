import json
from datetime import datetime

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors import FlinkKafkaConsumer, FlinkKafkaProducer


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    consumer_properties = {
        'bootstrap.servers': 'kafka:29092',
        'group.id': 'flink-test'
    }
    consumer = FlinkKafkaConsumer(
        topics='user-signups',
        deserialization_schema=SimpleStringSchema(),
        properties=consumer_properties
    )

    producer_properties = {
        'bootstrap.servers': 'kafka:29092'
    }
    producer = FlinkKafkaProducer(
        topic='user-signups-processed',
        serialization_schema=SimpleStringSchema(),
        producer_config=producer_properties
    )

    def transform(value: str) -> str:
        try:
            data = json.loads(value)
        except json.JSONDecodeError:
            data = {"raw": value}
        data["processed_at"] = datetime.utcnow().isoformat()
        return json.dumps(data)

    env.add_source(consumer).map(transform).add_sink(producer)

    env.execute('Flink Kafka Test')


if __name__ == '__main__':
    main()
