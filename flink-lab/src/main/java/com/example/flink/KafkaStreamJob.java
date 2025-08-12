package com.example.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.example.UserSignupEvent;

public class KafkaStreamJob {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Avro + Schema Registry 기반 Kafka Source
        KafkaSource<UserSignupEvent> source = KafkaSource.<UserSignupEvent>builder()
                                                         .setBootstrapServers("localhost:9092")
                                                         .setTopics("user-signups")
                                                         .setGroupId("flink-consumer-avro")
                                                         .setStartingOffsets(OffsetsInitializer.earliest())
                                                         .setValueOnlyDeserializer(
                                                                 ConfluentRegistryAvroDeserializationSchema.forSpecific(
                                                                         UserSignupEvent.class,
                                                                         "http://localhost:8081" // Schema Registry URL
                                                                 )
                                                         )
                                                         .build();

        env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Avro Source")
                .map(event -> String.format(
                        "User: %s, Email: %s, Timestamp: %d",
                        event.getUserId(), event.getEmail(), event.getTimestamp().toEpochMilli()))
                .print();

        env.setParallelism(1);
        env.execute("Kafka Stream Job - Avro");
    }
}
