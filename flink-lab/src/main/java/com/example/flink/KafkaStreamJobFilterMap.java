package com.example.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.example.UserSignupEvent;

public class KafkaStreamJobFilterMap {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Avro + Confluent Schema Registry 기반 Kafka Source
        KafkaSource<UserSignupEvent> source = KafkaSource.<UserSignupEvent>builder()
                                                         .setBootstrapServers("localhost:9092")
                                                         .setTopics("user-signups")
                                                         .setGroupId("flink-consumer-filter-map-avro")
                                                         .setStartingOffsets(OffsetsInitializer.earliest())
                                                         .setValueOnlyDeserializer(
                                                                 ConfluentRegistryAvroDeserializationSchema.forSpecific(
                                                                         UserSignupEvent.class,
                                                                         "http://localhost:8081" // Schema Registry URL
                                                                 )
                                                         )
                                                         .build();

        DataStream<UserSignupEvent> stream = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Avro Source");

        // 1) gmail.com 이메일만 필터링
        // 2) 대문자로 변환해서 출력
        stream.filter(event -> event.getEmail().contains("example.com"))
              .map(event -> String.format(
                      "USER: %s, EMAIL: %s, TIMESTAMP: %d",
                      event.getUserId().toUpperCase(),
                      event.getEmail().toUpperCase(),
                      event.getTimestamp()
              ))
              .print();

        env.setParallelism(2);
        env.execute("Kafka Stream Job - Filter & Map (Avro)");
    }
}
