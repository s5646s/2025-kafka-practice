package com.example.flink;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import com.example.UserSignupEvent;

public class KafkaStreamJobSlidingWindow {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Avro + Confluent Schema Registry 기반 Kafka Source
        KafkaSource<UserSignupEvent> source = KafkaSource.<UserSignupEvent>builder()
                                                         .setBootstrapServers("localhost:9092")
                                                         .setTopics("user-signups")
                                                         .setGroupId("flink-consumer-sliding-avro")
                                                         .setStartingOffsets(OffsetsInitializer.earliest())
                                                         .setValueOnlyDeserializer(
                                                                 ConfluentRegistryAvroDeserializationSchema.forSpecific(
                                                                         UserSignupEvent.class,
                                                                         "http://localhost:8081" // Schema Registry URL
                                                                 )
                                                         )
                                                         .build();

        // Watermark + Timestamp 지정
        DataStream<UserSignupEvent> stream = env.fromSource(
                source,
                WatermarkStrategy
                        .<UserSignupEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5)) // 5초 지연 허용
                        .withTimestampAssigner((SerializableTimestampAssigner<UserSignupEvent>)
                                                       // Avro 필드 대신 Kafka Record Timestamp 사용하려면 recordTimestamp 반환
                                                       (event, recordTimestamp) -> event.getTimestamp().toEpochMilli()),
                "Kafka Avro Source"
        );

        // Sliding Window: 크기 10초, 슬라이드 5초
        stream
                .map(event -> Tuple2.of("all", 1)) // 모든 이벤트를 all 그룹으로
                .returns(TypeInformation.of(new TypeHint<Tuple2<String, Integer>>() {}))
                .keyBy(t -> t.f0)
                .window(SlidingEventTimeWindows.of(Time.seconds(10), Time.seconds(5)))
                .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1))
                .map(tuple -> String.format("Window Key=%s, Count=%d", tuple.f0, tuple.f1))
                .print();

        env.setParallelism(2);
        env.execute("Kafka Stream Job - Sliding EventTime Window (Avro)");
    }
}
