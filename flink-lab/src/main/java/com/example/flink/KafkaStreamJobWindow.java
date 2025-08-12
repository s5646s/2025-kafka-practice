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
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import com.example.UserSignupEvent;

public class KafkaStreamJobWindow {
    public static void main(String[] args) throws Exception {

        // 1️⃣ Execution Environment 설정
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        // 2️⃣ Kafka Avro Source 설정
        KafkaSource<UserSignupEvent> source = KafkaSource.<UserSignupEvent>builder()
                                                         .setBootstrapServers("localhost:9092")
                                                         .setTopics("user-signups")
                                                         .setGroupId("flink-consumer-window-avro")
                                                         .setStartingOffsets(OffsetsInitializer.earliest())
                                                         .setValueOnlyDeserializer(
                                                                 ConfluentRegistryAvroDeserializationSchema.forSpecific(
                                                                         UserSignupEvent.class,
                                                                         "http://localhost:8081"  // Schema Registry URL
                                                                 )
                                                         )
                                                         .build();

        // 3️⃣ EventTime + Watermark 전략
        DataStream<UserSignupEvent> sourceStream = env.fromSource(
                source,
                WatermarkStrategy
                        .<UserSignupEvent>forBoundedOutOfOrderness(Duration.ofSeconds(10)) // 5초 지연 허용
                        .withTimestampAssigner((SerializableTimestampAssigner<UserSignupEvent>)
                                                       // Avro 필드 대신 Kafka Record Timestamp 사용하려면 recordTimestamp 반환
                                                       (event, recordTimestamp) -> event.getTimestamp().toEpochMilli()),
                "Kafka Avro Source"
        );

        // 4️⃣ 이벤트 집계 처리
        sourceStream
                // DEBUG 출력 (Kafka Record Timestamp)
                .map(event -> {
                    System.out.printf("DEBUG Event: user=%s, kafkaTs=%d%n",
                                      event.getUserId(), System.currentTimeMillis());
                    return Tuple2.of("all", 1);
                })
                .returns(TypeInformation.of(new TypeHint<Tuple2<String, Integer>>() {}))
                // KeyedStream (모든 이벤트를 'all'로 묶음)
                .keyBy(tuple -> tuple.f0)
                // 10초 단위 Tumbling Window
                .window(TumblingEventTimeWindows.of(Time.seconds(10)))
                // 윈도우 내 이벤트 수 집계
                .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1))
                // 결과를 가독성 있게 변환
                .map(result -> String.format("Window Key=%s, Count=%d", result.f0, result.f1))
                .print();

        // 5️⃣ Flink Job 실행
        env.execute("Kafka Stream Job - EventTime Tumbling Window (Avro)");
    }
}
