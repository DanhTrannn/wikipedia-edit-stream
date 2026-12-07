package org.wikipedia.stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.connector.clickhouse.sink.ClickHouseAsyncSink;
import org.apache.flink.connector.clickhouse.sink.ClickHouseClientConfig;
import org.apache.flink.connector.clickhouse.convertor.ClickHouseConvertor;
import com.clickhouse.data.ClickHouseFormat;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

public final class KafkaToClickHouseJob {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final DateTimeFormatter CLICKHOUSE_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);

    private KafkaToClickHouseJob() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1 || args[0].isBlank()) {
            throw new IllegalArgumentException("Usage: KafkaToClickHouseJob <topic>");
        }
        String topic = args[0];
        String chUser = requiredEnv("CLICKHOUSE_USER");
        String chPassword = requiredEnv("CLICKHOUSE_PASSWORD");
        String kafkaBootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        String clickHouseUrl = System.getenv().getOrDefault("CLICKHOUSE_URL", "http://clickhouse:8123");

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics(topic)
                .setGroupId("wikipedia-edit-stream-" + topic)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        ClickHouseClientConfig client = new ClickHouseClientConfig(
                clickHouseUrl, chUser, chPassword, "smoke", "flink_events");
        ClickHouseAsyncSink<String> sink = ClickHouseAsyncSink.<String>builder()
                .setElementConverter(new ClickHouseConvertor<>(String.class))
                .setClickHouseClientConfig(client)
                .setClickHouseFormat(ClickHouseFormat.CSV)
                .setMaxBatchSize(1)
                .setMaxInFlightRequests(1)
                .setMaxBufferedRequests(32)
                .setMaxBatchSizeInBytes(4096)
                .setMaxTimeInBufferMS(250)
                .setMaxRecordSizeInBytes(1024)
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<String> rows = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-events")
                .map(KafkaToClickHouseJob::toClickHouseCsv)
                .returns(String.class);
        rows.sinkTo(sink).name("clickhouse-flink-events").setParallelism(1);
        env.execute("wikipedia-edit-stream-m0-" + topic);
    }

    private static String toClickHouseCsv(String json) {
        try {
            JsonNode event = JSON.readTree(json);
            String eventId = requiredText(event, "event_id");
            String timestamp = requiredText(event, "event_time");
            Instant instant = Instant.parse(timestamp).truncatedTo(ChronoUnit.MILLIS);
            if (!eventId.matches("[A-Za-z0-9_-]{1,128}")) {
                throw new IllegalArgumentException("event_id must be 1-128 safe ASCII characters");
            }
            if (!"viwiki".equals(requiredText(event, "wiki"))
                    || !event.path("namespace").isIntegralNumber()
                    || event.path("namespace").intValue() != 0
                    || !"edit".equals(requiredText(event, "type"))) {
                throw new IllegalArgumentException("event is outside the M0 smoke scope");
            }
            return eventId + "," + CLICKHOUSE_UTC.format(instant);
        } catch (Exception e) {
            throw new IllegalArgumentException("Invalid M0 Kafka event");
        }
    }

    private static String requiredText(JsonNode event, String field) {
        JsonNode value = event.get(field);
        if (value == null || !value.isTextual() || value.asText().isBlank()) {
            throw new IllegalArgumentException("Missing or invalid " + field);
        }
        return value.asText();
    }

    private static String requiredEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing required environment variable " + name);
        }
        return value;
    }
}
