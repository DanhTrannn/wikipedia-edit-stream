package org.wikipedia.stream;

import com.clickhouse.data.ClickHouseFormat;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonParser;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.connector.clickhouse.convertor.ClickHouseConvertor;
import org.apache.flink.connector.clickhouse.sink.ClickHouseAsyncSink;
import org.apache.flink.connector.clickhouse.sink.ClickHouseClientConfig;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.io.IOException;
import java.time.DateTimeException;

public final class WikipediaEditM1Job {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final DateTimeFormatter UTC = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
            .withZone(ZoneOffset.UTC);
    private static final OutputTag<Event> LATE = new OutputTag<Event>("late-events") {};

    static { JSON.enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION); }

    private WikipediaEditM1Job() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1 || args[0].isBlank()) throw new IllegalArgumentException("Usage: WikipediaEditM1Job <topic>");
        String topic = args[0];
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
                .setTopics(topic).setGroupId("wikipedia-edit-stream-m1-" + topic)
                .setStartingOffsets(OffsetsInitializer.earliest()).setValueOnlyDeserializer(new SimpleStringSchema()).build();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        SingleOutputStreamOperator<Event> parsed = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-events")
                .process(new ParseEvents()).name("parse-events");
        SingleOutputStreamOperator<Event> matching = parsed.process(new ScopeFilter()).name("scope-filter");
        SingleOutputStreamOperator<Event> unique = matching
                .keyBy(event -> event.eventId).process(new Deduplicate()).name("deduplicate-events");
        SingleOutputStreamOperator<Event> timed = unique.assignTimestampsAndWatermarks(
                WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(30)).withTimestampAssigner((e, ts) -> e.eventTimeMs));
        timed.map(Event::detailCsv).returns(String.class).sinkTo(sink("wiki_events"))
                .name("clickhouse-wiki-events").setParallelism(1);
        SingleOutputStreamOperator<Metric> metrics = timed.keyBy(e -> e.wiki)
                .window(TumblingEventTimeWindows.of(org.apache.flink.streaming.api.windowing.time.Time.minutes(1)))
                .allowedLateness(org.apache.flink.streaming.api.windowing.time.Time.seconds(0))
                .sideOutputLateData(LATE).aggregate(new CountEdits(), new AttachWindow()).name("finalized-minute-kpi");
        metrics.map(Metric::csv).returns(String.class).sinkTo(sink("wiki_metrics_1m"))
                .name("clickhouse-wiki-metrics").setParallelism(1);
        metrics.getSideOutput(LATE).process(new CountLate()).name("late-event-counter")
                .addSink(new DiscardingSink<>()).name("discard-counted-late-events");
        env.execute("wikipedia-edit-stream-m1-" + topic);
    }

    private static ClickHouseAsyncSink<String> sink(String table) {
        ClickHouseClientConfig client = new ClickHouseClientConfig(
                System.getenv().getOrDefault("CLICKHOUSE_URL", "http://clickhouse:8123"), requiredEnv("CLICKHOUSE_USER"),
                requiredEnv("CLICKHOUSE_PASSWORD"), "smoke", table);
        return ClickHouseAsyncSink.<String>builder().setElementConverter(new ClickHouseConvertor<>(String.class))
                .setClickHouseClientConfig(client).setClickHouseFormat(ClickHouseFormat.CSV)
                .setMaxBatchSize(1).setMaxInFlightRequests(1).setMaxBufferedRequests(32)
                .setMaxBatchSizeInBytes(4096).setMaxTimeInBufferMS(250).setMaxRecordSizeInBytes(1024).build();
    }

    private static final class ParseEvents extends ProcessFunction<String, Event> {
        private transient Counter invalid;
        @Override public void open(org.apache.flink.configuration.Configuration c) {
            invalid = getRuntimeContext().getMetricGroup().counter("invalid_events");
        }
        @Override public void processElement(String raw, Context ctx, Collector<Event> out) {
            Event event;
            try (JsonParser parser = JSON.getFactory().createParser(raw)) {
                JsonNode n = JSON.readTree(parser);
                if (parser.nextToken() != null) throw new IllegalArgumentException();
                if (n == null || !n.isObject() || n.size() != 5) throw new IllegalArgumentException();
                JsonNode id = n.get("event_id"), time = n.get("event_time"), wiki = n.get("wiki"), ns = n.get("namespace"), type = n.get("type");
                if (id == null || time == null || wiki == null || ns == null || type == null
                        || !id.isTextual() || !id.asText().matches("[A-Za-z0-9_-]{1,128}") || !time.isTextual()
                        || !wiki.isTextual() || wiki.asText().isBlank() || !ns.isIntegralNumber()
                        || !ns.canConvertToInt() || !type.isTextual() || type.asText().isBlank()) throw new IllegalArgumentException();
                event = new Event(id.asText(), Instant.parse(time.asText()).toEpochMilli(), wiki.asText(), ns.intValue(), type.asText());
            } catch (IOException | IllegalArgumentException | DateTimeException | ArithmeticException ignored) { invalid.inc(); return; }
            out.collect(event);
        }
    }

    private static final class Deduplicate extends KeyedProcessFunction<String, Event, Event> {
        private transient ValueState<Boolean> seen;
        private transient Counter duplicates;
        @Override public void open(org.apache.flink.configuration.Configuration c) {
            StateTtlConfig ttl = StateTtlConfig.newBuilder(Time.hours(24)).setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired).build();
            ValueStateDescriptor<Boolean> descriptor = new ValueStateDescriptor<>("seen-event-id", Boolean.class);
            descriptor.enableTimeToLive(ttl);
            seen = getRuntimeContext().getState(descriptor);
            duplicates = getRuntimeContext().getMetricGroup().counter("duplicate_events");
        }
        @Override public void processElement(Event event, Context ctx, Collector<Event> out) throws Exception {
            if (Boolean.TRUE.equals(seen.value())) duplicates.inc();
            else { seen.update(true); out.collect(event); }
        }
    }

    private static final class ScopeFilter extends ProcessFunction<Event, Event> {
        private transient Counter filtered;
        @Override public void open(org.apache.flink.configuration.Configuration c) {
            filtered = getRuntimeContext().getMetricGroup().counter("filtered_events");
        }
        @Override public void processElement(Event event, Context ctx, Collector<Event> out) {
            if (event.wiki.equals("viwiki") && event.namespace == 0 && event.type.equals("edit")) out.collect(event);
            else filtered.inc();
        }
    }

    private static final class CountEdits implements AggregateFunction<Event, Long, Long> {
        @Override public Long createAccumulator() { return 0L; }
        @Override public Long add(Event e, Long acc) { return acc + 1; }
        @Override public Long getResult(Long count) { return count; }
        @Override public Long merge(Long a, Long b) { return a + b; }
    }

    private static final class AttachWindow extends ProcessWindowFunction<Long, Metric, String, TimeWindow> {
        @Override public void process(String wiki, Context context, Iterable<Long> counts, Collector<Metric> out) {
            out.collect(new Metric(wiki, context.window().getStart(), counts.iterator().next()));
        }
    }

    private static final class CountLate extends ProcessFunction<Event, Event> {
        private transient Counter late;
        @Override public void open(org.apache.flink.configuration.Configuration c) {
            late = getRuntimeContext().getMetricGroup().counter("late_events");
        }
        @Override public void processElement(Event event, Context ctx, Collector<Event> out) { late.inc(); }
    }

    public static final class Event {
        public String eventId, wiki, type;
        public long eventTimeMs;
        public int namespace;
        public Event() {}
        Event(String id, long timeMs, String wiki, int ns, String type) {
            this.eventId=id; this.eventTimeMs=timeMs; this.wiki=wiki; this.namespace=ns; this.type=type;
        }
        String detailCsv() { return eventId + "," + UTC.format(Instant.ofEpochMilli(eventTimeMs)) + "," + wiki + "," + namespace + "," + type; }
    }

    public static final class Metric {
        public String wiki;
        public long windowStart;
        public long editCount;
        public Metric() {}
        Metric(String wiki, long start, long count) { this.wiki=wiki; this.windowStart=start; this.editCount=count; }
        String csv() { return wiki + "," + UTC.format(Instant.ofEpochMilli(windowStart)) + "," + editCount; }
    }

    private static String requiredEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing required environment variable " + name);
        return value;
    }
}
