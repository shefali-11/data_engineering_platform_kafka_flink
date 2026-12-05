
package com.dataengineering;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.time.Instant;
import org.apache.flink.api.common.functions.RichMapFunction;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

public class BaserowFlinkJob {

    private static final ObjectMapper mapper = new ObjectMapper();

        public static class CustomerEvent {
        public long baserowRowId;
        public String customerName;
        public String city;
        public String organizationId;
        public String eventTimestamp;
        public long eventTimeMillis;

        public CustomerEvent() {}

        public String getCity() {
            return city;
        }
    }

    public static class ClickHouseWriter
            extends RichMapFunction<CustomerEvent, CustomerEvent> {

        private transient HttpClient client;
        private final ObjectMapper jsonMapper = new ObjectMapper();

        @Override
        public void open(OpenContext context) {
            client = HttpClient.newHttpClient();
        }

        @Override
        public CustomerEvent map(CustomerEvent event) throws Exception {

            String url = System.getenv().getOrDefault(
                    "CLICKHOUSE_URL",
                    "http://clickhouse:8123"
            );

            String row = jsonMapper.writeValueAsString(
                    java.util.Map.of(
                            "baserow_row_id", event.baserowRowId,
                            "customer_name", event.customerName,
                            "city", event.city,
                            "organization_id", event.organizationId,
                            "event_timestamp", event.eventTimestamp
                    )
            );

            String query =
                    "INSERT INTO medallion.baserow_customer_events"
                    + " FORMAT JSONEachRow\n" + row;

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .header("Content-Type", "text/plain")
                    .POST(HttpRequest.BodyPublishers.ofString(query))
                    .build();

            HttpResponse<String> response = client.send(
                    request,
                    HttpResponse.BodyHandlers.ofString()
            );

            if (response.statusCode() < 200 ||
                    response.statusCode() >= 300) {
                throw new RuntimeException(
                        "ClickHouse insert failed: " +
                        response.statusCode() + " " + response.body()
                );
            }

            System.out.println(
                    "CLICKHOUSE INSERTED: " +
                    event.baserowRowId + " | " +
                    event.eventTimestamp
            );

            return event;
        }
    }
    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        env.enableCheckpointing(10000);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("kafka:9092")
                .setTopics("baserow_customer_events")
                .setGroupId("baserow-flink-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> rawEvents = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "Kafka Baserow Source"
        );

        DataStream<CustomerEvent> parsedEvents = rawEvents
                .flatMap(new FlatMapFunction<String, CustomerEvent>() {
                    @Override
                    public void flatMap(
                            String json,
                            Collector<CustomerEvent> out) {

                        try {
                            JsonNode node = mapper.readTree(json);

                            if (node == null ||
                                    !node.hasNonNull("baserow_row_id") ||
                                    !node.hasNonNull("event_timestamp") ||
                                    node.path("event_timestamp").asText().isBlank()) {
                                throw new IllegalArgumentException(
                                        "Required event field missing"
                                );
                            }

                            CustomerEvent event = new CustomerEvent();

                            event.baserowRowId =
                                    node.get("baserow_row_id").asLong();

                            event.customerName =
                                    node.path("customer_name").asText("");

                            event.city =
                                    node.path("city").asText("");

                            event.organizationId =
                                    node.path("organization_id").asText("");

                            event.eventTimestamp =
                                    node.path("event_timestamp").asText();

                            event.eventTimeMillis =
                                    Instant.parse(event.eventTimestamp)
                                            .toEpochMilli();

                            out.collect(event);

                        } catch (Exception error) {
                            System.err.println(
                                    "QUARANTINED INVALID EVENT: " +
                                    error.getMessage() +
                                    " | RAW: " + json
                            );
                        }
                    }
                });

        WatermarkStrategy<CustomerEvent> watermarkStrategy =
                WatermarkStrategy
                        .<CustomerEvent>forBoundedOutOfOrderness(
                                Duration.ofMinutes(5))
                        .withTimestampAssigner(
                                (event, previousTimestamp) ->
                                        event.eventTimeMillis
                        );

        DataStream<CustomerEvent> timestampedEvents =
                parsedEvents.assignTimestampsAndWatermarks(
                        watermarkStrategy
                );

        DataStream<CustomerEvent> deduplicatedEvents =
                timestampedEvents
                        .keyBy(new KeySelector<CustomerEvent, String>() {
                            @Override
                            public String getKey(CustomerEvent event) {
                                return event.baserowRowId + "|" +
                                        event.eventTimestamp;
                            }
                        })
                        .process(new KeyedProcessFunction<String,
                                CustomerEvent, CustomerEvent>() {

                            private transient ValueState<Boolean> seen;

                            @Override
                            public void open(OpenContext openContext) {

                                ValueStateDescriptor<Boolean> descriptor =
                                        new ValueStateDescriptor<>(
                                                "seen-event-identity",
                                                Types.BOOLEAN
                                        );

                                seen = getRuntimeContext()
                                        .getState(descriptor);
                            }

                            @Override
                            public void processElement(
                                    CustomerEvent event,
                                    Context context,
                                    Collector<CustomerEvent> out)
                                    throws Exception {

                                Boolean alreadySeen = seen.value();

                                if (alreadySeen == null || !alreadySeen) {
                                    seen.update(true);
                                    out.collect(event);

                                    System.out.println(
                                            "ACCEPTED EVENT: " +
                                            event.baserowRowId + " | " +
                                            event.eventTimestamp + " | " +
                                            event.customerName + " | " +
                                            event.city
                                    );

                                } else {
                                    System.out.println(
                                            "DUPLICATE EVENT SKIPPED: " +
                                            event.baserowRowId + " | " +
                                            event.eventTimestamp
                                    );
                                }
                            }
                        });

        clickHouseEvents
                        DataStream<CustomerEvent> clickHouseEvents =
                deduplicatedEvents
                .map(new ClickHouseWriter())
                .name("Write Deduplicated Events to ClickHouse");

        clickHouseEvents
                .keyBy(CustomerEvent::getCity)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
                .process(new ProcessWindowFunction<CustomerEvent,
                        String, String,
                        org.apache.flink.streaming.api.windowing.windows.TimeWindow>() {

                    @Override
                    public void process(
                            String city,
                            Context context,
                            Iterable<CustomerEvent> events,
                            Collector<String> out) {

                        int count = 0;

                        for (CustomerEvent event : events) {
                            count++;
                        }

                        String result =
                                "CITY WINDOW: " + city +
                                " | EVENTS: " + count +
                                " | WINDOW START: " +
                                context.window().getStart() +
                                " | WINDOW END: " +
                                context.window().getEnd();

                        out.collect(result);
                    }
                })
                .print();

        env.execute("Baserow Kafka Flink Streaming Job");
    }
}
