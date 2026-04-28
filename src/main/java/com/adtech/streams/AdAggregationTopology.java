package com.adtech.streams;

import com.adtech.model.AdEvent;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;

import java.time.Duration;

public class AdAggregationTopology {

    private static final boolean EMIT_INTERMEDIATE_RESULTS =
            booleanProperty("streams.emit.intermediate.results", "streams_emit_intermediate_results", false);
    private static final long SUPPRESS_BUFFER_BYTES =
            longProperty("streams.suppress.buffer.bytes", "streams_suppress_buffer_bytes", 64L * 1024 * 1024);

    public static KStream<String, AggregateResult> buildTopology(StreamsBuilder builder) {
        Serde<AdEvent> adEventSerde = JsonSerde.of(AdEvent.class);
        Serde<AggregateResult> aggregateSerde = JsonSerde.of(AggregateResult.class);

        KStream<String, AdEvent> bids = builder.stream(
                "ad-bids",
                Consumed.with(Serdes.String(), adEventSerde)
        );

        KStream<String, AdEvent> clicks = builder.stream(
                "ad-clicks",
                Consumed.with(Serdes.String(), adEventSerde)
        );

        KStream<String, AdEvent> wins = builder.stream(
                "ad-wins",
                Consumed.with(Serdes.String(), adEventSerde)
        );

        KStream<String, AdEvent> mergedStream = bids.merge(clicks).merge(wins);

        KStream<String, AdEvent> rekeyed = mergedStream
                .filter((key, value) -> value != null && value.getCampaignId() != null)
                .selectKey((key, value) -> value.getCampaignId());

        KGroupedStream<String, AdEvent> grouped = rekeyed.groupByKey(
                Grouped.with(Serdes.String(), adEventSerde)
        );

        TimeWindows window = TimeWindows.ofSizeAndGrace(
                Duration.ofMinutes(1),
                Duration.ofSeconds(10)
        );

        KTable<Windowed<String>, AggregateResult> aggregated = grouped
                .windowedBy(window)
                .aggregate(
                        AggregateResult::new,
                        (key, event, agg) -> {
                            switch (event.getEventType()) {
                                case "BID":
                                    agg.incrementBids();
                                    break;
                                case "CLICK":
                                    agg.incrementClicks();
                                    break;
                                case "WIN":
                                    agg.incrementWins();
                                    agg.addRevenue(event.getValue());
                                    break;
                                default:
                                    break;
                            }
                            return agg;
                        },
                        Materialized.with(Serdes.String(), aggregateSerde)
                );

        if (!EMIT_INTERMEDIATE_RESULTS) {
            aggregated = aggregated.suppress(
                    Suppressed.untilWindowCloses(
                            Suppressed.BufferConfig.maxBytes(SUPPRESS_BUFFER_BYTES).shutDownWhenFull()
                    )
            );
        }

        KStream<String, AggregateResult> resultStream = aggregated.toStream()
                .map((windowedKey, value) -> {
                    String campaignId = windowedKey.key();
                    long windowStart = windowedKey.window().start();
                    return KeyValue.pair(campaignId + ":" + windowStart, value);
                });

        resultStream.to("campaign-agg", Produced.with(Serdes.String(), aggregateSerde));
        return resultStream;
    }

    private static boolean booleanProperty(String primaryKey, String fallbackKey, boolean defaultValue) {
        String value = System.getProperty(primaryKey);
        if (value == null || value.isBlank()) {
            value = System.getProperty(fallbackKey);
        }
        return (value == null || value.isBlank()) ? defaultValue : Boolean.parseBoolean(value);
    }

    private static long longProperty(String primaryKey, String fallbackKey, long defaultValue) {
        String value = System.getProperty(primaryKey);
        if (value == null || value.isBlank()) {
            value = System.getProperty(fallbackKey);
        }
        return (value == null || value.isBlank()) ? defaultValue : Long.parseLong(value);
    }
}
