package com.adtech.producer;

import com.adtech.model.AdEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Phase 1 -- Custom producer for logic validation.
 *
 * Sends realistic bid/click/win events across 20 campaigns at a configurable
 * rate.  Run this before kafka-producer-perf-test to confirm:
 *
 *   1. Events reach the correct source topics
 *   2. KStream correctly keys by campaignId (same campaign -> same partition)
 *   3. Windows close and AggregateResult records appear in the sink topics
 *   4. Consumer service picks them up and writes them to Redis
 *   5. Redis HSET structure is correct (verify with redis-cli HGETALL)
 *
 * -- Producer throughput tuning ---------------------------------------------
 *   linger.ms=5         batch events for 5 ms -- reduces network round-trips
 *   batch.size=65536    64 KB per batch (Kafka default 16 KB)
 *   compression=lz4     ~4x size reduction on JSON; lower broker I/O
 *   acks=1              leader ack only -- acceptable POC tradeoff
 *   buffer.memory=64MB  producer-side ring buffer before backpressure
 *
 * -- Rate control -----------------------------------------------------------
 * Thread.sleep() has millisecond resolution -- far too coarse at 10k msg/s
 * (100 s between events).  We busy-spin on System.nanoTime() instead, which
 * gives ~1 s resolution on modern JVMs.
 */
public class AdEventProducer {

    private static final Logger LOG = LoggerFactory.getLogger(AdEventProducer.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Random RNG = new Random();

    private static final int CAMPAIGN_COUNT =
            intProperty("producer.campaign.count", "producer_campaign_count", 1_000);
    private static final List<String> CAMPAIGNS = IntStream.rangeClosed(1, CAMPAIGN_COUNT)
            .mapToObj(i -> String.format("campaign-%03d", i))
            .toList();

    // Index 0=BID, 1=CLICK, 2=WIN maps to topics[] and eventTypes[]
    private static final String[] TOPICS       = {"ad-bids",  "ad-clicks", "ad-wins"};
    private static final String[] EVENT_TYPES  = {"BID",      "CLICK",     "WIN"};

    private static final double MIN_PRICE = 0.01;  // USD
    private static final double MAX_PRICE = 5.00;  // USD

    /**
     * Runs the producer synchronously.  Blocks until durationSeconds have elapsed.
     *
     * @param bootstrapServers  Kafka bootstrap e.g. "localhost:9092"
     * @param targetRatePerSec  target message/s across all three topics combined
     * @param durationSeconds   how long to run
     */
    public static void run(String bootstrapServers,
                           int    targetRatePerSec,
                           int    durationSeconds) throws Exception {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,      bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.LINGER_MS_CONFIG,              "5");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG,             "65536");
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG,       "lz4");
        props.put(ProducerConfig.ACKS_CONFIG,                   "1");
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG,          String.valueOf(64L * 1024 * 1024));
        // Retry on transient leader-election errors
        props.put(ProducerConfig.RETRIES_CONFIG,                "3");
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG,       "100");

        AtomicLong sent    = new AtomicLong(0);
        AtomicLong errors  = new AtomicLong(0);
        long startMs       = System.currentTimeMillis();
        long deadlineMs    = startMs + ((long) durationSeconds * 1_000);
        long nextLogMs     = startMs + 5_000;

        LOG.info("Custom producer starting -- target={} msg/s  duration={} s  campaigns={}",
                targetRatePerSec, durationSeconds, CAMPAIGNS.size());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {

            // Inter-message interval in nanoseconds
            long intervalNs = 1_000_000_000L / targetRatePerSec;
            long nextNs     = System.nanoTime();

            while (System.currentTimeMillis() < deadlineMs) {

                // Busy-spin until it's time for the next message
                while (System.nanoTime() < nextNs) { /* spin */ }
                nextNs += intervalNs;

                // Randomly pick a campaign and an event type
                int    typeIdx   = RNG.nextInt(3);
                String campaign  = CAMPAIGNS.get(RNG.nextInt(CAMPAIGNS.size()));
                String eventType = EVENT_TYPES[typeIdx];
                String topic     = TOPICS[typeIdx];

                // CLICK events carry no monetary value
                double value = (typeIdx == 1) ? 0.0
                        : MIN_PRICE + (MAX_PRICE - MIN_PRICE) * RNG.nextDouble();

                AdEvent event = new AdEvent(eventType, campaign, value, System.currentTimeMillis());
                String  json  = MAPPER.writeValueAsString(event);

                // Key = campaignId -> same campaign always hashes to same partition
                producer.send(
                    new ProducerRecord<>(topic, campaign, json),
                    (meta, ex) -> {
                        if (ex != null) {
                            errors.incrementAndGet();
                            LOG.warn("Send error: {}", ex.getMessage());
                        } else {
                            sent.incrementAndGet();
                        }
                    });

                long now = System.currentTimeMillis();
                if (now >= nextLogMs) {
                    double elapsedSeconds = Math.max(1.0, (now - startMs) / 1_000.0);
                    LOG.info("Producer progress -- sent={} errors={} avgRate={} msg/s",
                            sent.get(),
                            errors.get(),
                            String.format("%.1f", sent.get() / elapsedSeconds));
                    nextLogMs = now + 5_000;
                }
            }

            // Flush any buffered records before closing
            producer.flush();
        }

        long   elapsed   = System.currentTimeMillis() - startMs;
        double actualRate = sent.get() / (elapsed / 1_000.0);

        LOG.info("=== Producer finished ===");
        LOG.info("  Sent     : {}", sent.get());
        LOG.info("  Errors   : {}", errors.get());
        LOG.info("  Elapsed  : {} ms", elapsed);
        LOG.info("  Rate     : {} msg/s", String.format("%.1f", actualRate));
    }

    private static int intProperty(String primaryKey, String fallbackKey, int defaultValue) {
        String value = System.getProperty(primaryKey);
        if (value == null || value.isBlank()) {
            value = System.getProperty(fallbackKey);
        }
        return (value == null || value.isBlank()) ? defaultValue : Integer.parseInt(value);
    }
}
