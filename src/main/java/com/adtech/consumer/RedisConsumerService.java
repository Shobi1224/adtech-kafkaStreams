package com.adtech.consumer;

import com.adtech.streams.AggregateResult;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Consumes aggregated campaign results and writes them to Redis.
 *
 * New model:
 *   Key   = campaignId:windowStart
 *   Value = {bids, clicks, wins, revenue}
 */
public class RedisConsumerService implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(RedisConsumerService.class);

    private static final int REDIS_TTL_SECONDS = 86_400;
    private static final long POLL_TIMEOUT_MS = 500;
    private static final int MAX_POLL_RECORDS =
            intProperty("redis.consumer.max.poll.records", "redis_consumer_max_poll_records", 1_000);

   
    private static final List<String> SINK_TOPICS = List.of("campaign-agg");

    private final KafkaConsumer<String, AggregateResult> consumer;
    private final RedisAsyncCommands<String, String> redis;
    private final StatefulRedisConnection<String, String> redisConn;
    private final RedisClient redisClient;

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final CountDownLatch stopped = new CountDownLatch(1);

    private long totalProcessed = 0;
    private long totalErrors = 0;
    private long lastLogMs = System.currentTimeMillis();

    public RedisConsumerService(String bootstrapServers,
                                String consumerGroupId,
                                String redisUri) {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                AggregateResultDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(MAX_POLL_RECORDS));

        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(SINK_TOPICS);

        this.redisClient = RedisClient.create(redisUri);
        this.redisConn = redisClient.connect();
        this.redis = redisConn.async();

        LOG.info("RedisConsumerService ready -- group={} topics={} redis={}",
                consumerGroupId, SINK_TOPICS, redisUri);
    }

    public void run() {
        LOG.info("Consumer poll loop started");
        try {
            while (running.get()) {
                ConsumerRecords<String, AggregateResult> records =
                        consumer.poll(Duration.ofMillis(POLL_TIMEOUT_MS));
                if (records.isEmpty()) continue;

                processBatch(records);
                logMetricsPeriodically();
            }
        } catch (WakeupException e) {
            if (running.get()) {
                LOG.error("Unexpected WakeupException", e);
            }
        } catch (Exception e) {
            LOG.error("Consumer loop fatal error", e);
        } finally {
            consumer.close();
            stopped.countDown();
            LOG.info("Consumer exited -- processed={} errors={}", totalProcessed, totalErrors);
        }
    }

    private void processBatch(ConsumerRecords<String, AggregateResult> records) {

        List<PendingWrite> pending = new ArrayList<>(records.count());
        int validRecords = 0;

        for (ConsumerRecord<String, AggregateResult> record : records) {

            AggregateResult agg = record.value();
            if (agg == null) continue;

           
            String key = record.key();

            Map<String, String> fields = buildRedisFields(agg);

            RedisFuture<?> future = redis.hset(key, fields);
            RedisFuture<Boolean> expiryFuture = redis.expire(key, REDIS_TTL_SECONDS);

            pending.add(new PendingWrite(record, key, future, expiryFuture));
            validRecords++;
        }

        if (validRecords == 0) {
            return;
        }

        for (PendingWrite pw : pending) {
            try {
                pw.future.get();
                pw.expiryFuture.get();
                totalProcessed++;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                totalErrors++;
            } catch (ExecutionException e) {
                totalErrors++;
                LOG.error("Redis write failed key={}", pw.redisKey, e);
            }
        }

        // Commit offsets
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (ConsumerRecord<String, AggregateResult> record : records) {
            offsets.put(
                    new TopicPartition(record.topic(), record.partition()),
                    new OffsetAndMetadata(record.offset() + 1)
            );
        }
        consumer.commitSync(offsets);
    }

 
    private static Map<String, String> buildRedisFields(AggregateResult agg) {
        Map<String, String> fields = new LinkedHashMap<>();

        fields.put("bids", String.valueOf(agg.getBids()));
        fields.put("clicks", String.valueOf(agg.getClicks()));
        fields.put("wins", String.valueOf(agg.getWins()));
        fields.put("revenue", String.valueOf(agg.getRevenue()));

        return fields;
    }

    public void stop() {
        running.set(false);
        consumer.wakeup();
    }

    public void awaitStop() throws InterruptedException {
        stopped.await();
    }

    @Override
    public void close() {
        stop();
        try { awaitStop(); } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        redisConn.close();
        redisClient.shutdown();
    }

    private void logMetricsPeriodically() {
        long now = System.currentTimeMillis();
        if (now - lastLogMs >= 10_000) {
            LOG.info("Processed={} Errors={} maxPollRecords={}",
                    totalProcessed, totalErrors, MAX_POLL_RECORDS);
            lastLogMs = now;
        }
    }

    private record PendingWrite(
            ConsumerRecord<String, AggregateResult> record,
            String redisKey,
            RedisFuture<?> future,
            RedisFuture<Boolean> expiryFuture) {}

    private static int intProperty(String primaryKey, String fallbackKey, int defaultValue) {
        String value = System.getProperty(primaryKey);
        if (value == null || value.isBlank()) {
            value = System.getProperty(fallbackKey);
        }
        return (value == null || value.isBlank()) ? defaultValue : Integer.parseInt(value);
    }
}
