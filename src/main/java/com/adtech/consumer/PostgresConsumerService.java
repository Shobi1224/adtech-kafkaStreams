package com.adtech.consumer;

import com.adtech.streams.AggregateResult;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

public class PostgresConsumerService implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(PostgresConsumerService.class);

    private static final List<String> SINK_TOPICS = List.of("campaign-agg");
    private static final long POLL_TIMEOUT_MS = 500;
    private static final int MAX_POLL_RECORDS =
            intProperty("postgres.consumer.max.poll.records", "postgres_consumer_max_poll_records", 1_000);

    private static final String CREATE_TABLE_SQL = """
            CREATE TABLE IF NOT EXISTS campaign_aggregates (
                campaign_id VARCHAR(64) NOT NULL,
                window_start BIGINT NOT NULL,
                bids BIGINT NOT NULL,
                clicks BIGINT NOT NULL,
                wins BIGINT NOT NULL,
                revenue DOUBLE PRECISION NOT NULL,
                updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (campaign_id, window_start)
            )
            """;
    private static final String CREATE_UPDATED_AT_INDEX_SQL = """
            CREATE INDEX IF NOT EXISTS idx_campaign_aggregates_updated_at
            ON campaign_aggregates (updated_at DESC)
            """;

    private static final String UPSERT_SQL = """
            INSERT INTO campaign_aggregates
            (campaign_id, window_start, bids, clicks, wins, revenue, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT (campaign_id, window_start)
            DO UPDATE SET
                bids = EXCLUDED.bids,
                clicks = EXCLUDED.clicks,
                wins = EXCLUDED.wins,
                revenue = EXCLUDED.revenue,
                updated_at = CURRENT_TIMESTAMP
            """;

    private final KafkaConsumer<String, AggregateResult> consumer;
    private final Connection connection;
    private final PreparedStatement upsertStatement;

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final CountDownLatch stopped = new CountDownLatch(1);

    private long totalProcessed = 0;
    private long totalErrors = 0;
    private long lastLogMs = System.currentTimeMillis();

    public PostgresConsumerService(String bootstrapServers,
                                   String consumerGroupId,
                                   String jdbcUrl,
                                   String username,
                                   String password) throws SQLException {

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

        this.connection = DriverManager.getConnection(jdbcUrl, username, password);
        this.connection.setAutoCommit(false);
        ensureTableExists(connection);
        this.upsertStatement = connection.prepareStatement(UPSERT_SQL);

        LOG.info("PostgresConsumerService ready -- group={} topics={} jdbcUrl={}",
                consumerGroupId, SINK_TOPICS, jdbcUrl);
    }

    public void run() {
        LOG.info("Postgres consumer poll loop started");
        try {
            while (running.get()) {
                ConsumerRecords<String, AggregateResult> records =
                        consumer.poll(Duration.ofMillis(POLL_TIMEOUT_MS));
                if (records.isEmpty()) {
                    continue;
                }

                processBatch(records);
                logMetricsPeriodically();
            }
        } catch (WakeupException e) {
            if (running.get()) {
                LOG.error("Unexpected WakeupException", e);
            }
        } catch (Exception e) {
            LOG.error("Postgres consumer loop fatal error", e);
        } finally {
            consumer.close();
            closeJdbcResources();
            stopped.countDown();
            LOG.info("Postgres consumer exited -- processed={} errors={}", totalProcessed, totalErrors);
        }
    }

    private void processBatch(ConsumerRecords<String, AggregateResult> records) throws SQLException {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        int validRecords = 0;

        try {
            for (ConsumerRecord<String, AggregateResult> record : records) {
                AggregateResult agg = record.value();
                if (agg == null || record.key() == null) {
                    continue;
                }

                ParsedKey parsedKey = parseKey(record.key());

                upsertStatement.setString(1, parsedKey.campaignId());
                upsertStatement.setLong(2, parsedKey.windowStart());
                upsertStatement.setLong(3, agg.getBids());
                upsertStatement.setLong(4, agg.getClicks());
                upsertStatement.setLong(5, agg.getWins());
                upsertStatement.setDouble(6, agg.getRevenue());
                upsertStatement.addBatch();
                validRecords++;

                offsets.put(
                        new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(record.offset() + 1)
                );
            }

            if (validRecords == 0) {
                return;
            }

            upsertStatement.executeBatch();
            connection.commit();
            consumer.commitSync(offsets);
            totalProcessed += validRecords;
        } catch (Exception e) {
            connection.rollback();
            totalErrors += Math.max(validRecords, records.count());
            throw e;
        }
    }

    private static void ensureTableExists(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(CREATE_TABLE_SQL);
            statement.execute(CREATE_UPDATED_AT_INDEX_SQL);
            connection.commit();
        }
    }

    private static ParsedKey parseKey(String key) {
        int idx = key.lastIndexOf(':');
        if (idx <= 0 || idx == key.length() - 1) {
            throw new IllegalArgumentException("Unexpected aggregate key format: " + key);
        }

        String campaignId = key.substring(0, idx);
        long windowStart = Long.parseLong(key.substring(idx + 1));
        return new ParsedKey(campaignId, windowStart);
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
        try {
            awaitStop();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void closeJdbcResources() {
        try {
            upsertStatement.close();
        } catch (Exception e) {
            LOG.warn("Error closing Postgres statement: {}", e.getMessage());
        }

        try {
            connection.close();
        } catch (Exception e) {
            LOG.warn("Error closing Postgres connection: {}", e.getMessage());
        }
    }

    private void logMetricsPeriodically() {
        long now = System.currentTimeMillis();
        if (now - lastLogMs >= 10_000) {
            LOG.info("Postgres processed={} errors={} maxPollRecords={}",
                    totalProcessed, totalErrors, MAX_POLL_RECORDS);
            lastLogMs = now;
        }
    }

    private record ParsedKey(String campaignId, long windowStart) {}

    private static int intProperty(String primaryKey, String fallbackKey, int defaultValue) {
        String value = System.getProperty(primaryKey);
        if (value == null || value.isBlank()) {
            value = System.getProperty(fallbackKey);
        }
        return (value == null || value.isBlank()) ? defaultValue : Integer.parseInt(value);
    }
}
