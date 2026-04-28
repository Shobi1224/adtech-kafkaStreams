package com.adtech;

import com.adtech.consumer.PostgresConsumerService;
import com.adtech.consumer.RedisConsumerService;
import com.adtech.producer.AdEventProducer;
import com.adtech.streams.AdAggregationTopology;
import com.adtech.streams.BoundedRocksDBConfig;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

public class Main {

    private static final Logger LOG = LoggerFactory.getLogger(Main.class);

    private static final String BOOTSTRAP_SERVERS =
            stringProperty("kafka.bootstrap", "kafka_bootstrap", "localhost:9092");
    private static final String REDIS_URI =
            stringProperty("redis.uri", "redis_uri", "redis://localhost:6379");
    private static final String POSTGRES_JDBC_URL =
            stringProperty("postgres.jdbc.url", "postgres_jdbc_url", "jdbc:postgresql://localhost:5432/adtech");
    private static final String POSTGRES_USERNAME =
            stringProperty("postgres.username", "postgres_username", "adtech");
    private static final String POSTGRES_PASSWORD =
            stringProperty("postgres.password", "postgres_password", "adtech");
    private static final String STATE_DIR =
            stringProperty("state.dir", "state_dir",
                    System.getProperty("java.io.tmpdir") + "/kafka-streams-adtech");

    private static final String APP_ID         = "adtech-aggregator-v2";
    private static final String REDIS_CONSUMER_GROUP = "adtech-redis-writer-v1";
    private static final String POSTGRES_CONSUMER_GROUP = "adtech-postgres-writer-v1";
    private static final int    PARTITIONS     =
            intProperty("topic.partitions", "topic_partitions", 12);
    private static final int    REPLICATION    = 1;
    private static final int    STREAM_THREADS =
            intProperty("streams.threads", "streams_threads",
                    Math.max(1, Math.min(PARTITIONS, Runtime.getRuntime().availableProcessors())));
    private static final int    PRODUCER_RATE_PER_SEC =
            intProperty("producer.rate.per.sec", "producer_rate_per_sec", 1_000);
    private static final int    PRODUCER_DURATION_SECONDS =
            intProperty("producer.duration.seconds", "producer_duration_seconds", 90);
    private static final boolean CLEAN_STATE_ON_START =
            booleanProperty("state.clean.on.start", "state_clean_on_start", false);

    private static final List<String> SOURCE_TOPICS =
            List.of("ad-bids", "ad-clicks", "ad-wins");


    private static final List<String> SINK_TOPICS =
            List.of("campaign-agg");

    private static final CountDownLatch SHUTDOWN_LATCH = new CountDownLatch(1);

    public static void main(String[] args) throws Exception {
        String mode = (args.length > 0) ? args[0].toLowerCase() : "streams";

        LOG.info("=== AdTech KStream POC === mode={} bootstrap={} redis={} postgres={} stateDir={}",
                mode, BOOTSTRAP_SERVERS, REDIS_URI, POSTGRES_JDBC_URL, STATE_DIR);
        LOG.info("Runtime tuning -- partitions={} streamThreads={} producerRate={} durationSeconds={}",
                PARTITIONS, STREAM_THREADS, PRODUCER_RATE_PER_SEC, PRODUCER_DURATION_SECONDS);

        ensureTopicsExist();

        if ("produce-only".equals(mode)) {
            LOG.info("Producer-only mode starting");
            AdEventProducer.run(
                    BOOTSTRAP_SERVERS,
                    PRODUCER_RATE_PER_SEC,
                    PRODUCER_DURATION_SECONDS
            );
            return;
        }

        cleanStateDir();

        KafkaStreams streams = startStreams();

        RedisConsumerService redisConsumerService =
                new RedisConsumerService(BOOTSTRAP_SERVERS, REDIS_CONSUMER_GROUP, REDIS_URI);
        PostgresConsumerService postgresConsumerService =
                new PostgresConsumerService(
                        BOOTSTRAP_SERVERS,
                        POSTGRES_CONSUMER_GROUP,
                        POSTGRES_JDBC_URL,
                        POSTGRES_USERNAME,
                        POSTGRES_PASSWORD
                );

        Thread redisConsumerThread = new Thread(redisConsumerService::run, "redis-consumer-thread");
        redisConsumerThread.setDaemon(false);
        redisConsumerThread.start();

        Thread postgresConsumerThread = new Thread(postgresConsumerService::run, "postgres-consumer-thread");
        postgresConsumerThread.setDaemon(false);
        postgresConsumerThread.start();

        registerShutdownHook(streams, redisConsumerService, postgresConsumerService);

        if ("produce".equals(mode)) {
            runPhaseOne(streams);
        } else {
            LOG.info("Streams mode running. Press Ctrl+C to stop.");
            SHUTDOWN_LATCH.await();
        }
    }


    private static void cleanStateDir() {
        if (!CLEAN_STATE_ON_START) {
            LOG.info("Skipping state-dir cleanup. Enable with -Dstate.clean.on.start=true");
            return;
        }

        Path stateDir = Paths.get(STATE_DIR);
        if (!Files.exists(stateDir)) return;

        LOG.info("Cleaning state dir: {}", STATE_DIR);
        try {
            Files.walkFileTree(stateDir, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
                        throws IOException {
                    Files.delete(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException exc)
                        throws IOException {
                    if (!dir.equals(stateDir)) Files.delete(dir);
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            LOG.warn("Could not fully clean state dir: {}", e.getMessage());
        }
    }


    private static void runPhaseOne(KafkaStreams streams) throws Exception {
        waitForStreamsRunning(streams, 30);

        LOG.info("Sending test traffic at {} msg/s for {} seconds...",
                PRODUCER_RATE_PER_SEC, PRODUCER_DURATION_SECONDS);
        AdEventProducer.run(
                BOOTSTRAP_SERVERS,
                PRODUCER_RATE_PER_SEC,
                PRODUCER_DURATION_SECONDS
        );

        Thread.sleep(75_000);

        LOG.info("Check Redis:");
        LOG.info("docker exec <redis> redis-cli KEYS \"*\"");

        SHUTDOWN_LATCH.countDown();
    }

  
    private static KafkaStreams startStreams() {

        StreamsBuilder builder = new StreamsBuilder();
        AdAggregationTopology.buildTopology(builder);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APP_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);

      
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
                Serdes.String().getClass());

        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
                Serdes.String().getClass());

        props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG,
                BoundedRocksDBConfig.class.getName());

        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG,
                String.valueOf(STREAM_THREADS));
        props.put(StreamsConfig.STATE_DIR_CONFIG, STATE_DIR);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "1000");
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG,
                String.valueOf(128L * 1024 * 1024));
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        streams.setStateListener((newState, oldState) ->
                {
                    LOG.info("KafkaStreams state: {} -> {}", oldState, newState);
                    if (newState == KafkaStreams.State.ERROR) {
                        LOG.error("KafkaStreams entered ERROR state. Triggering shutdown.");
                        SHUTDOWN_LATCH.countDown();
                    }
                });

        streams.setUncaughtExceptionHandler(ex -> {
            LOG.error("Stream thread crashed", ex);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_APPLICATION;
        });

        streams.start();
        LOG.info("KafkaStreams started");

        return streams;
    }

 
    private static void ensureTopicsExist() {
        Properties props = new Properties();
        props.put("bootstrap.servers", BOOTSTRAP_SERVERS);

        List<NewTopic> topics = new ArrayList<>();

        for (String t : SOURCE_TOPICS) {
            topics.add(new NewTopic(t, PARTITIONS, (short) REPLICATION)
                    .configs(Map.of(
                            TopicConfig.COMPRESSION_TYPE_CONFIG, "lz4",
                            TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1"
                    )));
        }

        for (String t : SINK_TOPICS) {
            topics.add(new NewTopic(t, PARTITIONS, (short) REPLICATION)
                    .configs(Map.of(
                            TopicConfig.COMPRESSION_TYPE_CONFIG, "lz4",
                            TopicConfig.CLEANUP_POLICY_CONFIG, "delete"
                    )));
        }

        try (AdminClient admin = AdminClient.create(props)) {
            Set<String> existing = admin.listTopics().names().get();

            List<NewTopic> toCreate = topics.stream()
                    .filter(t -> !existing.contains(t.name()))
                    .toList();

            if (!toCreate.isEmpty()) {
                admin.createTopics(toCreate).all().get();
                toCreate.forEach(t -> LOG.info("Created topic {}", t.name()));
            }

            Map<String, TopicDescription> topicDescriptions =
                    admin.describeTopics(new ArrayList<>(SOURCE_TOPICS)).allTopicNames().get();
            topicDescriptions.forEach((name, description) ->
                    LOG.info("Topic {} has {} partitions", name, description.partitions().size()));
        } catch (Exception e) {
            LOG.warn("Topic creation issue: {}", e.getMessage());
        }
    }


    private static void registerShutdownHook(KafkaStreams streams,
                                             RedisConsumerService redisConsumerService,
                                             PostgresConsumerService postgresConsumerService) {

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutting down...");
            redisConsumerService.close();
            postgresConsumerService.close();

            streams.close(Duration.ofSeconds(10));
            SHUTDOWN_LATCH.countDown();
        }));
    }

    private static void waitForStreamsRunning(KafkaStreams streams,
                                              int timeoutSeconds) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutSeconds * 1000L;

        while (System.currentTimeMillis() < deadline) {
            if (streams.state() == KafkaStreams.State.RUNNING) {
                LOG.info("Streams RUNNING");
                return;
            }
            Thread.sleep(500);
        }

        LOG.warn("Streams did not reach RUNNING state");
    }

    private static String stringProperty(String primaryKey, String fallbackKey, String defaultValue) {
        String value = System.getProperty(primaryKey);
        if (value == null || value.isBlank()) {
            value = System.getProperty(fallbackKey);
        }
        return (value == null || value.isBlank()) ? defaultValue : value;
    }

    private static int intProperty(String primaryKey, String fallbackKey, int defaultValue) {
        String value = System.getProperty(primaryKey);
        if (value == null || value.isBlank()) {
            value = System.getProperty(fallbackKey);
        }
        return (value == null || value.isBlank()) ? defaultValue : Integer.parseInt(value);
    }

    private static boolean booleanProperty(String primaryKey, String fallbackKey, boolean defaultValue) {
        String value = System.getProperty(primaryKey);
        if (value == null || value.isBlank()) {
            value = System.getProperty(fallbackKey);
        }
        return (value == null || value.isBlank()) ? defaultValue : Boolean.parseBoolean(value);
    }
}
