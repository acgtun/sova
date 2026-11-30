/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.strimzi.sova.config.Shard;
import io.strimzi.sova.integration.KafkaTestResourceManager;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Starts the real {@link Main} in a child JVM, configured only through environment variables as
 * the operator does, and checks what an operator-deployed pod would expose.
 */
class MainSmokeIT {
    private static final Duration WAIT = Duration.ofSeconds(60);

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static KafkaTestResourceManager kafkaManager;

    @TempDir
    Path tempDir;

    @BeforeAll
    static void startKafka() {
        kafkaManager = new KafkaTestResourceManager();
        kafkaManager.start();
    }

    @AfterAll
    static void stopKafka() {
        if (kafkaManager != null) {
            kafkaManager.stop();
        }
    }

    @Test
    void servesMetricsReportsReadyAndLogsOnlyTheKeysOfTheClientConfiguration() throws Exception {
        int metricsPort = freePort();
        int managementPort = freePort();
        Path log = tempDir.resolve("sova.log");
        // sasl.jaas.config stands in for a credential: Sova must log the key, never the value.
        Process sova = startSova(metricsPort, managementPort,
                Map.of("STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION",
                        "bootstrap.servers=" + kafkaManager.getBootstrapServers() + "\n"
                        + "client.id=sova-smoke-it\nsasl.jaas.config=top-secret-credentials\n"),
                log);
        try {
            awaitStatus(managementPort, "/ready", 200);
            // Readiness no longer waits for a cycle, so wait for the first one explicitly.
            HttpResponse<String> metrics = awaitMetric(metricsPort, "kafka_brokers 1.0");

            assertEquals(200, get(managementPort, "/healthy").statusCode());
            assertEquals(200, metrics.statusCode());
            // The management port must not expose the metrics.
            assertEquals(404, get(managementPort, "/metrics").statusCode());

            String output = Files.readString(log);
            assertTrue(output.contains("client.id") && output.contains("sasl.jaas.config"),
                    "the keys of the client configuration must be logged, was: " + output);
            assertFalse(output.contains("top-secret-credentials"),
                    "the values of the client configuration must never be logged, was: " + output);
        } finally {
            sova.destroy();
            sova.waitFor();
        }
    }

    /**
     * The shard variables must reach both the collector and the registry of the real process: a
     * shard other than 0 reports its own topic and not another shard's, says which shard it is,
     * and exports no broker metrics.
     */
    @Test
    void shardOtherThanZeroReportsItsOwnTopicsAndItsShardButNoBrokerMetrics() throws Exception {
        Shard shard = new Shard(1, 2);
        String own = topicOwnedBy(shard, true);
        String other = topicOwnedBy(shard, false);
        String clientConfig = "bootstrap.servers=" + kafkaManager.getBootstrapServers() + "\n";
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", kafkaManager.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(own, 1, (short) 1), new NewTopic(other, 1, (short) 1))).all().get();
        }
        int metricsPort = freePort();
        Process sova = startSova(metricsPort, freePort(),
                Map.of("STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION", clientConfig,
                        "STRIMZI_SHARD_COUNT", String.valueOf(shard.count()),
                        "STRIMZI_SHARD_INDEX", String.valueOf(shard.index())),
                null);
        try {
            String metrics = awaitMetric(metricsPort, "kafka_topic_partitions{topic=\"" + own + "\"} 1.0").body();

            assertFalse(metrics.contains("topic=\"" + other + "\""),
                    "a topic of another shard must not be exported, was: " + metrics);
            assertTrue(metrics.contains("sova_shard_index 1.0") && metrics.contains("sova_shards 2.0"),
                    "the shard must be exported, was: " + metrics);
            assertFalse(metrics.contains("kafka_broker"),
                    "only shard 0 exports the broker metrics, was: " + metrics);
        } finally {
            sova.destroy();
            sova.waitFor();
        }
    }

    private static String topicOwnedBy(Shard shard, boolean owned) {
        for (int i = 0; i < 1000; i++) {
            if (shard.owns("smoke-shard-topic-" + i) == owned) {
                return "smoke-shard-topic-" + i;
            }
        }
        throw new AssertionError("no topic with owned=" + owned + " for " + shard);
    }

    @Test
    void isLiveAndReadyEvenWhenTheClusterIsUnreachable() throws Exception {
        int metricsPort = freePort();
        int managementPort = freePort();
        // Nothing listens on this port: the first cycle can never succeed.
        Process sova = startSova(metricsPort, managementPort,
                Map.of("STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION",
                        "bootstrap.servers=localhost:" + freePort() + "\n"),
                null);
        try {
            awaitStatus(managementPort, "/healthy", 200);

            assertEquals(200, get(managementPort, "/ready").statusCode(),
                    "readiness is the HTTP server: a failing collection must not block the operator");
        } finally {
            sova.destroy();
            sova.waitFor();
        }
    }

    /**
     * Starts Sova in a child JVM.
     *
     * @param extraEnv additional environment variables for the child, including
     *                 {@code STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION} with {@code bootstrap.servers}
     * @param logFile  where to write the child's output, or {@code null} to inherit this process's
     */
    private static Process startSova(int metricsPort, int managementPort,
                                     Map<String, String> extraEnv, Path logFile) throws IOException {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        ProcessBuilder pb = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"),
                Main.class.getName());
        Map<String, String> env = pb.environment();
        env.put("STRIMZI_METRICS_PORT", String.valueOf(metricsPort));
        env.put("STRIMZI_MANAGEMENT_PORT", String.valueOf(managementPort));
        env.put("STRIMZI_COLLECT_INTERVAL_MS", "1000");
        env.putAll(extraEnv);
        pb.redirectErrorStream(true);
        pb.redirectOutput(logFile == null
                ? ProcessBuilder.Redirect.INHERIT
                : ProcessBuilder.Redirect.to(logFile.toFile()));
        return pb.start();
    }

    private static void awaitStatus(int port, String path, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        int last = -1;
        while (System.nanoTime() < deadline) {
            try {
                last = get(port, path).statusCode();
                if (last == expected) {
                    return;
                }
            } catch (IOException e) {
                // listener not up yet
                last = -1;
            }
            Thread.sleep(250);
        }
        throw new AssertionError("GET " + path + " on port " + port + " did not return " + expected
                + " within " + WAIT + ", last status " + last);
    }

    private static HttpResponse<String> awaitMetric(int port, String expected) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        String last = "";
        while (System.nanoTime() < deadline) {
            try {
                HttpResponse<String> res = get(port, "/metrics");
                last = res.body();
                if (res.statusCode() == 200 && last.contains(expected)) {
                    return res;
                }
            } catch (IOException e) {
                // listener not up yet
                last = "";
            }
            Thread.sleep(250);
        }
        throw new AssertionError("/metrics on port " + port + " did not contain '" + expected
                + "' within " + WAIT + ", last body: " + last);
    }

    private static HttpResponse<String> get(int port, String path) throws IOException, InterruptedException {
        return HTTP.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
