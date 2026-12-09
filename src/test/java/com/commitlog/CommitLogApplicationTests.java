package com.commitlog;

import static org.assertj.core.api.Assertions.assertThat;

import com.commitlog.client.BrokerClient;
import com.commitlog.server.BrokerRuntime;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.message.Fetch;
import com.commitlog.wire.message.Metadata;
import com.commitlog.wire.message.Produce;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

/**
 * Application smoke test: the context starts with the coordination plane wired, the
 * {@code __consumer_offsets} log lands under {@code target/}, and the Actuator HTTP plane is
 * reachable while the TCP data plane is not involved.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "commitlog.storage.data-dir=target/test-data/application-context")
class CommitLogApplicationTests {

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private BrokerRuntime brokerRuntime;

    @Test
    void contextLoadsWithHealthyActuatorEndpoint() {
        ResponseEntity<String> response =
                restTemplate.getForEntity("http://localhost:" + port + "/actuator/health", String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).contains("\"status\":\"UP\"");
    }

    @Test
    void metricsEndpointIsExposed() {
        ResponseEntity<String> response =
                restTemplate.getForEntity("http://localhost:" + port + "/actuator/metrics", String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).contains("\"names\"");
    }

    @Test
    void prometheusEndpointExposesBrokerPartitionMetrics() {
        ResponseEntity<String> response = restTemplate.getForEntity(
                url("/actuator/prometheus"), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody())
                .contains("commitlog_partition_leo")
                .contains("brokerId");
    }

    @Test
    void adminApiUsesRealCoordinationServices() {
        Map<String, Object> createTopic = Map.of(
                "name", "smoke-orders",
                "partitionCount", 3,
                "replicationFactor", 1);

        ResponseEntity<String> created = restTemplate.postForEntity(
                url("/admin/topics"), createTopic, String.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getBody()).contains("\"name\":\"smoke-orders\"");

        ResponseEntity<String> topic = restTemplate.getForEntity(
                url("/admin/topics/smoke-orders"), String.class);
        assertThat(topic.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(topic.getBody()).contains("\"partitions\"").contains("\"partitionId\":2");

        ResponseEntity<String> cluster = restTemplate.getForEntity(
                url("/admin/cluster"), String.class);
        assertThat(cluster.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(cluster.getBody()).contains("\"localBrokerId\":0");

        ResponseEntity<String> groups = restTemplate.getForEntity(
                url("/admin/groups"), String.class);
        assertThat(groups.getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    /**
     * Proves the HTTP admin path and the binary data plane share the same provisioning logic: a
     * topic created over Spring MVC is immediately routable through the TCP listener.
     */
    @Test
    void adminCreatedTopicIsUsableOverTcpDataPlane() {
        // Unique name keeps the partition log empty even when target/test-data survives a rerun
        // without `mvn clean`.
        String topicName = "tcp-orders-" + System.nanoTime();
        Map<String, Object> createTopic = Map.of(
                "name", topicName,
                "partitionCount", 1,
                "replicationFactor", 1);
        ResponseEntity<String> created = restTemplate.postForEntity(
                url("/admin/topics"), createTopic, String.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        int tcpPort = brokerRuntime.port();
        assertThat(tcpPort).isPositive();

        try (BrokerClient client = new BrokerClient("localhost", tcpPort)) {
            Metadata.Response metadata = client.metadata(List.of(topicName));
            assertThat(metadata.topics()).hasSize(1);
            Metadata.PartitionMetadata partition =
                    metadata.topics().get(0).partitions().get(0);
            assertThat(partition.leaderId()).isZero();
            assertThat(partition.leaderEpoch()).isPositive();

            byte[] key = "k".getBytes(StandardCharsets.UTF_8);
            byte[] value = "v".getBytes(StandardCharsets.UTF_8);
            Produce.Response produced = client.produce(
                    (short) -1,
                    5_000,
                    topicName,
                    0,
                    partition.leaderEpoch(),
                    1L,
                    0,
                    List.of(new Produce.Record(key, value, System.currentTimeMillis())));
            assertThat(produced.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(produced.baseOffset()).isZero();

            Fetch.Response fetched = client.fetch(topicName, 0, 0, 1 << 20);
            assertThat(fetched.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(fetched.records()).hasSize(1);
            assertThat(fetched.records().get(0).offset()).isZero();
            assertThat(new String(fetched.records().get(0).value(), StandardCharsets.UTF_8))
                    .isEqualTo("v");
        }
    }

    private String url(String path) {
        return "http://localhost:" + port + path;
    }
}
