package com.commitlog;

import static org.assertj.core.api.Assertions.assertThat;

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

    private String url(String path) {
        return "http://localhost:" + port + path;
    }
}
