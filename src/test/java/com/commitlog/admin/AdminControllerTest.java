package com.commitlog.admin;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.commitlog.cluster.TopicProvisioner;
import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.coordination.CommittedOffset;
import com.commitlog.coordination.CoordinationException;
import com.commitlog.coordination.GroupCoordinator;
import com.commitlog.coordination.GroupSnapshot;
import com.commitlog.coordination.GroupState;
import com.commitlog.coordination.OffsetManager;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

/** HTTP contract for the thin admin API, including error-status mapping. */
@WebMvcTest(AdminController.class)
@Import(AdminExceptionHandler.class)
class AdminControllerTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private ClusterMetadata metadata;

    @MockitoBean
    private TopicProvisioner provisioner;

    @MockitoBean
    private GroupCoordinator coordinator;

    @MockitoBean
    private OffsetManager offsets;

    @Test
    void createsTopicAndReturnsCreatedMetadata() throws Exception {
        ClusterMetadata.TopicMetadata topic = topicMetadata("orders", 3);
        when(provisioner.createTopic("orders", 3, 2)).thenReturn(topic);

        mvc.perform(post("/admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"orders\",\"partitionCount\":3,\"replicationFactor\":2}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("orders"))
                .andExpect(jsonPath("$.partitions.length()").value(3))
                .andExpect(jsonPath("$.partitions[0].leaderId").value(0));
    }

    @Test
    void missingTopicNameReturnsBadRequest() throws Exception {
        mvc.perform(post("/admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"partitionCount\":1,\"replicationFactor\":1}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("Topic name must be set"));
    }

    @Test
    void duplicateTopicReturnsConflict() throws Exception {
        when(provisioner.createTopic(eq("orders"), anyInt(), anyInt()))
                .thenThrow(new CoordinationException.TopicAlreadyExists("orders"));

        mvc.perform(post("/admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"orders\",\"partitionCount\":1,\"replicationFactor\":1}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message").value("Topic already exists: orders"));
    }

    @Test
    void invalidTopicArgumentsReturnBadRequest() throws Exception {
        when(provisioner.createTopic(eq("orders"), anyInt(), anyInt()))
                .thenThrow(new IllegalArgumentException("partitionCount must be > 0"));

        mvc.perform(post("/admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"orders\",\"partitionCount\":0,\"replicationFactor\":1}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("partitionCount must be > 0"));
    }

    @Test
    void unknownTopicReturnsNotFound() throws Exception {
        when(metadata.topic("missing")).thenReturn(Optional.empty());

        mvc.perform(get("/admin/topics/missing"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.message").value("Unknown topic: missing"));
    }

    @Test
    void clusterViewExposesBrokersAndController() throws Exception {
        when(metadata.localBrokerId()).thenReturn(1);
        when(metadata.controllerId()).thenReturn(0);
        when(metadata.sortedBrokerIds()).thenReturn(List.of(0, 1, 2));

        mvc.perform(get("/admin/cluster"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.localBrokerId").value(1))
                .andExpect(jsonPath("$.controllerId").value(0))
                .andExpect(jsonPath("$.brokerIds.length()").value(3));
    }

    @Test
    void groupsAndOffsetsAreInspectable() throws Exception {
        GroupSnapshot snapshot = new GroupSnapshot(
                "orders-group",
                GroupState.STABLE,
                3,
                List.of(new GroupSnapshot.MemberSnapshot(
                        "member-1",
                        List.of("orders"),
                        List.of(new GroupSnapshot.Assignment("orders", List.of(0, 1))))));
        when(coordinator.groupSnapshots()).thenReturn(List.of(snapshot));
        when(coordinator.groupSnapshot("orders-group")).thenReturn(Optional.of(snapshot));
        when(offsets.offsetsFor("orders-group")).thenReturn(List.of(
                new CommittedOffset("orders-group", "orders", 1, 42L, 3, 1_000L)));

        mvc.perform(get("/admin/groups"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].groupId").value("orders-group"))
                .andExpect(jsonPath("$[0].state").value("STABLE"))
                .andExpect(jsonPath("$[0].members[0].assignments[0].partitionIds.length()").value(2));

        mvc.perform(get("/admin/groups/orders-group"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.generationId").value(3));

        mvc.perform(get("/admin/groups/orders-group/offsets"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].topic").value("orders"))
                .andExpect(jsonPath("$[0].partitionId").value(1))
                .andExpect(jsonPath("$[0].offset").value(42));
    }

    @Test
    void unknownGroupReturnsNotFound() throws Exception {
        when(coordinator.groupSnapshot(anyString())).thenReturn(Optional.empty());

        mvc.perform(get("/admin/groups/missing"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.message").value("Unknown group: missing"));
    }

    private static ClusterMetadata.TopicMetadata topicMetadata(String name, int partitions) {
        List<ClusterMetadata.PartitionMetadata> partitionMetadata = java.util.stream.IntStream
                .range(0, partitions)
                .mapToObj(id -> new ClusterMetadata.PartitionMetadata(
                        id, 0, 1, List.of(0), List.of(0)))
                .toList();
        return new ClusterMetadata.TopicMetadata(name, partitionMetadata);
    }
}
