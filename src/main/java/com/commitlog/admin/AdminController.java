package com.commitlog.admin;

import com.commitlog.cluster.TopicProvisioner;
import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.coordination.CommittedOffset;
import com.commitlog.coordination.CoordinationException;
import com.commitlog.coordination.GroupCoordinator;
import com.commitlog.coordination.GroupSnapshot;
import com.commitlog.coordination.OffsetManager;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Thin Spring MVC control-plane API for topic, cluster, group, and offset inspection.
 *
 * <p>Handlers only translate HTTP to domain calls; no protocol or storage logic lives here. Reads
 * use immutable snapshots from the coordination services, so an admin request cannot block the TCP
 * hot path or observe a half-applied rebalance.</p>
 */
@RestController
@RequestMapping("/admin")
public class AdminController {

    private final ClusterMetadata metadata;
    private final TopicProvisioner provisioner;
    private final GroupCoordinator coordinator;
    private final OffsetManager offsets;

    public AdminController(
            ClusterMetadata metadata,
            TopicProvisioner provisioner,
            GroupCoordinator coordinator,
            OffsetManager offsets) {
        this.metadata = metadata;
        this.provisioner = provisioner;
        this.coordinator = coordinator;
        this.offsets = offsets;
    }

    @GetMapping("/cluster")
    public AdminViews.ClusterView cluster() {
        return new AdminViews.ClusterView(
                metadata.localBrokerId(), metadata.controllerId(), metadata.sortedBrokerIds());
    }

    @PostMapping("/topics")
    public ResponseEntity<ClusterMetadata.TopicMetadata> createTopic(
            @RequestBody AdminViews.CreateTopicRequest request) {
        if (request.name() == null || request.name().isBlank()) {
            throw new IllegalArgumentException("Topic name must be set");
        }
        // Metadata owns the assignment; provisioning opens this broker's local replicas so the
        // topic is immediately produce/fetch capable on the data plane.
        ClusterMetadata.TopicMetadata topic = provisioner.createTopic(
                request.name(), request.partitionCount(), request.replicationFactor());
        return ResponseEntity.status(HttpStatus.CREATED).body(topic);
    }

    @GetMapping("/topics")
    public List<ClusterMetadata.TopicMetadata> topics() {
        return metadata.topics();
    }

    @GetMapping("/topics/{topic}")
    public ClusterMetadata.TopicMetadata topic(@PathVariable String topic) {
        return metadata.topic(topic)
                .orElseThrow(() -> new CoordinationException.UnknownTopic(topic));
    }

    @GetMapping("/groups")
    public List<GroupSnapshot> groups() {
        return coordinator.groupSnapshots();
    }

    @GetMapping("/groups/{groupId}")
    public GroupSnapshot group(@PathVariable String groupId) {
        return coordinator.groupSnapshot(groupId)
                .orElseThrow(() -> new CoordinationException.UnknownGroup(groupId));
    }

    @GetMapping("/groups/{groupId}/offsets")
    public List<CommittedOffset> groupOffsets(@PathVariable String groupId) {
        return offsets.offsetsFor(groupId);
    }
}
