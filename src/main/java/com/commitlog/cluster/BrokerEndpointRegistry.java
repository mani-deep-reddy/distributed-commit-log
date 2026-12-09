package com.commitlog.cluster;

import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Cluster-wide advertised endpoint table shared by every broker in a test cluster.
 *
 * <p>In a real multi-process deployment each broker would learn peer endpoints from the controller
 * metadata exchange. v1 has no separate controller wire protocol, so the in-process harness shares
 * this small registry; it is immutable-by-value and safe for concurrent readers.</p>
 */
public final class BrokerEndpointRegistry {

    private final ConcurrentHashMap<Integer, BrokerEndpoint> endpoints = new ConcurrentHashMap<>();

    public void register(BrokerEndpoint endpoint) {
        Objects.requireNonNull(endpoint, "endpoint");
        endpoints.put(endpoint.brokerId(), endpoint);
    }

    public void remove(int brokerId) {
        endpoints.remove(brokerId);
    }

    public Optional<BrokerEndpoint> find(int brokerId) {
        return Optional.ofNullable(endpoints.get(brokerId));
    }

    /** Stable metadata-response ordering: ascending broker id. */
    public List<BrokerEndpoint> all() {
        return endpoints.values().stream()
                .sorted(Comparator.comparingInt(BrokerEndpoint::brokerId))
                .toList();
    }
}
