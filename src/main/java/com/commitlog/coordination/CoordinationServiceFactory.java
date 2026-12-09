package com.commitlog.coordination;

/**
 * Factory for coordination services outside the Spring container (cluster harness, tests).
 *
 * <p>{@link GroupRegistry} is intentionally package-private; this factory keeps the group-state
 * internals hidden while still letting the multi-broker harness assemble a real
 * {@link GroupCoordinator} per node.</p>
 */
public final class CoordinationServiceFactory {

    private CoordinationServiceFactory() {
    }

    public static GroupCoordinator groupCoordinator(
            ClusterMetadata metadata,
            CoordinatorRouter router,
            OffsetManager offsets,
            CoordinationProperties properties,
            GroupCoordinator.RebalanceListener rebalanceListener) {
        properties.validate();
        GroupRegistry registry = new GroupRegistry(
                metadata::partitionCount, properties.getGroupDefaultSessionTimeoutMs());
        return new GroupCoordinator(
                registry, router, offsets, System::currentTimeMillis, rebalanceListener);
    }
}
