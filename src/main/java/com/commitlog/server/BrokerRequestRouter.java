package com.commitlog.server;

import com.commitlog.wire.WireRequest;
import com.commitlog.wire.WireResponse;
import com.commitlog.wire.message.Fetch;
import com.commitlog.wire.message.Group;
import com.commitlog.wire.message.Metadata;
import com.commitlog.wire.message.Produce;
import java.util.Objects;

/**
 * Full v1 TCP request router.
 *
 * <p>{@link ConnectionHandler} owns framing, correlation ids, validation, and response ordering;
 * this class only picks the domain handler for an already-decoded request. Produce, fetch,
 * replica-fetch, and group branches share the same codec and transport, so the broker and the test
 * client cannot drift.</p>
 *
 * <p>Reaching the default branch means the codec produced a request type this router does not know,
 * which is a broker bug rather than client input, so it fails fast.</p>
 */
public final class BrokerRequestRouter implements ConnectionHandler.RequestHandler {

    private final MetadataApiHandler metadata;
    private final ProduceApiHandler produce;
    private final FetchApiHandler fetch;
    private final ReplicaFetchApiHandler replicaFetch;
    private final GroupApiHandler group;

    public BrokerRequestRouter(
            MetadataApiHandler metadata,
            ProduceApiHandler produce,
            FetchApiHandler fetch,
            ReplicaFetchApiHandler replicaFetch,
            GroupApiHandler group) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.produce = Objects.requireNonNull(produce, "produce");
        this.fetch = Objects.requireNonNull(fetch, "fetch");
        this.replicaFetch = Objects.requireNonNull(replicaFetch, "replicaFetch");
        this.group = Objects.requireNonNull(group, "group");
    }

    @Override
    public WireResponse handle(WireRequest request) {
        Objects.requireNonNull(request, "request");
        return switch (request) {
            case Metadata.Request metadataRequest -> metadata.handle(metadataRequest);
            case Produce.Request produceRequest -> produce.handle(produceRequest);
            case Fetch.Request fetchRequest -> fetch.handle(fetchRequest);
            case Fetch.ReplicaFetchRequest replicaFetchRequest ->
                    replicaFetch.handle(replicaFetchRequest);
            case Group.JoinRequest joinRequest -> group.handle(joinRequest);
            case Group.HeartbeatRequest heartbeatRequest -> group.handle(heartbeatRequest);
            case Group.CommitOffsetRequest commitRequest -> group.handle(commitRequest);
            case Group.FetchOffsetRequest fetchOffsetRequest -> group.handle(fetchOffsetRequest);
            default -> throw new IllegalArgumentException(
                    "BrokerRequestRouter cannot handle api key " + request.apiKey());
        };
    }
}
