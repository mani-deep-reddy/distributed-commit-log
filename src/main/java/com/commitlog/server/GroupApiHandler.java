package com.commitlog.server;

import com.commitlog.coordination.GroupCoordinator;
import com.commitlog.wire.WireRequest;
import com.commitlog.wire.WireResponse;
import com.commitlog.wire.message.Group;
import java.util.Objects;

/**
 * Group-API branch of the TCP request router.
 *
 * <p>{@link ConnectionHandler} already owns framing, correlation ids, and response ordering; this
 * adapter maps the four group/offset wire requests onto {@link GroupCoordinator}. The full router
 * introduced by the integration slice composes this handler with the produce/fetch/replica branches,
 * so the group contract is wired and testable now without duplicating transport logic.</p>
 *
 * <p>Receiving any other api key here is a routing bug, not client input, and fails fast rather
 * than replying with a misleading success.</p>
 */
public final class GroupApiHandler implements ConnectionHandler.RequestHandler {

    private final GroupCoordinator coordinator;

    public GroupApiHandler(GroupCoordinator coordinator) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
    }

    @Override
    public WireResponse handle(WireRequest request) {
        Objects.requireNonNull(request, "request");
        if (request instanceof Group.JoinRequest joinRequest) {
            return coordinator.join(joinRequest);
        }
        if (request instanceof Group.HeartbeatRequest heartbeatRequest) {
            return coordinator.heartbeat(heartbeatRequest);
        }
        if (request instanceof Group.CommitOffsetRequest commitRequest) {
            return coordinator.commitOffset(commitRequest);
        }
        if (request instanceof Group.FetchOffsetRequest fetchRequest) {
            return coordinator.fetchOffset(fetchRequest);
        }
        throw new IllegalArgumentException(
                "GroupApiHandler cannot handle api key " + request.apiKey());
    }
}
