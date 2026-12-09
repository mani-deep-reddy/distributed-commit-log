package com.commitlog.client;

import com.commitlog.wire.Frame;
import com.commitlog.wire.FrameCodec;
import com.commitlog.wire.ProtocolCodec;
import com.commitlog.wire.WireRequest;
import com.commitlog.wire.WireResponse;
import com.commitlog.wire.message.Fetch;
import com.commitlog.wire.message.Group;
import com.commitlog.wire.message.Metadata;
import com.commitlog.wire.message.Produce;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Minimal binary TCP client shared by the cluster harness and tests.
 *
 * <p>It uses the exact same {@link FrameCodec} and {@link ProtocolCodec} as the broker, which is how
 * the integration tests prove the two planes cannot drift. Requests on one instance are serialized
 * so correlation ids and frame bytes never interleave. A failed connection is closed and lazily
 * reopened on the next call.</p>
 */
public final class BrokerClient implements AutoCloseable {

    private static final int CONNECT_TIMEOUT_MS = 2_000;

    private final String host;
    private final int port;
    private final FrameCodec frameCodec = new FrameCodec();
    private final ProtocolCodec protocolCodec = new ProtocolCodec();

    private Socket socket;
    private InputStream input;
    private OutputStream output;
    private int correlationId;
    private boolean closed;

    public BrokerClient(String host, int port) {
        this.host = Objects.requireNonNull(host, "host");
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException("port must be in [0, 65535]");
        }
        this.port = port;
    }

    public synchronized boolean isConnected() {
        return socket != null && socket.isConnected() && !socket.isClosed();
    }

    /** Send one request and read its matching response. */
    public synchronized WireResponse request(WireRequest request) {
        Objects.requireNonNull(request, "request");
        if (closed) {
            throw new IllegalStateException("Client is closed");
        }
        try {
            ensureConnected();
            int id = ++correlationId;
            frameCodec.writeFrame(output, protocolCodec.encodeRequest(request, id));
            output.flush();

            Optional<Frame> responseFrame = frameCodec.readFrame(input);
            if (responseFrame.isEmpty()) {
                closeConnection();
                throw new UncheckedIOException(
                        new IOException("Connection closed before a response arrived"));
            }
            if (responseFrame.get().correlationId() != id) {
                closeConnection();
                throw new IllegalStateException(
                        "Response correlationId " + responseFrame.get().correlationId()
                                + " does not match request " + id);
            }
            return protocolCodec.decodeResponse(responseFrame.get());
        } catch (IOException e) {
            closeConnection();
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Write a request that intentionally has no response frame ({@code acks=0} produce). The next
     * read on this connection must therefore be the response of a later request.
     */
    public synchronized void sendWithoutResponse(WireRequest request) {
        Objects.requireNonNull(request, "request");
        if (closed) {
            throw new IllegalStateException("Client is closed");
        }
        try {
            ensureConnected();
            frameCodec.writeFrame(output, protocolCodec.encodeRequest(request, ++correlationId));
            output.flush();
        } catch (IOException e) {
            closeConnection();
            throw new UncheckedIOException(e);
        }
    }

    public Produce.Response produce(
            short acks,
            int timeoutMs,
            String topic,
            int partitionId,
            int leaderEpoch,
            long producerId,
            int baseSequence,
            List<Produce.Record> records) {
        return (Produce.Response) request(new Produce.Request(
                acks, timeoutMs, topic, partitionId, leaderEpoch, producerId, baseSequence, records));
    }

    /** Fire-and-forget produce; no response frame is expected or read. */
    public void produceWithoutResponse(
            int timeoutMs,
            String topic,
            int partitionId,
            int leaderEpoch,
            long producerId,
            int baseSequence,
            List<Produce.Record> records) {
        sendWithoutResponse(new Produce.Request(
                (short) 0, timeoutMs, topic, partitionId, leaderEpoch, producerId, baseSequence,
                records));
    }

    public Fetch.Response fetch(String topic, int partitionId, long fetchOffset, int maxBytes) {
        return (Fetch.Response) request(
                new Fetch.Request(topic, partitionId, fetchOffset, maxBytes));
    }

    public Fetch.ReplicaFetchResponse replicaFetch(
            int replicaId,
            String topic,
            int partitionId,
            int leaderEpoch,
            long fetchOffset,
            int maxBytes) {
        return (Fetch.ReplicaFetchResponse) request(new Fetch.ReplicaFetchRequest(
                replicaId, topic, partitionId, leaderEpoch, fetchOffset, maxBytes));
    }

    public Metadata.Response metadata(List<String> topics) {
        return (Metadata.Response) request(new Metadata.Request(topics));
    }

    public Group.JoinResponse join(
            String groupId, String memberId, int sessionTimeoutMs, List<String> topics) {
        return (Group.JoinResponse) request(
                new Group.JoinRequest(groupId, memberId, sessionTimeoutMs, topics));
    }

    public Group.HeartbeatResponse heartbeat(String groupId, int generationId, String memberId) {
        return (Group.HeartbeatResponse) request(
                new Group.HeartbeatRequest(groupId, generationId, memberId));
    }

    public Group.CommitOffsetResponse commitOffset(
            String groupId, int generationId, String memberId, String topic, int partitionId,
            long nextOffset) {
        return (Group.CommitOffsetResponse) request(new Group.CommitOffsetRequest(
                groupId, generationId, memberId, topic, partitionId, nextOffset));
    }

    public Group.FetchOffsetResponse fetchOffset(String groupId, String topic, int partitionId) {
        return (Group.FetchOffsetResponse) request(
                new Group.FetchOffsetRequest(groupId, topic, partitionId));
    }

    @Override
    public synchronized void close() {
        closed = true;
        closeConnection();
    }

    private void ensureConnected() throws IOException {
        if (isConnected()) {
            return;
        }
        closeConnection();
        Socket newSocket = new Socket();
        newSocket.setTcpNoDelay(true);
        newSocket.connect(new InetSocketAddress(host, port), CONNECT_TIMEOUT_MS);
        this.socket = newSocket;
        this.input = newSocket.getInputStream();
        this.output = newSocket.getOutputStream();
    }

    private void closeConnection() {
        Socket current = socket;
        socket = null;
        input = null;
        output = null;
        if (current != null) {
            try {
                current.close();
            } catch (IOException ignored) {
                // Closing is best-effort; the caller already has the original failure.
            }
        }
    }
}
