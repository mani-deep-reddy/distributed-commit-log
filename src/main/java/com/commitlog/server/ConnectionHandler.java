package com.commitlog.server;

import com.commitlog.wire.Frame;
import com.commitlog.wire.FrameCodec;
import com.commitlog.wire.FrameWriter;
import com.commitlog.wire.ProtocolCodec;
import com.commitlog.wire.ProtocolException;
import com.commitlog.wire.ProtocolValidator;
import com.commitlog.wire.WireRequest;
import com.commitlog.wire.WireResponse;
import com.commitlog.wire.message.Produce;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Objects;
import java.util.Optional;

/**
 * Handles one TCP connection's frame loop.
 *
 * <p>Requests are decoded, structurally validated, dispatched, and answered <em>sequentially</em>.
 * That ordering guarantees responses leave in request order and avoids per-frame races on shared
 * state. {@link FrameWriter} still synchronizes socket writes, so a future asynchronous handler
 * cannot interleave frame bytes. Spring Boot HTTP traffic is never on this path.</p>
 *
 * <p>Valid {@code acks=0} produce requests are still dispatched (the broker must append them) but
 * intentionally produce no response frame. Any {@link ProtocolException} is connection-fatal;
 * ownership of closing the socket stays with the caller.</p>
 */
public final class ConnectionHandler {

    @FunctionalInterface
    public interface RequestHandler {
        /**
         * Return the response to send, or {@code null} when this request needs no frame (for
         * example an async path that will write later). The handler runs on the connection loop.
         */
        WireResponse handle(WireRequest request);
    }

    private final FrameCodec frameCodec;
    private final ProtocolCodec protocolCodec;
    private final RequestHandler requestHandler;
    private final InputStream input;
    private final FrameWriter frameWriter;

    public ConnectionHandler(
            FrameCodec frameCodec,
            ProtocolCodec protocolCodec,
            RequestHandler requestHandler,
            InputStream input,
            OutputStream output) {
        this.frameCodec = Objects.requireNonNull(frameCodec, "frameCodec");
        this.protocolCodec = Objects.requireNonNull(protocolCodec, "protocolCodec");
        this.requestHandler = Objects.requireNonNull(requestHandler, "requestHandler");
        this.input = Objects.requireNonNull(input, "input");
        this.frameWriter = new FrameWriter(frameCodec, output);
    }

    /**
     * Read until the peer closes cleanly or a protocol/IO error occurs.
     */
    public void run() throws IOException {
        while (true) {
            Optional<Frame> nextFrame = frameCodec.readFrame(input);
            if (nextFrame.isEmpty()) {
                return;
            }

            Frame requestFrame = nextFrame.get();
            WireRequest request = protocolCodec.decodeRequest(requestFrame);

            if (request instanceof Produce.Request produce && produce.isFireAndForget()) {
                requestHandler.handle(request);
                continue;
            }

            WireResponse response = ProtocolValidator.validate(request)
                    .orElseGet(() -> requestHandler.handle(request));
            if (response != null) {
                frameWriter.write(protocolCodec.encodeResponse(
                        response, requestFrame.correlationId()));
            }
        }
    }
}
