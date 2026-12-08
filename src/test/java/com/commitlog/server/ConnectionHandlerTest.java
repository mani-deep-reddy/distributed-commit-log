package com.commitlog.server;

import static org.assertj.core.api.Assertions.assertThat;

import com.commitlog.wire.ApiKey;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.Frame;
import com.commitlog.wire.FrameCodec;
import com.commitlog.wire.ProtocolCodec;
import com.commitlog.wire.WireRequest;
import com.commitlog.wire.message.Group;
import com.commitlog.wire.message.Metadata;
import com.commitlog.wire.message.Produce;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ConnectionHandlerTest {

    private final FrameCodec frameCodec = new FrameCodec();
    private final ProtocolCodec protocolCodec = new ProtocolCodec();

    @Test
    void acksZeroDispatchesRequestButSendsNoResponse() throws IOException {
        AtomicInteger calls = new AtomicInteger();
        Produce.Request request = produceRequest((short) 0);

        ByteArrayOutputStream output = runSingle(request, 5, ignored -> {
            calls.incrementAndGet();
            return new Produce.Response(ErrorCode.NONE, "orders", 0, 0L, 1, 1);
        });

        assertThat(output.toByteArray()).isEmpty();
        assertThat(calls).hasValue(1);
    }

    @Test
    void acksOneSendsProduceResponseWithMatchingCorrelationId() throws IOException {
        Produce.Request request = produceRequest((short) 1);
        Produce.Response expected = new Produce.Response(ErrorCode.NONE, "orders", 0, 42L, 1, 2);

        ByteArrayOutputStream output = runSingle(request, 77, ignored -> expected);
        InputStream responseInput = new ByteArrayInputStream(output.toByteArray());

        Frame responseFrame = frameCodec.readFrame(responseInput).orElseThrow();
        assertThat(responseFrame.correlationId()).isEqualTo(77);
        assertThat(responseFrame.apiKey()).isEqualTo(ApiKey.PRODUCE);
        assertThat(protocolCodec.decodeResponse(responseFrame)).isEqualTo(expected);
        assertThat(frameCodec.readFrame(responseInput)).isEmpty();
    }

    @Test
    void invalidAcksReturnsInvalidRequestWithoutDispatching() throws IOException {
        AtomicInteger calls = new AtomicInteger();
        Produce.Request request = produceRequest((short) 2);

        ByteArrayOutputStream output = runSingle(request, 9, ignored -> {
            calls.incrementAndGet();
            return new Produce.Response(ErrorCode.NONE, "orders", 0, 0L, 1, 1);
        });

        Frame responseFrame =
                frameCodec.readFrame(new ByteArrayInputStream(output.toByteArray())).orElseThrow();
        Produce.Response response = (Produce.Response) protocolCodec.decodeResponse(responseFrame);

        assertThat(responseFrame.correlationId()).isEqualTo(9);
        assertThat(response.errorCode()).isEqualTo(ErrorCode.INVALID_REQUEST);
        assertThat(response.baseOffset()).isEqualTo(-1L);
        assertThat(response.recordCount()).isZero();
        assertThat(calls).hasValue(0);
    }

    @Test
    void responsesAreWrittenInRequestOrder() throws IOException {
        List<WireRequest> requests = List.of(
                new Metadata.Request(List.of()),
                new Group.HeartbeatRequest("group-a", 1, "member-1"));

        ByteArrayOutputStream output = run(requests, request -> {
            if (request instanceof Metadata.Request) {
                return new Metadata.Response(1, List.of(), List.of());
            }
            if (request instanceof Group.HeartbeatRequest) {
                return new Group.HeartbeatResponse(ErrorCode.NONE);
            }
            throw new IllegalArgumentException("Unexpected request: " + request);
        });

        InputStream responseInput = new ByteArrayInputStream(output.toByteArray());
        Frame first = frameCodec.readFrame(responseInput).orElseThrow();
        Frame second = frameCodec.readFrame(responseInput).orElseThrow();

        assertThat(first.correlationId()).isEqualTo(1);
        assertThat(first.apiKey()).isEqualTo(ApiKey.METADATA);
        assertThat(second.correlationId()).isEqualTo(2);
        assertThat(second.apiKey()).isEqualTo(ApiKey.HEARTBEAT);
        assertThat(frameCodec.readFrame(responseInput)).isEmpty();
    }

    private ByteArrayOutputStream runSingle(
            WireRequest request, int correlationId, ConnectionHandler.RequestHandler handler)
            throws IOException {
        ByteArrayOutputStream input = new ByteArrayOutputStream();
        frameCodec.writeFrame(input, protocolCodec.encodeRequest(request, correlationId));
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        new ConnectionHandler(
                        frameCodec,
                        protocolCodec,
                        handler,
                        new ByteArrayInputStream(input.toByteArray()),
                        output)
                .run();
        return output;
    }

    private ByteArrayOutputStream run(
            List<WireRequest> requests, ConnectionHandler.RequestHandler handler) throws IOException {
        ByteArrayOutputStream input = new ByteArrayOutputStream();
        int correlationId = 1;
        for (WireRequest request : requests) {
            frameCodec.writeFrame(input, protocolCodec.encodeRequest(request, correlationId++));
        }
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        new ConnectionHandler(
                        frameCodec,
                        protocolCodec,
                        handler,
                        new ByteArrayInputStream(input.toByteArray()),
                        output)
                .run();
        return output;
    }

    private static Produce.Request produceRequest(short acks) {
        return new Produce.Request(
                acks,
                5_000,
                "orders",
                0,
                1,
                1L,
                0,
                List.of(new Produce.Record(null, "value".getBytes(), 1L)));
    }
}
