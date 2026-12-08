package com.commitlog.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.commitlog.wire.message.Fetch;
import com.commitlog.wire.message.Group;
import com.commitlog.wire.message.Metadata;
import com.commitlog.wire.message.Produce;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class ProtocolCodecTest {

    private final ProtocolCodec codec = new ProtocolCodec();

    @Test
    void roundTripsEveryRequestType() {
        assertRequestRoundTrip(new Metadata.Request(List.of()));
        assertRequestRoundTrip(new Metadata.Request(List.of("orders", "payments")));

        assertRequestRoundTrip(new Produce.Request(
                (short) 1,
                5_000,
                "orders",
                2,
                7,
                1234L,
                9,
                List.of(
                        new Produce.Record(null, null, 10),
                        new Produce.Record(new byte[0], new byte[]{1, 2, 3}, 11),
                        new Produce.Record("key".getBytes(), "value".getBytes(), 12))));

        assertRequestRoundTrip(new Fetch.Request("orders", 0, 100L, 1_048_576));
        assertRequestRoundTrip(new Fetch.ReplicaFetchRequest(2, "orders", 0, 4, 99L, 65_536));
        assertRequestRoundTrip(new Group.JoinRequest("group-a", "", 30_000, List.of("orders")));
        assertRequestRoundTrip(new Group.HeartbeatRequest("group-a", 3, "member-1"));
        assertRequestRoundTrip(
                new Group.CommitOffsetRequest("group-a", 3, "member-1", "orders", 0, 101L));
        assertRequestRoundTrip(new Group.FetchOffsetRequest("group-a", "orders", 0));
    }

    @Test
    void roundTripsEveryResponseTypeIncludingEmptyArrays() {
        assertResponseRoundTrip(new Metadata.Response(
                -1,
                List.of(),
                List.of()));

        assertResponseRoundTrip(new Metadata.Response(
                1,
                List.of(
                        new Metadata.BrokerMetadata(1, "broker-1", 9091),
                        new Metadata.BrokerMetadata(2, "broker-2", 9092)),
                List.of(new Metadata.TopicMetadata(
                        ErrorCode.NONE,
                        "orders",
                        List.of(
                                new Metadata.PartitionMetadata(
                                        ErrorCode.NONE,
                                        0,
                                        1,
                                        3,
                                        List.of(1, 2, 3),
                                        List.of(1, 2)),
                                new Metadata.PartitionMetadata(
                                        ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                                        1,
                                        -1,
                                        -1,
                                        List.of(),
                                        List.of()))))));

        assertResponseRoundTrip(new Produce.Response(
                ErrorCode.NONE, "orders", 0, 42L, 3, 3));
        assertResponseRoundTrip(new Fetch.Response(
                ErrorCode.NONE,
                "orders",
                0,
                50L,
                List.of(
                        new Fetch.Record(42L, 1_000L, null, null),
                        new Fetch.Record(43L, 1_001L, new byte[0], new byte[]{7}))));
        assertResponseRoundTrip(new Fetch.ReplicaFetchResponse(
                ErrorCode.NONE, 3, 50L, 55L, List.of(new Fetch.Record(54L, 1_002L, null, new byte[0]))));
        assertResponseRoundTrip(new Group.JoinResponse(
                ErrorCode.NONE,
                2,
                "member-1",
                List.of(new Group.Assignment("orders", List.of(0, 1)))));
        assertResponseRoundTrip(new Group.HeartbeatResponse(ErrorCode.REBALANCE_IN_PROGRESS));
        assertResponseRoundTrip(new Group.CommitOffsetResponse(ErrorCode.NONE));
        assertResponseRoundTrip(new Group.FetchOffsetResponse(ErrorCode.NONE, 101L));
    }

    @Test
    void fetchOffsetMinusOneIsValidNoneSentinelNotAnError() {
        Group.FetchOffsetResponse uncommitted =
                new Group.FetchOffsetResponse(ErrorCode.NONE, Group.FetchOffsetResponse.NO_COMMITTED_OFFSET);

        WireResponse decoded = roundTripResponse(uncommitted);

        assertThat(decoded).isEqualTo(uncommitted);
        Group.FetchOffsetResponse fetchOffset = (Group.FetchOffsetResponse) decoded;
        assertThat(fetchOffset.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(fetchOffset.committedOffset()).isEqualTo(-1L);
        assertThat(fetchOffset.hasCommittedOffset()).isFalse();
    }

    @Test
    void fetchOffsetErrorAndCommittedOffsetAreIndependentFields() {
        Group.FetchOffsetResponse outOfRange = new Group.FetchOffsetResponse(ErrorCode.OFFSET_OUT_OF_RANGE, 0L);

        Group.FetchOffsetResponse decoded = (Group.FetchOffsetResponse) roundTripResponse(outOfRange);

        assertThat(decoded.errorCode()).isEqualTo(ErrorCode.OFFSET_OUT_OF_RANGE);
        assertThat(decoded.committedOffset()).isZero();
        assertThat(decoded.hasCommittedOffset()).isTrue();
    }

    @Test
    void preservesNullVersusEmptyNullableBytes() {
        Produce.Request request = new Produce.Request(
                (short) 1,
                0,
                "orders",
                0,
                1,
                1L,
                0,
                List.of(
                        new Produce.Record(null, new byte[0], 0),
                        new Produce.Record(new byte[0], null, 0)));

        Produce.Request decoded = (Produce.Request) roundTripRequest(request);

        assertThat(decoded.records().get(0).key()).isNull();
        assertThat(decoded.records().get(0).value()).isEmpty();
        assertThat(decoded.records().get(1).key()).isEmpty();
        assertThat(decoded.records().get(1).value()).isNull();
    }

    @Test
    void rejectsUnsupportedApiVersion() {
        Frame valid = codec.encodeRequest(new Metadata.Request(List.of()));
        Frame unsupported =
                new Frame(valid.apiKey(), 2, valid.correlationId(), valid.payload());

        assertThatThrownBy(() -> codec.decodeRequest(unsupported))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Unsupported apiVersion")
                .extracting(error -> ((ProtocolException) error).errorCode())
                .isEqualTo(ErrorCode.UNSUPPORTED_VERSION);
    }

    @Test
    void rejectsTrailingPayloadBytes() {
        Frame valid = codec.encodeRequest(new Metadata.Request(List.of()));
        byte[] trailing = Arrays.copyOf(valid.payload(), valid.payload().length + 1);
        Frame malformed = new Frame(valid.apiKey(), valid.apiVersion(), 0, trailing);

        assertThatThrownBy(() -> codec.decodeRequest(malformed))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Trailing payload");
    }

    @Test
    void rejectsUnknownWireErrorCode() {
        byte[] payload = new WireWriter()
                .writeInt16(99)
                .writeString("orders")
                .writeInt32(0)
                .writeInt64(0)
                .writeInt32(0)
                .writeInt32(0)
                .toByteArray();
        Frame frame = new Frame(ApiKey.PRODUCE, 1, 0, payload);

        assertThatThrownBy(() -> codec.decodeResponse(frame))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Unknown error code");
    }

    private WireRequest roundTripRequest(WireRequest request) {
        Frame frame = codec.encodeRequest(request, 17);
        assertThat(frame.apiKey()).isEqualTo(request.apiKey());
        assertThat(frame.apiVersion()).isEqualTo(ProtocolCodec.API_VERSION);
        assertThat(frame.correlationId()).isEqualTo(17);
        return codec.decodeRequest(frame);
    }

    private WireResponse roundTripResponse(WireResponse response) {
        Frame frame = codec.encodeResponse(response, 23);
        assertThat(frame.apiKey()).isEqualTo(response.apiKey());
        assertThat(frame.apiVersion()).isEqualTo(ProtocolCodec.API_VERSION);
        assertThat(frame.correlationId()).isEqualTo(23);
        return codec.decodeResponse(frame);
    }

    private void assertRequestRoundTrip(WireRequest request) {
        WireRequest decoded = roundTripRequest(request);
        assertThat(decoded).usingRecursiveComparison().isEqualTo(request);
    }

    private void assertResponseRoundTrip(WireResponse response) {
        WireResponse decoded = roundTripResponse(response);
        assertThat(decoded).usingRecursiveComparison().isEqualTo(response);
    }
}
