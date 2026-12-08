package com.commitlog.wire;

import com.commitlog.wire.message.Fetch;
import com.commitlog.wire.message.Group;
import com.commitlog.wire.message.Metadata;
import com.commitlog.wire.message.Produce;
import java.util.List;

/**
 * Serializes and deserializes every v1 request/response payload.
 *
 * <p>Field order is the wire order from {@code docs/lld/protocol-and-wire-format.md}. Request and
 * response bodies never include the frame header; the {@link Frame} carries apiKey, version, and
 * correlationId. Unknown concrete message types are rejected defensively rather than being encoded
 * with an accidental layout.</p>
 *
 * <p>The same codec must be used by brokers, clients, and tests so the wire format cannot drift.</p>
 */
public final class ProtocolCodec {

    public static final int API_VERSION = 1;

    public Frame encodeRequest(WireRequest request) {
        return encodeRequest(request, 0);
    }

    public Frame encodeRequest(WireRequest request, int correlationId) {
        return new Frame(request.apiKey(), API_VERSION, correlationId, encodeRequestPayload(request));
    }

    public Frame encodeResponse(WireResponse response, int correlationId) {
        return new Frame(response.apiKey(), API_VERSION, correlationId, encodeResponsePayload(response));
    }

    public WireRequest decodeRequest(Frame frame) {
        requireSupportedVersion(frame);
        WireReader reader = new WireReader(frame.payload());
        WireRequest request = decodeRequestPayload(frame.apiKey(), reader);
        reader.requireFullyConsumed();
        return request;
    }

    public WireResponse decodeResponse(Frame frame) {
        requireSupportedVersion(frame);
        WireReader reader = new WireReader(frame.payload());
        WireResponse response = decodeResponsePayload(frame.apiKey(), reader);
        reader.requireFullyConsumed();
        return response;
    }

    private static void requireSupportedVersion(Frame frame) {
        if (frame.apiVersion() != API_VERSION) {
            throw ProtocolException.unsupportedVersion(frame.apiVersion());
        }
    }

    private static byte[] encodeRequestPayload(WireRequest request) {
        WireWriter writer = new WireWriter();
        switch (request) {
            case Metadata.Request metadata -> writer.writeArray(metadata.topics(), WireWriter::writeString);
            case Produce.Request produce -> writeProduceRequest(writer, produce);
            case Fetch.Request fetch -> {
                writer.writeString(fetch.topic());
                writer.writeInt32(fetch.partitionId());
                writer.writeInt64(fetch.fetchOffset());
                writer.writeInt32(fetch.maxBytes());
            }
            case Fetch.ReplicaFetchRequest replica -> {
                writer.writeInt32(replica.replicaId());
                writer.writeString(replica.topic());
                writer.writeInt32(replica.partitionId());
                writer.writeInt32(replica.leaderEpoch());
                writer.writeInt64(replica.fetchOffset());
                writer.writeInt32(replica.maxBytes());
            }
            case Group.JoinRequest join -> {
                writer.writeString(join.groupId());
                writer.writeString(join.memberId());
                writer.writeInt32(join.sessionTimeoutMs());
                writer.writeArray(join.topics(), WireWriter::writeString);
            }
            case Group.HeartbeatRequest heartbeat -> {
                writer.writeString(heartbeat.groupId());
                writer.writeInt32(heartbeat.generationId());
                writer.writeString(heartbeat.memberId());
            }
            case Group.CommitOffsetRequest commit -> {
                writer.writeString(commit.groupId());
                writer.writeInt32(commit.generationId());
                writer.writeString(commit.memberId());
                writer.writeString(commit.topic());
                writer.writeInt32(commit.partitionId());
                writer.writeInt64(commit.nextOffset());
            }
            case Group.FetchOffsetRequest fetchOffset -> {
                writer.writeString(fetchOffset.groupId());
                writer.writeString(fetchOffset.topic());
                writer.writeInt32(fetchOffset.partitionId());
            }
            default -> throw ProtocolException.malformed(
                    "Unsupported request type: " + request.getClass().getName());
        }
        return writer.toByteArray();
    }

    private static void writeProduceRequest(WireWriter writer, Produce.Request produce) {
        writer.writeInt16(produce.acks());
        writer.writeInt32(produce.timeoutMs());
        writer.writeString(produce.topic());
        writer.writeInt32(produce.partitionId());
        writer.writeInt32(produce.leaderEpoch());
        writer.writeInt64(produce.producerId());
        writer.writeInt32(produce.baseSequence());
        writer.writeArray(produce.records(), (recordWriter, record) -> {
            // Null and empty are distinct NULLABLE_BYTES values and must survive round-trips.
            recordWriter.writeNullableBytes(record.key());
            recordWriter.writeNullableBytes(record.value());
            recordWriter.writeInt64(record.timestampMs());
        });
    }

    private static WireRequest decodeRequestPayload(ApiKey apiKey, WireReader reader) {
        return switch (apiKey) {
            case METADATA -> new Metadata.Request(readStringList(reader));
            case PRODUCE -> new Produce.Request(
                    reader.readInt16(),
                    reader.readInt32(),
                    reader.readString(),
                    reader.readInt32(),
                    reader.readInt32(),
                    reader.readInt64(),
                    reader.readInt32(),
                    reader.readArray(16, r -> new Produce.Record(
                            r.readNullableBytes(), r.readNullableBytes(), r.readInt64())));
            case FETCH -> new Fetch.Request(
                    reader.readString(), reader.readInt32(), reader.readInt64(), reader.readInt32());
            case REPLICA_FETCH -> new Fetch.ReplicaFetchRequest(
                    reader.readInt32(),
                    reader.readString(),
                    reader.readInt32(),
                    reader.readInt32(),
                    reader.readInt64(),
                    reader.readInt32());
            case JOIN_GROUP -> new Group.JoinRequest(
                    reader.readString(),
                    reader.readString(),
                    reader.readInt32(),
                    readStringList(reader));
            case HEARTBEAT -> new Group.HeartbeatRequest(
                    reader.readString(), reader.readInt32(), reader.readString());
            case COMMIT_OFFSET -> new Group.CommitOffsetRequest(
                    reader.readString(),
                    reader.readInt32(),
                    reader.readString(),
                    reader.readString(),
                    reader.readInt32(),
                    reader.readInt64());
            case FETCH_OFFSET -> new Group.FetchOffsetRequest(
                    reader.readString(), reader.readString(), reader.readInt32());
        };
    }

    private static byte[] encodeResponsePayload(WireResponse response) {
        WireWriter writer = new WireWriter();
        switch (response) {
            case Metadata.Response metadata -> writeMetadataResponse(writer, metadata);
            case Produce.Response produce -> {
                writer.writeInt16(produce.errorCode().code());
                writer.writeString(produce.topic());
                writer.writeInt32(produce.partitionId());
                writer.writeInt64(produce.baseOffset());
                writer.writeInt32(produce.recordCount());
                writer.writeInt32(produce.leaderEpoch());
            }
            case Fetch.Response fetch -> {
                writer.writeInt16(fetch.errorCode().code());
                writer.writeString(fetch.topic());
                writer.writeInt32(fetch.partitionId());
                writer.writeInt64(fetch.highWatermark());
                writeFetchRecords(writer, fetch.records());
            }
            case Fetch.ReplicaFetchResponse replica -> {
                writer.writeInt16(replica.errorCode().code());
                writer.writeInt32(replica.leaderEpoch());
                writer.writeInt64(replica.highWatermark());
                writer.writeInt64(replica.leaderLeo());
                writeFetchRecords(writer, replica.records());
            }
            case Group.JoinResponse join -> {
                writer.writeInt16(join.errorCode().code());
                writer.writeInt32(join.generationId());
                writer.writeString(join.memberId());
                writer.writeArray(join.assignments(), (assignmentWriter, assignment) -> {
                    assignmentWriter.writeString(assignment.topic());
                    writeIntList(assignmentWriter, assignment.partitionIds());
                });
            }
            case Group.HeartbeatResponse heartbeat ->
                    writer.writeInt16(heartbeat.errorCode().code());
            case Group.CommitOffsetResponse commit ->
                    writer.writeInt16(commit.errorCode().code());
            case Group.FetchOffsetResponse fetchOffset -> {
                writer.writeInt16(fetchOffset.errorCode().code());
                // -1 is written unchanged: it is the valid NONE sentinel, not an error.
                writer.writeInt64(fetchOffset.committedOffset());
            }
            default -> throw ProtocolException.malformed(
                    "Unsupported response type: " + response.getClass().getName());
        }
        return writer.toByteArray();
    }

    private static void writeMetadataResponse(WireWriter writer, Metadata.Response metadata) {
        writer.writeInt32(metadata.controllerId());
        writer.writeArray(metadata.brokers(), (brokerWriter, broker) -> {
            brokerWriter.writeInt32(broker.nodeId());
            brokerWriter.writeString(broker.host());
            brokerWriter.writeInt32(broker.port());
        });
        writer.writeArray(metadata.topics(), (topicWriter, topic) -> {
            topicWriter.writeInt16(topic.errorCode().code());
            topicWriter.writeString(topic.topic());
            topicWriter.writeArray(topic.partitions(), (partitionWriter, partition) -> {
                partitionWriter.writeInt16(partition.errorCode().code());
                partitionWriter.writeInt32(partition.partitionId());
                partitionWriter.writeInt32(partition.leaderId());
                partitionWriter.writeInt32(partition.leaderEpoch());
                writeIntList(partitionWriter, partition.replicaIds());
                writeIntList(partitionWriter, partition.isrIds());
            });
        });
    }

    private static void writeFetchRecords(WireWriter writer, List<Fetch.Record> records) {
        writer.writeArray(records, (recordWriter, record) -> {
            recordWriter.writeInt64(record.offset());
            recordWriter.writeInt64(record.timestampMs());
            recordWriter.writeNullableBytes(record.key());
            recordWriter.writeNullableBytes(record.value());
        });
    }

    private static WireResponse decodeResponsePayload(ApiKey apiKey, WireReader reader) {
        return switch (apiKey) {
            case METADATA -> new Metadata.Response(
                    reader.readInt32(),
                    reader.readArray(10, r -> new Metadata.BrokerMetadata(
                            r.readInt32(), r.readString(), r.readInt32())),
                    reader.readArray(8, r -> new Metadata.TopicMetadata(
                            ErrorCode.fromCode(r.readInt16()),
                            r.readString(),
                            r.readArray(22, p -> new Metadata.PartitionMetadata(
                                    ErrorCode.fromCode(p.readInt16()),
                                    p.readInt32(),
                                    p.readInt32(),
                                    p.readInt32(),
                                    readIntList(p),
                                    readIntList(p))))));
            case PRODUCE -> new Produce.Response(
                    ErrorCode.fromCode(reader.readInt16()),
                    reader.readString(),
                    reader.readInt32(),
                    reader.readInt64(),
                    reader.readInt32(),
                    reader.readInt32());
            case FETCH -> new Fetch.Response(
                    ErrorCode.fromCode(reader.readInt16()),
                    reader.readString(),
                    reader.readInt32(),
                    reader.readInt64(),
                    readFetchRecords(reader));
            case REPLICA_FETCH -> new Fetch.ReplicaFetchResponse(
                    ErrorCode.fromCode(reader.readInt16()),
                    reader.readInt32(),
                    reader.readInt64(),
                    reader.readInt64(),
                    readFetchRecords(reader));
            case JOIN_GROUP -> new Group.JoinResponse(
                    ErrorCode.fromCode(reader.readInt16()),
                    reader.readInt32(),
                    reader.readString(),
                    reader.readArray(6, r -> new Group.Assignment(
                            r.readString(), readIntList(r))));
            case HEARTBEAT -> new Group.HeartbeatResponse(ErrorCode.fromCode(reader.readInt16()));
            case COMMIT_OFFSET -> new Group.CommitOffsetResponse(ErrorCode.fromCode(reader.readInt16()));
            case FETCH_OFFSET -> new Group.FetchOffsetResponse(
                    ErrorCode.fromCode(reader.readInt16()), reader.readInt64());
        };
    }

    private static List<Fetch.Record> readFetchRecords(WireReader reader) {
        return reader.readArray(24, r -> new Fetch.Record(
                r.readInt64(), r.readInt64(), r.readNullableBytes(), r.readNullableBytes()));
    }

    private static List<String> readStringList(WireReader reader) {
        return reader.readArray(2, WireReader::readString);
    }

    private static List<Integer> readIntList(WireReader reader) {
        return reader.readArray(4, r -> r.readInt32());
    }

    private static void writeIntList(WireWriter writer, List<Integer> values) {
        writer.writeArray(values, (intWriter, value) -> intWriter.writeInt32(value));
    }
}
