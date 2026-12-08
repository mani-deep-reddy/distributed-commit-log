package com.commitlog.storage.log;

import com.commitlog.storage.CorruptLogException;
import com.commitlog.storage.LogRecord;
import com.commitlog.storage.RecordInput;
import com.commitlog.wire.ProtocolException;
import com.commitlog.wire.WireReader;
import com.commitlog.wire.WireWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32;

/**
 * Binary encoding of one on-disk log batch.
 *
 * <pre>
 * +----------------+----------------+----------------+----------------+----------------+
 * | baseOffset(8)  | batchLength(4) | leaderEpoch(4) | crc32(4)       | attributes(1)  |
 * +----------------+----------------+----------------+----------------+----------------+
 * | recordCount(4) | records[variable: offsetDelta(4), timestamp(8), key, value]     |
 * +----------------+------------------------------------------------------------------+
 * </pre>
 *
 * <p><strong>Batch length invariant:</strong> {@code batchLength} counts the bytes after the
 * batchLength field itself (leaderEpoch + crc32 + attributes + recordCount + records). Total batch
 * bytes are {@code 8 + 4 + batchLength}. Recovery uses this to validate a tail before allocating.</p>
 *
 * <p><strong>CRC invariant:</strong> CRC32 covers attributes, recordCount, and all record bytes
 * (everything after the crc32 field), matching the LLD's "payload/header fields after crc32"
 * wording. leaderEpoch is not covered by the CRC in v1.</p>
 *
 * <p><strong>Timestamp invariant:</strong> the on-disk field is named timestampDeltaMs in the LLD,
 * but the batch header carries no base timestamp. v1 therefore stores the absolute millisecond
 * timestamp in that field so producer timestamps round-trip exactly.</p>
 */
public final class LogBatchFormat {

    private static final int BASE_OFFSET_BYTES = 8;
    private static final int BATCH_LENGTH_BYTES = 4;
    private static final int LEADER_EPOCH_BYTES = 4;
    private static final int CRC_BYTES = 4;
    private static final int ATTRIBUTES_BYTES = 1;
    private static final int RECORD_COUNT_BYTES = 4;

    /** Bytes after the batchLength field: leaderEpoch + crc + attributes + recordCount. */
    static final int MIN_BATCH_LENGTH = LEADER_EPOCH_BYTES + CRC_BYTES
            + ATTRIBUTES_BYTES + RECORD_COUNT_BYTES;

    /** baseOffset (8) + batchLength (4) + minimum batch body (13). */
    static final int MIN_BATCH_BYTES = BASE_OFFSET_BYTES + BATCH_LENGTH_BYTES + MIN_BATCH_LENGTH;

    /** Minimum encoded record: offsetDelta, timestamp, nullable key length, nullable value length. */
    private static final int MIN_RECORD_BYTES = 4 + 8 + 4 + 4;

    private LogBatchFormat() {
    }

    public record EncodedBatch(byte[] bytes, long baseOffset, int recordCount, long endOffset) {
    }

    public record DecodedBatch(
            long baseOffset,
            int leaderEpoch,
            long endOffset,
            List<LogRecord> records,
            int sizeBytes) {
    }

    public static EncodedBatch encode(long baseOffset, int leaderEpoch, List<RecordInput> records) {
        Objects.requireNonNull(records, "records");
        int recordCount = records.size();

        WireWriter recordWriter = new WireWriter();
        for (int i = 0; i < recordCount; i++) {
            RecordInput record = records.get(i);
            recordWriter.writeInt32(i);
            recordWriter.writeInt64(record.timestampMs());
            recordWriter.writeNullableBytes(record.key());
            recordWriter.writeNullableBytes(record.value());
        }
        byte[] recordBytes = recordWriter.toByteArray();

        WireWriter crcInput = new WireWriter().writeInt8(0).writeInt32(recordCount);
        CRC32 crc = new CRC32();
        crc.update(crcInput.toByteArray());
        crc.update(recordBytes);

        int batchLength = MIN_BATCH_LENGTH + recordBytes.length;
        WireWriter header = new WireWriter()
                .writeInt64(baseOffset)
                .writeInt32(batchLength)
                .writeInt32(leaderEpoch)
                .writeInt32((int) crc.getValue())
                .writeInt8(0)
                .writeInt32(recordCount);

        byte[] headerBytes = header.toByteArray();
        byte[] batchBytes = new byte[headerBytes.length + recordBytes.length];
        System.arraycopy(headerBytes, 0, batchBytes, 0, headerBytes.length);
        System.arraycopy(recordBytes, 0, batchBytes, headerBytes.length, recordBytes.length);
        return new EncodedBatch(batchBytes, baseOffset, recordCount, baseOffset + recordCount);
    }

    /**
     * Decode one complete batch buffer. Any structural error or CRC mismatch is reported as
     * {@link CorruptLogException}; recovery uses this to decide where the valid tail ends.
     */
    public static DecodedBatch decode(byte[] bytes, int maxBatchBytes) {
        if (bytes.length < MIN_BATCH_BYTES) {
            throw new CorruptLogException("Batch shorter than minimum: " + bytes.length);
        }

        long baseOffset = readInt64(bytes, 0);
        int batchLength = readInt32(bytes, 8);
        if (batchLength < MIN_BATCH_LENGTH) {
            throw new CorruptLogException("batchLength below minimum: " + batchLength);
        }
        if (batchLength > maxBatchBytes) {
            throw new CorruptLogException(
                    "batchLength " + batchLength + " exceeds max " + maxBatchBytes);
        }
        if (bytes.length != BASE_OFFSET_BYTES + BATCH_LENGTH_BYTES + batchLength) {
            throw new CorruptLogException(
                    "Batch size " + bytes.length + " does not match batchLength " + batchLength);
        }

        int leaderEpoch = readInt32(bytes, 12);
        int expectedCrc = readInt32(bytes, 16);
        int attributes = bytes[20] & 0xFF;
        int recordCount = readInt32(bytes, 21);

        if (attributes != 0) {
            throw new CorruptLogException("Unsupported batch attributes: " + attributes);
        }
        if (recordCount < 0) {
            throw new CorruptLogException("Negative recordCount: " + recordCount);
        }

        CRC32 crc = new CRC32();
        crc.update(bytes, 20, bytes.length - 20);
        if ((int) crc.getValue() != expectedCrc) {
            throw new CorruptLogException("CRC32 mismatch: expected " + expectedCrc
                    + " but computed " + (int) crc.getValue());
        }

        WireReader reader = new WireReader(bytes, MIN_BATCH_BYTES, bytes.length - MIN_BATCH_BYTES);
        if (recordCount > reader.remaining() / MIN_RECORD_BYTES) {
            throw new CorruptLogException(
                    "recordCount " + recordCount + " cannot fit in " + reader.remaining() + " bytes");
        }

        List<LogRecord> records = new ArrayList<>(recordCount);
        try {
            for (int i = 0; i < recordCount; i++) {
                int offsetDelta = reader.readInt32();
                if (offsetDelta != i) {
                    throw new CorruptLogException(
                            "Non-sequential offsetDelta " + offsetDelta + " at index " + i);
                }
                long timestampMs = reader.readInt64();
                byte[] key = reader.readNullableBytes();
                byte[] value = reader.readNullableBytes();
                records.add(new LogRecord(baseOffset + offsetDelta, timestampMs, key, value));
            }
            reader.requireFullyConsumed();
        } catch (ProtocolException e) {
            // A truncated/invalid NULLABLE_BYTES length or trailing bytes is corruption of the
            // on-disk batch, not a wire-protocol error. Recovery must be able to truncate it.
            throw new CorruptLogException("Malformed record payload at baseOffset " + baseOffset, e);
        }

        return new DecodedBatch(
                baseOffset, leaderEpoch, baseOffset + recordCount, List.copyOf(records), bytes.length);
    }

    private static int readInt32(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xFF) << 24)
                | ((bytes[offset + 1] & 0xFF) << 16)
                | ((bytes[offset + 2] & 0xFF) << 8)
                | (bytes[offset + 3] & 0xFF);
    }

    private static long readInt64(byte[] bytes, int offset) {
        return ((long) (bytes[offset] & 0xFF) << 56)
                | ((long) (bytes[offset + 1] & 0xFF) << 48)
                | ((long) (bytes[offset + 2] & 0xFF) << 40)
                | ((long) (bytes[offset + 3] & 0xFF) << 32)
                | ((long) (bytes[offset + 4] & 0xFF) << 24)
                | ((long) (bytes[offset + 5] & 0xFF) << 16)
                | ((long) (bytes[offset + 6] & 0xFF) << 8)
                | (long) (bytes[offset + 7] & 0xFF);
    }
}
