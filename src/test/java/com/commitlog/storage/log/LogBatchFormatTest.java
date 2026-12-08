package com.commitlog.storage.log;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.commitlog.storage.CorruptLogException;
import com.commitlog.storage.LogRecord;
import com.commitlog.storage.RecordInput;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32;
import org.junit.jupiter.api.Test;

class LogBatchFormatTest {

    private static final int CRC_OFFSET = 16;
    private static final int RECORD_COUNT_OFFSET = 21;
    private static final int FIRST_RECORD_OFFSET = 25;

    @Test
    void roundTripsRecordsAndPreservesNullVersusEmptyBytes() {
        List<RecordInput> input = List.of(
                new RecordInput("k1".getBytes(StandardCharsets.UTF_8), "v1".getBytes(StandardCharsets.UTF_8), 1000),
                new RecordInput(null, new byte[0], 1001));

        LogBatchFormat.EncodedBatch encoded = LogBatchFormat.encode(7, 3, input);
        LogBatchFormat.DecodedBatch decoded = LogBatchFormat.decode(encoded.bytes(), 1 << 20);

        assertThat(decoded.baseOffset()).isEqualTo(7);
        assertThat(decoded.leaderEpoch()).isEqualTo(3);
        assertThat(decoded.endOffset()).isEqualTo(9);
        assertThat(decoded.records()).hasSize(2);
        assertThat(decoded.records().get(0).offset()).isEqualTo(7);
        assertThat(decoded.records().get(0).timestampMs()).isEqualTo(1000);
        assertThat(new String(decoded.records().get(0).key(), StandardCharsets.UTF_8))
                .isEqualTo("k1");
        assertThat(decoded.records().get(1).offset()).isEqualTo(8);
        assertThat(decoded.records().get(1).key()).isNull();
        assertThat(decoded.records().get(1).value()).isEmpty();
    }

    @Test
    void detectsTamperedCrc() {
        byte[] bytes = encodedBatch();
        bytes[bytes.length - 1] ^= 0x01;

        assertThatThrownBy(() -> LogBatchFormat.decode(bytes, 1 << 20))
                .isInstanceOf(CorruptLogException.class)
                .hasMessageContaining("CRC32");
    }

    @Test
    void rejectsLengthMismatchAndImpossibleRecordCount() {
        byte[] bytes = encodedBatch();

        assertThatThrownBy(() -> LogBatchFormat.decode(
                Arrays.copyOf(bytes, bytes.length - 1), 1 << 20))
                .isInstanceOf(CorruptLogException.class)
                .hasMessageContaining("does not match batchLength");

        byte[] tooManyRecords = encodedBatch();
        ByteBuffer.wrap(tooManyRecords).putInt(RECORD_COUNT_OFFSET, 99);
        refreshCrc(tooManyRecords);
        assertThatThrownBy(() -> LogBatchFormat.decode(tooManyRecords, 1 << 20))
                .isInstanceOf(CorruptLogException.class)
                .hasMessageContaining("cannot fit");
    }

    @Test
    void rejectsNonSequentialOffsetDeltasAndUnsupportedAttributes() {
        byte[] nonSequential = encodedBatch();
        ByteBuffer.wrap(nonSequential).putInt(FIRST_RECORD_OFFSET, 1);
        refreshCrc(nonSequential);
        assertThatThrownBy(() -> LogBatchFormat.decode(nonSequential, 1 << 20))
                .isInstanceOf(CorruptLogException.class)
                .hasMessageContaining("Non-sequential offsetDelta");

        byte[] badAttributes = encodedBatch();
        badAttributes[20] = 2;
        refreshCrc(badAttributes);
        assertThatThrownBy(() -> LogBatchFormat.decode(badAttributes, 1 << 20))
                .isInstanceOf(CorruptLogException.class)
                .hasMessageContaining("Unsupported batch attributes");
    }

    @Test
    void rejectsBatchesLargerThanTheConfiguredMaximum() {
        byte[] bytes = encodedBatch();

        assertThatThrownBy(() -> LogBatchFormat.decode(bytes, 4))
                .isInstanceOf(CorruptLogException.class)
                .hasMessageContaining("exceeds max");
    }

    private static byte[] encodedBatch() {
        return LogBatchFormat.encode(
                0,
                1,
                List.of(new RecordInput("k".getBytes(StandardCharsets.UTF_8),
                        "value".getBytes(StandardCharsets.UTF_8), 42))).bytes();
    }

    private static void refreshCrc(byte[] bytes) {
        CRC32 crc = new CRC32();
        crc.update(bytes, 20, bytes.length - 20);
        ByteBuffer.wrap(bytes).putInt(CRC_OFFSET, (int) crc.getValue());
    }
}
