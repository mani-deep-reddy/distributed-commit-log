package com.commitlog.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class WirePrimitivesTest {

    @Test
    void roundTripsAllPrimitiveTypes() {
        byte[] binary = {0x00, 0x01, (byte) 0xFE, (byte) 0xFF};
        WireWriter writer = new WireWriter()
                .writeInt8(-7)
                .writeInt16(-1234)
                .writeInt32(0x01020304)
                .writeInt64(0x0102030405060708L)
                .writeBoolean(true)
                .writeBoolean(false)
                .writeString("héllo")
                .writeBytes(binary)
                .writeNullableBytes(null)
                .writeNullableBytes(new byte[0])
                .writeNullableBytes(new byte[]{9, 8});

        WireReader reader = new WireReader(writer.toByteArray());

        assertThat(reader.readInt8()).isEqualTo((byte) -7);
        assertThat(reader.readInt16()).isEqualTo((short) -1234);
        assertThat(reader.readInt32()).isEqualTo(0x01020304);
        assertThat(reader.readInt64()).isEqualTo(0x0102030405060708L);
        assertThat(reader.readBoolean()).isTrue();
        assertThat(reader.readBoolean()).isFalse();
        assertThat(reader.readString()).isEqualTo("héllo");
        assertThat(reader.readBytes()).containsExactly(binary);
        assertThat(reader.readNullableBytes()).isNull();
        assertThat(reader.readNullableBytes()).isEmpty();
        assertThat(reader.readNullableBytes()).containsExactly(9, 8);
        reader.requireFullyConsumed();
    }

    @Test
    void roundTripsArraysIncludingEmptyArrays() {
        List<String> topics = List.of("orders", "payments", "");
        List<Integer> partitions = List.of(0, 7, 42);

        WireWriter writer = new WireWriter()
                .writeArray(topics, WireWriter::writeString)
                .writeArray(partitions, (w, value) -> w.writeInt32(value))
                .writeArray(List.<Integer>of(), (w, value) -> w.writeInt32(value));

        WireReader reader = new WireReader(writer.toByteArray());

        assertThat(reader.readArray(2, WireReader::readString)).containsExactlyElementsOf(topics);
        assertThat(reader.readArray(4, r -> r.readInt32())).containsExactlyElementsOf(partitions);
        assertThat(reader.readArray(4, r -> r.readInt32())).isEmpty();
        reader.requireFullyConsumed();
    }

    @Test
    void rejectsNonBooleanByte() {
        WireReader reader = new WireReader(new WireWriter().writeInt8(2).toByteArray());

        assertThatThrownBy(reader::readBoolean)
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Invalid BOOLEAN");
    }

    @Test
    void rejectsNegativeStringAndBytesLengths() {
        WireReader negativeString =
                new WireReader(new WireWriter().writeInt16(-1).toByteArray());
        WireReader negativeBytes =
                new WireReader(new WireWriter().writeInt32(-2).toByteArray());
        WireReader invalidNullable =
                new WireReader(new WireWriter().writeInt32(-2).toByteArray());

        assertThatThrownBy(negativeString::readString)
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Negative STRING");
        assertThatThrownBy(negativeBytes::readBytes)
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Negative BYTES");
        assertThatThrownBy(invalidNullable::readNullableBytes)
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Invalid NULLABLE_BYTES");
    }

    @Test
    void rejectsArrayCountBeforeAllocating() {
        // Integer.MAX_VALUE elements cannot possibly fit in the zero remaining bytes.
        WireReader reader = new WireReader(new WireWriter().writeInt32(Integer.MAX_VALUE).toByteArray());

        assertThatThrownBy(() -> reader.readArray(1, WireReader::readInt8))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("cannot fit")
                .extracting(error -> ((ProtocolException) error).errorCode())
                .isEqualTo(ErrorCode.INVALID_REQUEST);
    }

    @Test
    void rejectsTruncatedPrimitive() {
        WireReader reader = new WireReader(new byte[]{0x01, 0x02});

        assertThatThrownBy(reader::readInt32)
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Truncated payload");
    }

    @Test
    void rejectsTrailingPayloadBytes() {
        WireReader reader = new WireReader(new WireWriter().writeInt8(1).writeInt8(2).toByteArray());
        reader.readInt8();

        assertThatThrownBy(reader::requireFullyConsumed)
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Trailing payload");
    }

    @Test
    void writerRejectsStringTooLongForInt16Length() {
        String tooLong = "x".repeat(Short.MAX_VALUE + 1);

        assertThatThrownBy(() -> new WireWriter().writeString(tooLong))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("STRING too long");
    }

    @Test
    void stringRoundTripCountsUtf8BytesNotChars() {
        String multibyte = "é";
        assertThat(multibyte.getBytes(StandardCharsets.UTF_8)).hasSize(2);

        WireWriter writer = new WireWriter().writeString(multibyte);

        WireReader lengthReader = new WireReader(writer.toByteArray());
        WireReader valueReader = new WireReader(writer.toByteArray());
        assertThat(lengthReader.readInt16()).isEqualTo((short) 2);
        assertThat(valueReader.readString()).isEqualTo(multibyte);
    }
}
