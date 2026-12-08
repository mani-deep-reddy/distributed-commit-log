package com.commitlog.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class FrameCodecTest {

    private final FrameCodec codec = new FrameCodec();

    @Test
    void roundTripsHeaderAndPayload() throws IOException {
        byte[] payload = {1, 2, 3, 4};
        Frame frame = new Frame(ApiKey.FETCH, 1, 42, payload);
        ByteArrayOutputStream output = new ByteArrayOutputStream();

        codec.writeFrame(output, frame);
        Optional<Frame> decoded = codec.readFrame(new ByteArrayInputStream(output.toByteArray()));

        assertThat(decoded).isPresent();
        assertThat(decoded.get().apiKey()).isEqualTo(ApiKey.FETCH);
        assertThat(decoded.get().apiVersion()).isEqualTo(1);
        assertThat(decoded.get().correlationId()).isEqualTo(42);
        assertThat(decoded.get().payload()).containsExactly(payload);
        assertThat(decoded.get().frameLength()).isEqualTo(12);
    }

    @Test
    void acceptsEmptyPayload() throws IOException {
        Frame frame = new Frame(ApiKey.HEARTBEAT, 1, 1, new byte[0]);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        codec.writeFrame(output, frame);

        Frame decoded = codec.readFrame(new ByteArrayInputStream(output.toByteArray())).orElseThrow();

        assertThat(decoded.payload()).isEmpty();
        assertThat(decoded.frameLength()).isEqualTo(FrameCodec.HEADER_BYTES);
    }

    @Test
    void returnsEmptyOnCleanEof() throws IOException {
        assertThat(codec.readFrame(new ByteArrayInputStream(new byte[0]))).isEmpty();
    }

    @Test
    void readsFragmentedFrames() throws IOException {
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        codec.writeFrame(wire, new Frame(ApiKey.METADATA, 1, 10, new byte[]{5, 6}));
        codec.writeFrame(wire, new Frame(ApiKey.PRODUCE, 1, 11, new byte[]{7}));

        InputStream oneByteAtATime =
                new OneByteInputStream(new ByteArrayInputStream(wire.toByteArray()));

        Frame first = codec.readFrame(oneByteAtATime).orElseThrow();
        Frame second = codec.readFrame(oneByteAtATime).orElseThrow();
        assertThat(first.correlationId()).isEqualTo(10);
        assertThat(second.correlationId()).isEqualTo(11);
        assertThat(codec.readFrame(oneByteAtATime)).isEmpty();
    }

    @Test
    void readsCoalescedFramesInOrder() throws IOException {
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        codec.writeFrame(wire, new Frame(ApiKey.METADATA, 1, 20, new byte[]{1}));
        codec.writeFrame(wire, new Frame(ApiKey.FETCH, 1, 21, new byte[]{2}));
        codec.writeFrame(wire, new Frame(ApiKey.FETCH_OFFSET, 1, 22, new byte[]{3}));

        InputStream input = new ByteArrayInputStream(wire.toByteArray());
        assertThat(codec.readFrame(input).orElseThrow().correlationId()).isEqualTo(20);
        assertThat(codec.readFrame(input).orElseThrow().correlationId()).isEqualTo(21);
        assertThat(codec.readFrame(input).orElseThrow().correlationId()).isEqualTo(22);
        assertThat(codec.readFrame(input)).isEmpty();
    }

    @Test
    void rejectsTruncatedLengthPrefix() {
        assertThatThrownBy(() -> codec.readFrame(new ByteArrayInputStream(new byte[]{0, 0})))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Truncated frameLength");
    }

    @Test
    void rejectsFrameLengthBelowHeader() {
        byte[] wire = new WireWriter().writeInt32(7).toByteArray();

        assertThatThrownBy(() -> codec.readFrame(new ByteArrayInputStream(wire)))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("below minimum");
    }

    @Test
    void rejectsOversizedFrameBeforeReadingBody() {
        FrameCodec limited = new FrameCodec(64);
        byte[] wire = new WireWriter().writeInt32(65).toByteArray();

        assertThatThrownBy(() -> limited.readFrame(new ByteArrayInputStream(wire)))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("exceeds maxFrameBytes");
    }

    @Test
    void rejectsTruncatedBody() {
        byte[] wire = new WireWriter()
                .writeInt32(8)
                .writeInt16(ApiKey.METADATA.id())
                .writeInt16(1)
                .toByteArray();

        assertThatThrownBy(() -> codec.readFrame(new ByteArrayInputStream(wire)))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Truncated frame body");
    }

    @Test
    void rejectsUnknownApiKey() {
        byte[] wire = new WireWriter()
                .writeInt32(8)
                .writeInt16(999)
                .writeInt16(1)
                .writeInt32(0)
                .toByteArray();

        assertThatThrownBy(() -> codec.readFrame(new ByteArrayInputStream(wire)))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Unknown apiKey");
    }

    @Test
    void rejectsOversizedWriteWithoutWritingPartialFrame() throws IOException {
        FrameCodec limited = new FrameCodec(12);
        ByteArrayOutputStream output = new ByteArrayOutputStream();

        assertThatThrownBy(
                        () -> limited.writeFrame(output, new Frame(ApiKey.PRODUCE, 1, 1, new byte[5])))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("exceeds maxFrameBytes");
        assertThat(output.toByteArray()).isEmpty();
    }

    @Test
    void rejectsInvalidMaxFrameConfiguration() {
        assertThatThrownBy(() -> new FrameCodec(FrameCodec.HEADER_BYTES - 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void serializesConcurrentFrameWritesIntoIntactFrames() throws Exception {
        int frameCount = 200;
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        FrameWriter writer = new FrameWriter(codec, output);
        ExecutorService executor = Executors.newFixedThreadPool(8);

        try {
            Future<?>[] futures = new Future<?>[frameCount];
            for (int i = 0; i < frameCount; i++) {
                int frameId = i;
                futures[i] = executor.submit(() -> {
                    byte[] payload = new WireWriter().writeInt32(frameId).toByteArray();
                    writer.write(new Frame(ApiKey.FETCH, 1, frameId, payload));
                    return null;
                });
            }
            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }

        InputStream input = new ByteArrayInputStream(output.toByteArray());
        Set<Integer> seen = new HashSet<>();
        for (int i = 0; i < frameCount; i++) {
            Frame frame = codec.readFrame(input).orElseThrow();
            WireReader payload = new WireReader(frame.payload());
            int frameId = payload.readInt32();
            payload.requireFullyConsumed();
            assertThat(frame.correlationId()).isEqualTo(frameId);
            assertThat(seen.add(frameId)).isTrue();
        }
        assertThat(codec.readFrame(input)).isEmpty();
        assertThat(seen).hasSize(frameCount);
    }

    private static final class OneByteInputStream extends FilterInputStream {

        private OneByteInputStream(InputStream input) {
            super(input);
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            return super.read(bytes, offset, Math.min(1, length));
        }
    }
}
