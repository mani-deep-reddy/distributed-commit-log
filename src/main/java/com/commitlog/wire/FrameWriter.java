package com.commitlog.wire;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;

/**
 * Serializes frame writes for one connection.
 *
 * <p>TCP is a byte stream: two threads writing a frame at the same time can interleave header and
 * payload bytes even if each individual {@code write} call is atomic. This lock is deliberately
 * per-connection, so it never serializes unrelated connections.</p>
 */
public final class FrameWriter {

    private final FrameCodec frameCodec;
    private final OutputStream output;

    public FrameWriter(FrameCodec frameCodec, OutputStream output) {
        this.frameCodec = Objects.requireNonNull(frameCodec, "frameCodec");
        this.output = Objects.requireNonNull(output, "output");
    }

    public synchronized void write(Frame frame) throws IOException {
        frameCodec.writeFrame(output, frame);
        output.flush();
    }
}
