package com.commitlog.storage;

import java.nio.file.Path;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Storage settings bound from {@code commitlog.storage.*}.
 *
 * <p>Spring Boot relaxed binding maps kebab-case YAML keys to these camelCase fields, for example
 * {@code commitlog.storage.segment-max-bytes} binds to {@link #setSegmentMaxBytes(long)}. Keep the
 * YAML keys kebab-case across the whole application; do not mix dot/camelCase variants.</p>
 */
@ConfigurationProperties(prefix = "commitlog.storage")
public class StorageProperties {

    /** Root directory containing one subdirectory per topic-partition. */
    private Path dataDir = Path.of("data");

    /** Roll to a new segment when appending would exceed this size (except a single batch). */
    private long segmentMaxBytes = 64L * 1024 * 1024;

    /** Sparse index stride: write an entry once this many bytes were appended since the last one. */
    private int indexIntervalBytes = 4096;

    /** Delete eligible closed segments older than this. Zero disables age-based retention. */
    private long retentionMs = 7L * 24 * 60 * 60 * 1000;

    /** Delete eligible closed segments while total log size exceeds this. Zero disables size retention. */
    private long retentionBytes = 1024L * 1024 * 1024;

    public Path getDataDir() {
        return dataDir;
    }

    public void setDataDir(Path dataDir) {
        this.dataDir = dataDir;
    }

    public long getSegmentMaxBytes() {
        return segmentMaxBytes;
    }

    public void setSegmentMaxBytes(long segmentMaxBytes) {
        this.segmentMaxBytes = segmentMaxBytes;
    }

    public int getIndexIntervalBytes() {
        return indexIntervalBytes;
    }

    public void setIndexIntervalBytes(int indexIntervalBytes) {
        this.indexIntervalBytes = indexIntervalBytes;
    }

    public long getRetentionMs() {
        return retentionMs;
    }

    public void setRetentionMs(long retentionMs) {
        this.retentionMs = retentionMs;
    }

    public long getRetentionBytes() {
        return retentionBytes;
    }

    public void setRetentionBytes(long retentionBytes) {
        this.retentionBytes = retentionBytes;
    }

    /** Fail fast on nonsensical limits instead of discovering them during an append. */
    public void validate() {
        if (dataDir == null) {
            throw new IllegalArgumentException("commitlog.storage.data-dir must be set");
        }
        if (segmentMaxBytes <= 0) {
            throw new IllegalArgumentException("commitlog.storage.segment-max-bytes must be > 0");
        }
        if (indexIntervalBytes <= 0) {
            throw new IllegalArgumentException("commitlog.storage.index-interval-bytes must be > 0");
        }
        if (retentionMs < 0) {
            throw new IllegalArgumentException("commitlog.storage.retention-ms must be >= 0");
        }
        if (retentionBytes < 0) {
            throw new IllegalArgumentException("commitlog.storage.retention-bytes must be >= 0");
        }
    }
}
