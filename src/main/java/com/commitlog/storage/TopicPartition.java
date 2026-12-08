package com.commitlog.storage;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Stable identity for one partition log.
 *
 * <p>Topic names are restricted to Kafka-style safe characters so they can never escape the data
 * directory through path traversal. Internal topics such as {@code __consumer_offsets} use exactly
 * the same layout and validation as user topics.</p>
 */
public record TopicPartition(String topic, int partition) {

    private static final Pattern TOPIC_PATTERN = Pattern.compile("[A-Za-z0-9._-]{1,249}");

    public TopicPartition {
        Objects.requireNonNull(topic, "topic");
        if (!TOPIC_PATTERN.matcher(topic).matches() || topic.equals(".") || topic.equals("..")) {
            throw new IllegalArgumentException("Invalid topic name: " + topic);
        }
        if (partition < 0) {
            throw new IllegalArgumentException("Partition must be >= 0 but was " + partition);
        }
    }

    /**
     * Partition directories are {@code <topic>-<partitionId>}. Parsing from the last hyphen keeps
     * topic names that themselves contain hyphens unambiguous.
     */
    public String directoryName() {
        return topic + "-" + partition;
    }

    public static TopicPartition fromDirectoryName(String directoryName) {
        Objects.requireNonNull(directoryName, "directoryName");
        int separator = directoryName.lastIndexOf('-');
        if (separator <= 0 || separator == directoryName.length() - 1) {
            throw new IllegalArgumentException("Not a partition directory: " + directoryName);
        }
        String topic = directoryName.substring(0, separator);
        int partition;
        try {
            partition = Integer.parseInt(directoryName.substring(separator + 1));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Not a partition directory: " + directoryName, e);
        }
        return new TopicPartition(topic, partition);
    }
}
