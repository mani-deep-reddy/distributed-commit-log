package com.commitlog.coordination;

/**
 * Coordination/admin failures that map cleanly onto HTTP statuses in the control plane.
 *
 * <p>Group and offset protocol failures use wire {@code ErrorCode}s instead; these exceptions are
 * reserved for metadata operations performed through the admin API.</p>
 */
public class CoordinationException extends RuntimeException {

    public CoordinationException(String message) {
        super(message);
    }

    public CoordinationException(String message, Throwable cause) {
        super(message, cause);
    }

    /** A topic creation request collided with an existing topic name (HTTP 409). */
    public static final class TopicAlreadyExists extends CoordinationException {

        public TopicAlreadyExists(String topic) {
            super("Topic already exists: " + topic);
        }
    }

    /** A topic inspection request named a topic the cluster does not know (HTTP 404). */
    public static final class UnknownTopic extends CoordinationException {

        public UnknownTopic(String topic) {
            super("Unknown topic: " + topic);
        }
    }

    /** A group inspection request named a group this coordinator does not know (HTTP 404). */
    public static final class UnknownGroup extends CoordinationException {

        public UnknownGroup(String groupId) {
            super("Unknown group: " + groupId);
        }
    }
}
