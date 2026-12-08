package com.commitlog.storage;

/**
 * Base type for storage failures that should surface to callers rather than being silently
 * swallowed.
 */
public class StorageException extends RuntimeException {

    public StorageException(String message) {
        super(message);
    }

    public StorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
