package com.commitlog.storage;

/**
 * On-disk data failed structural or CRC32 validation.
 */
public final class CorruptLogException extends StorageException {

    public CorruptLogException(String message) {
        super(message);
    }

    public CorruptLogException(String message, Throwable cause) {
        super(message, cause);
    }
}
