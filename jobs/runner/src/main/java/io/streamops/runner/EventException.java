package io.streamops.runner;

/** The event itself is bad. Anything else thrown while processing means the system is. */
public final class EventException extends Exception {
    /** A short stable name, so failures can be grouped. */
    public final String errorClass;

    public EventException(String errorClass, String message) {
        super(message, null, false, false);
        this.errorClass = errorClass;
    }
}
