package com.prioq.prioq;

/** Thrown when retrying can never help (for example: no handler exists for the task). */
public class PermanentFailureException extends RuntimeException {
    public PermanentFailureException(String message) {
        super(message);
    }
}
