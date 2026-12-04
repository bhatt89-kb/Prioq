package com.prioq.prioq;

public enum Priority {
    HIGH(1), NORMAL(2), LOW(3);

    public final int base;

    Priority(int base) {
        this.base = base;
    }

    public static Priority from(String value) {
        try {
            return valueOf(value.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("priority must be high, normal or low");
        }
    }

    public String label() {
        return name().toLowerCase();
    }
}
