package com.creditcard.operations.adapter.in.stream;

final class BucketStoreKeys {

    static final char SEPARATOR = '\u0000';
    static final String MIN_MINUTE_PREFIX = "000000000000";
    static final String MAX_MINUTE_PREFIX = "999999999999";

    private BucketStoreKeys() {
    }

    static String formatMinute(long epochMinute) {
        if (epochMinute < 0) {
            throw new IllegalArgumentException("epochMinute must be non-negative");
        }
        return String.format("%012d", epochMinute);
    }

    static String clientBucketKey(String clientId, long epochMinute) {
        return clientId + SEPARATOR + formatMinute(epochMinute);
    }

    static String clientBucketMaxKey(String clientId) {
        return clientId + SEPARATOR + MAX_MINUTE_PREFIX;
    }

    static String expirationIndexKey(long epochMinute, String clientId) {
        return formatMinute(epochMinute) + SEPARATOR + clientId;
    }

    static long parseMinuteFromExpirationKey(String expirationKey) {
        int sepIndex = expirationKey.indexOf(SEPARATOR);
        return Long.parseLong(expirationKey.substring(0, sepIndex));
    }

    static String parseClientIdFromExpirationKey(String expirationKey) {
        int sepIndex = expirationKey.indexOf(SEPARATOR);
        return expirationKey.substring(sepIndex + 1);
    }
}
