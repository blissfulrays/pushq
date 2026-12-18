package io.pushq;

import java.security.SecureRandom;

/**
 * Minimal UUIDv7 generator (RFC 9562): 48-bit unix-millisecond timestamp,
 * version 7, variant {@code 10}, the remaining 74 bits from a CSPRNG.
 * Produces the same lowercase, hyphenated form the server uses for task IDs.
 */
final class Uuid7 {

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private Uuid7() {
    }

    static String generate() {
        return generate(System.currentTimeMillis());
    }

    static String generate(long unixMillis) {
        byte[] b = new byte[16];
        RANDOM.nextBytes(b);
        for (int i = 0; i < 6; i++) {
            b[i] = (byte) (unixMillis >>> (8 * (5 - i)));
        }
        b[6] = (byte) ((b[6] & 0x0F) | 0x70); // version 7
        b[8] = (byte) ((b[8] & 0x3F) | 0x80); // variant 10
        StringBuilder sb = new StringBuilder(36);
        for (int i = 0; i < 16; i++) {
            if (i == 4 || i == 6 || i == 8 || i == 10) {
                sb.append('-');
            }
            sb.append(HEX[(b[i] >> 4) & 0x0F]).append(HEX[b[i] & 0x0F]);
        }
        return sb.toString();
    }
}
