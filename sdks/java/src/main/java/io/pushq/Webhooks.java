package io.pushq;

import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Standard Webhooks signing and verification for pushq deliveries.
 *
 * <p>Queues configured with a {@code target.signing_secret} sign every
 * delivery with the headers {@code webhook-id}, {@code webhook-timestamp}
 * (unix seconds) and {@code webhook-signature} (a space-separated list of
 * {@code v1,<base64>} entries). Verify them in your handler with the raw
 * request body and the request headers:
 *
 * <pre>{@code
 * String msgId = Webhooks.verify(rawBody, request.headers().map(), secret);
 * }</pre>
 *
 * <p>Any {@code Map} of headers works: values may be a {@code String} or a
 * {@code Collection} of strings (e.g. {@code Map<String, List<String>>}), and
 * names are matched case-insensitively.
 *
 * <p>The signature is HMAC-SHA256 over {@code msgId + "." + timestamp + "." + payload},
 * keyed by the base64-decoded secret after stripping the {@code whsec_} prefix
 * (secrets without the prefix are used as raw UTF-8 bytes).
 */
public final class Webhooks {

    private static final String HMAC_SHA256 = "HmacSHA256";
    private static final String VERSION_PREFIX = "v1,";

    /** Default max clock skew between the {@code webhook-timestamp} and now: 5 minutes. */
    public static final Duration DEFAULT_TOLERANCE = Duration.ofMinutes(5);

    private Webhooks() {
    }

    /**
     * Computes the Standard Webhooks signature for the given message.
     *
     * @return the signature entry in header form: {@code v1,<base64>}
     */
    public static String sign(String secret, String msgId, long timestampSeconds, byte[] payload) {
        byte[] mac = hmac(secretBytes(secret), signedContent(msgId, timestampSeconds, payload));
        return VERSION_PREFIX + Base64.getEncoder().encodeToString(mac);
    }

    /**
     * Verifies a delivery from its raw body and headers, allowing
     * {@link #DEFAULT_TOLERANCE} of clock skew.
     *
     * @param payload the raw, unmodified request body bytes
     * @param headers the request headers; values are a {@code String} or a
     *                {@code Collection} of strings, names match case-insensitively
     * @param secret  the queue's signing secret ({@code whsec_...} or raw)
     * @return the message id ({@code webhook-id}), useful for de-duplicating deliveries
     * @throws WebhookVerificationException if a header is missing or malformed,
     *                                      the timestamp is too far from now, or
     *                                      no signature matches
     */
    public static String verify(byte[] payload, Map<String, ?> headers, String secret) {
        return verify(payload, headers, secret, DEFAULT_TOLERANCE);
    }

    /** Like {@link #verify(byte[], Map, String)} for a body already read as a (UTF-8) string. */
    public static String verify(String payload, Map<String, ?> headers, String secret) {
        return verify(utf8(payload), headers, secret, DEFAULT_TOLERANCE);
    }

    /**
     * Like {@link #verify(byte[], Map, String)} with a custom tolerance. A zero
     * or negative tolerance disables the timestamp check.
     */
    public static String verify(byte[] payload, Map<String, ?> headers, String secret, Duration tolerance) {
        return verify(payload, headers, secret, tolerance, Clock.systemUTC());
    }

    /** Like {@link #verify(byte[], Map, String, Duration)} for a body read as a (UTF-8) string. */
    public static String verify(String payload, Map<String, ?> headers, String secret, Duration tolerance) {
        return verify(utf8(payload), headers, secret, tolerance, Clock.systemUTC());
    }

    static String verify(byte[] payload, Map<String, ?> headers, String secret, Duration tolerance,
                         Clock clock) {
        if (headers == null) {
            throw new WebhookVerificationException("missing webhook headers");
        }
        String msgId = header(headers, "webhook-id", false);
        String ts = header(headers, "webhook-timestamp", false);
        String signature = header(headers, "webhook-signature", true);
        if (msgId == null || msgId.isEmpty()) {
            throw new WebhookVerificationException("missing webhook-id header");
        }
        if (ts == null || ts.isEmpty()) {
            throw new WebhookVerificationException("missing webhook-timestamp header");
        }
        long timestampSeconds;
        try {
            timestampSeconds = Long.parseLong(ts.trim());
        } catch (NumberFormatException e) {
            throw new WebhookVerificationException("invalid webhook-timestamp header: " + ts, e);
        }
        boolean checkTimestamp = tolerance != null && !tolerance.isZero() && !tolerance.isNegative();
        check(secret, msgId, timestampSeconds, payload, signature, checkTimestamp,
                checkTimestamp ? tolerance.getSeconds() : 0, clock);
        return msgId;
    }

    /**
     * Verifies a webhook delivery against the system clock.
     *
     * @param secret            the queue's signing secret ({@code whsec_...} or raw)
     * @param msgId             the {@code webhook-id} header value
     * @param timestampSeconds  the {@code webhook-timestamp} header value (unix seconds)
     * @param payload           the raw, unmodified request body bytes
     * @param signatureHeader   the {@code webhook-signature} header value
     *                          (space-separated {@code v1,<base64>} entries)
     * @param toleranceSeconds  max allowed clock skew between the timestamp and now
     * @throws WebhookVerificationException if the timestamp is outside the
     *                                      tolerance or no signature matches
     * @deprecated use {@link #verify(byte[], Map, String)}, which reads the
     *             headers for you and returns the message id
     */
    @Deprecated
    public static void verifySignature(String secret, String msgId, long timestampSeconds,
                                       byte[] payload, String signatureHeader, long toleranceSeconds) {
        verifySignature(secret, msgId, timestampSeconds, payload, signatureHeader, toleranceSeconds,
                Clock.systemUTC());
    }

    /**
     * Same as {@link #verifySignature(String, String, long, byte[], String, long)}
     * but with an injectable {@link Clock} (useful in tests).
     *
     * @deprecated use {@link #verify(byte[], Map, String, Duration)}
     */
    @Deprecated
    public static void verifySignature(String secret, String msgId, long timestampSeconds,
                                       byte[] payload, String signatureHeader, long toleranceSeconds,
                                       Clock clock) {
        check(secret, msgId, timestampSeconds, payload, signatureHeader, true, toleranceSeconds, clock);
    }

    private static void check(String secret, String msgId, long timestampSeconds, byte[] payload,
                              String signatureHeader, boolean checkTimestamp, long toleranceSeconds,
                              Clock clock) {
        long nowSeconds = Math.floorDiv(clock.millis(), 1000L);
        if (checkTimestamp && Math.abs(nowSeconds - timestampSeconds) > toleranceSeconds) {
            throw new WebhookVerificationException(
                    "webhook timestamp " + timestampSeconds + " outside tolerance of "
                            + toleranceSeconds + "s (now: " + nowSeconds + ")");
        }
        if (signatureHeader == null || signatureHeader.trim().isEmpty()) {
            throw new WebhookVerificationException("missing webhook signature header");
        }

        byte[] expected = hmac(secretBytes(secret), signedContent(msgId, timestampSeconds, payload));

        for (String entry : signatureHeader.trim().split("\\s+")) {
            if (!entry.startsWith(VERSION_PREFIX)) {
                continue; // unknown scheme version; ignore
            }
            byte[] candidate;
            try {
                candidate = Base64.getDecoder().decode(entry.substring(VERSION_PREFIX.length()));
            } catch (IllegalArgumentException malformed) {
                continue; // not valid base64; ignore this entry
            }
            if (MessageDigest.isEqual(expected, candidate)) {
                return; // verified
            }
        }
        throw new WebhookVerificationException("no matching webhook signature found");
    }

    private static byte[] signedContent(String msgId, long timestampSeconds, byte[] payload) {
        byte[] prefix = (msgId + "." + timestampSeconds + ".").getBytes(StandardCharsets.UTF_8);
        byte[] content = new byte[prefix.length + (payload == null ? 0 : payload.length)];
        System.arraycopy(prefix, 0, content, 0, prefix.length);
        if (payload != null) {
            System.arraycopy(payload, 0, content, prefix.length, payload.length);
        }
        return content;
    }

    private static byte[] secretBytes(String secret) {
        if (secret == null || secret.isEmpty()) {
            throw new WebhookVerificationException("webhook secret is empty");
        }
        if (secret.startsWith("whsec_")) {
            byte[] key;
            try {
                key = Base64.getDecoder().decode(secret.substring("whsec_".length()));
            } catch (IllegalArgumentException e) {
                throw new WebhookVerificationException("webhook secret is not valid base64", e);
            }
            if (key.length == 0) {
                throw new WebhookVerificationException("webhook secret is empty");
            }
            return key;
        }
        return secret.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] utf8(String s) {
        return s == null ? null : s.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Case-insensitive header lookup. With {@code all}, every value is joined
     * with a space (so repeated {@code webhook-signature} headers all count);
     * otherwise the first value wins.
     */
    private static String header(Map<String, ?> headers, String name, boolean all) {
        List<String> values = new ArrayList<>();
        for (Map.Entry<String, ?> e : headers.entrySet()) {
            if (e.getKey() == null || !e.getKey().equalsIgnoreCase(name)) {
                continue;
            }
            Object v = e.getValue();
            if (v instanceof Collection) {
                for (Object item : (Collection<?>) v) {
                    if (item != null) {
                        values.add(item.toString());
                    }
                }
            } else if (v instanceof String[]) {
                for (String item : (String[]) v) {
                    if (item != null) {
                        values.add(item);
                    }
                }
            } else if (v != null) {
                values.add(v.toString());
            }
        }
        if (values.isEmpty()) {
            return null;
        }
        return all ? String.join(" ", values) : values.get(0);
    }

    private static byte[] hmac(byte[] key, byte[] content) {
        try {
            Mac mac = Mac.getInstance(HMAC_SHA256);
            mac.init(new SecretKeySpec(key, HMAC_SHA256));
            return mac.doFinal(content);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new WebhookVerificationException("unable to compute HMAC-SHA256: " + e.getMessage(), e);
        }
    }
}
