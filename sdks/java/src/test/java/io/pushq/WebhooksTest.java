package io.pushq;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

@SuppressWarnings("deprecation") // also covers the deprecated verifySignature
class WebhooksTest {

    private static final String SECRET =
            "whsec_" + Base64.getEncoder().encodeToString("a-very-secret-key".getBytes(StandardCharsets.UTF_8));
    private static final byte[] PAYLOAD = "{\"task_id\":\"t-1\",\"n\":42}".getBytes(StandardCharsets.UTF_8);

    private static long nowSeconds() {
        return System.currentTimeMillis() / 1000L;
    }

    @Test
    void signVerifyRoundTrip() {
        long ts = nowSeconds();
        String sig = Webhooks.sign(SECRET, "msg_1", ts, PAYLOAD);
        assertTrue(sig.startsWith("v1,"), "signature must be a v1,<base64> entry");
        assertDoesNotThrow(() -> Webhooks.verifySignature(SECRET, "msg_1", ts, PAYLOAD, sig, 300));
    }

    @Test
    void rawSecretWithoutPrefixRoundTrips() {
        long ts = nowSeconds();
        String sig = Webhooks.sign("plain-raw-secret", "msg_raw", ts, PAYLOAD);
        assertDoesNotThrow(() -> Webhooks.verifySignature("plain-raw-secret", "msg_raw", ts, PAYLOAD, sig, 300));
    }

    @Test
    void tamperedPayloadFails() {
        long ts = nowSeconds();
        String sig = Webhooks.sign(SECRET, "msg_1", ts, PAYLOAD);
        byte[] tampered = "{\"task_id\":\"t-1\",\"n\":43}".getBytes(StandardCharsets.UTF_8);
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verifySignature(SECRET, "msg_1", ts, tampered, sig, 300));
    }

    @Test
    void tamperedMsgIdFails() {
        long ts = nowSeconds();
        String sig = Webhooks.sign(SECRET, "msg_1", ts, PAYLOAD);
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verifySignature(SECRET, "msg_2", ts, PAYLOAD, sig, 300));
    }

    @Test
    void wrongSecretFails() {
        long ts = nowSeconds();
        String sig = Webhooks.sign(SECRET, "msg_1", ts, PAYLOAD);
        String otherSecret =
                "whsec_" + Base64.getEncoder().encodeToString("another-key".getBytes(StandardCharsets.UTF_8));
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verifySignature(otherSecret, "msg_1", ts, PAYLOAD, sig, 300));
    }

    @Test
    void timestampOutsideToleranceFails() {
        long ts = 1_700_000_000L;
        String sig = Webhooks.sign(SECRET, "msg_1", ts, PAYLOAD);

        // 301 seconds after the timestamp with 300s tolerance: rejected.
        Clock late = Clock.fixed(Instant.ofEpochSecond(ts + 301), ZoneOffset.UTC);
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verifySignature(SECRET, "msg_1", ts, PAYLOAD, sig, 300, late));

        // Timestamps from the future are equally rejected.
        Clock early = Clock.fixed(Instant.ofEpochSecond(ts - 301), ZoneOffset.UTC);
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verifySignature(SECRET, "msg_1", ts, PAYLOAD, sig, 300, early));

        // Control: inside the tolerance the same delivery verifies.
        Clock onTime = Clock.fixed(Instant.ofEpochSecond(ts + 299), ZoneOffset.UTC);
        assertDoesNotThrow(
                () -> Webhooks.verifySignature(SECRET, "msg_1", ts, PAYLOAD, sig, 300, onTime));
    }

    @Test
    void multipleSpaceSeparatedSignaturesOneMatchPasses() {
        long ts = nowSeconds();
        String good = Webhooks.sign(SECRET, "msg_1", ts, PAYLOAD);
        String bogus = "v1," + Base64.getEncoder().encodeToString("garbage-sig".getBytes(StandardCharsets.UTF_8));
        String unknownVersion = "v2,AAAA";
        String header = bogus + " " + unknownVersion + " " + good;
        assertDoesNotThrow(() -> Webhooks.verifySignature(SECRET, "msg_1", ts, PAYLOAD, header, 300));
    }

    @Test
    void noMatchingSignatureAmongManyFails() {
        long ts = nowSeconds();
        String bogus1 = "v1," + Base64.getEncoder().encodeToString("garbage-1".getBytes(StandardCharsets.UTF_8));
        String bogus2 = "v1,not-base64!!";
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verifySignature(SECRET, "msg_1", ts, PAYLOAD, bogus1 + " " + bogus2, 300));
    }

    // ------------------------------------------------------- header-map verify

    private static Map<String, String> headers(String id, long ts, String sig) {
        Map<String, String> h = new HashMap<>();
        h.put("Webhook-Id", id);
        h.put("WEBHOOK-TIMESTAMP", Long.toString(ts));
        h.put("webhook-signature", sig);
        return h;
    }

    @Test
    void verifyReadsHeadersCaseInsensitivelyAndReturnsMsgId() {
        long ts = nowSeconds();
        String sig = Webhooks.sign(SECRET, "msg_9", ts, PAYLOAD);
        assertEquals("msg_9", Webhooks.verify(PAYLOAD, headers("msg_9", ts, sig), SECRET));
        assertEquals("msg_9", Webhooks.verify(new String(PAYLOAD, StandardCharsets.UTF_8),
                headers("msg_9", ts, sig), SECRET));
    }

    @Test
    void verifyAcceptsMultiValueHeaderMaps() {
        long ts = nowSeconds();
        String sig = Webhooks.sign(SECRET, "msg_m", ts, PAYLOAD);
        Map<String, List<String>> h = new HashMap<>();
        h.put("webhook-id", List.of("msg_m"));
        h.put("webhook-timestamp", List.of(Long.toString(ts)));
        // Two signature header lines: any matching entry passes.
        h.put("Webhook-Signature", Arrays.asList("v1,AAAA", sig));
        assertEquals("msg_m", Webhooks.verify(PAYLOAD, h, SECRET));
    }

    @Test
    void verifyRejectsMissingOrBadHeadersAndSignatures() {
        long ts = nowSeconds();
        String sig = Webhooks.sign(SECRET, "msg_1", ts, PAYLOAD);
        Map<String, String> noId = headers("msg_1", ts, sig);
        noId.remove("Webhook-Id");
        assertThrows(WebhookVerificationException.class, () -> Webhooks.verify(PAYLOAD, noId, SECRET));
        Map<String, String> badTs = headers("msg_1", ts, sig);
        badTs.put("WEBHOOK-TIMESTAMP", "yesterday");
        assertThrows(WebhookVerificationException.class, () -> Webhooks.verify(PAYLOAD, badTs, SECRET));
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verify(PAYLOAD, headers("msg_1", ts, "v1,AAAA"), SECRET));
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verify(PAYLOAD, (Map<String, ?>) null, SECRET));
    }

    @Test
    void verifyDefaultToleranceIsFiveMinutesAndZeroDisablesIt() {
        assertEquals(Duration.ofMinutes(5), Webhooks.DEFAULT_TOLERANCE);
        long ts = 1_700_000_000L;
        String sig = Webhooks.sign(SECRET, "msg_1", ts, PAYLOAD);
        Map<String, String> h = headers("msg_1", ts, sig);
        Clock in = Clock.fixed(Instant.ofEpochSecond(ts + 299), ZoneOffset.UTC);
        Clock out = Clock.fixed(Instant.ofEpochSecond(ts + 301), ZoneOffset.UTC);
        assertEquals("msg_1", Webhooks.verify(PAYLOAD, h, SECRET, Webhooks.DEFAULT_TOLERANCE, in));
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verify(PAYLOAD, h, SECRET, Webhooks.DEFAULT_TOLERANCE, out));
        // Ancient timestamp with the system clock: rejected by default...
        assertThrows(WebhookVerificationException.class, () -> Webhooks.verify(PAYLOAD, h, SECRET));
        // ...accepted when the check is disabled.
        assertEquals("msg_1", Webhooks.verify(PAYLOAD, h, SECRET, Duration.ZERO));
        assertEquals("msg_1", Webhooks.verify(PAYLOAD, h, SECRET, Duration.ofSeconds(-1)));
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verify(PAYLOAD, h, SECRET, Duration.ofSeconds(10)));
    }

    @Test
    void malformedSecretRaisesVerificationError() {
        long ts = nowSeconds();
        String sig = Webhooks.sign(SECRET, "msg_1", ts, PAYLOAD);
        for (String bad : new String[]{"whsec_!!!not-base64", "whsec_", "", null}) {
            assertThrows(WebhookVerificationException.class,
                    () -> Webhooks.verify(PAYLOAD, headers("msg_1", ts, sig), bad), "secret " + bad);
        }
        assertThrows(WebhookVerificationException.class,
                () -> Webhooks.verifySignature("whsec_%%%", "msg_1", ts, PAYLOAD, sig, 300));
    }
}
