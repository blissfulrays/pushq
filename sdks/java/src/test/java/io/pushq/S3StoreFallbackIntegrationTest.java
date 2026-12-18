package io.pushq;

import io.pushq.s3.S3Store;
import io.pushq.s3.S3TestSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import software.amazon.awssdk.services.s3.S3Client;

/** {@link FallbackE2E} with an {@link S3Store} on the S3 emulator at {@code PUSHQ_S3_ENDPOINT}. */
@EnabledIfEnvironmentVariable(named = "PUSHQ_BIN", matches = ".+")
@EnabledIfEnvironmentVariable(named = "PUSHQ_S3_ENDPOINT", matches = ".+")
class S3StoreFallbackIntegrationTest extends FallbackE2E {

    private static S3Client s3;
    private static String bucket;

    @BeforeAll
    static void createBucket() {
        s3 = S3TestSupport.client();
        bucket = S3TestSupport.newBucket(s3, "pushq-java-e2e");
    }

    @AfterAll
    static void closeClient() {
        s3.close();
    }

    @Override
    FallbackStore newStore(String name) {
        return S3Store.builder().client(s3).bucket(bucket).prefix("e2e/" + name).build();
    }
}
