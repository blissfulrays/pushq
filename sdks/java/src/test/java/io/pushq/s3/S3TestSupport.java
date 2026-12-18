package io.pushq.s3;

import java.net.URI;
import java.util.UUID;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;

/** An S3 client for the emulator at {@code PUSHQ_S3_ENDPOINT} (moto in CI). */
public final class S3TestSupport {

    private S3TestSupport() {
    }

    public static S3Client client() {
        return S3Client.builder()
                .endpointOverride(URI.create(System.getenv("PUSHQ_S3_ENDPOINT")))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
                .forcePathStyle(true)
                .build();
    }

    /** Creates a fresh bucket and returns its name. */
    public static String newBucket(S3Client s3, String prefix) {
        String bucket = prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
        s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
        return bucket;
    }
}
