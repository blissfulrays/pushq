using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using Pushq.S3;
using Xunit;

namespace Pushq.Tests;

/// <summary>Runs only when PUSHQ_S3_ENDPOINT points at an S3 emulator (moto) or S3-compatible storage.</summary>
public sealed class S3FactAttribute : FactAttribute
{
    public S3FactAttribute()
    {
        if (string.IsNullOrEmpty(S3Env.Endpoint)) Skip = "PUSHQ_S3_ENDPOINT not set; skipping S3 tests";
    }
}

/// <summary>Needs both PUSHQ_BIN and PUSHQ_S3_ENDPOINT.</summary>
public sealed class S3IntegrationFactAttribute : FactAttribute
{
    public S3IntegrationFactAttribute()
    {
        if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("PUSHQ_BIN")))
            Skip = "PUSHQ_BIN not set; skipping integration tests";
        else if (string.IsNullOrEmpty(S3Env.Endpoint))
            Skip = "PUSHQ_S3_ENDPOINT not set; skipping S3 tests";
    }
}

internal static class S3Env
{
    public static string? Endpoint => Environment.GetEnvironmentVariable("PUSHQ_S3_ENDPOINT");

    // Path-style, region us-east-1, any credentials (moto).
    public static AmazonS3Client Client() => new(new BasicAWSCredentials("test", "test"), new AmazonS3Config
    {
        ServiceURL = Endpoint,
        ForcePathStyle = true,
        AuthenticationRegion = "us-east-1",
    });

    public static async Task<string> NewBucketAsync(IAmazonS3 s3)
    {
        var name = "pushq-dotnet-" + Guid.NewGuid().ToString("N").Substring(0, 12);
        await s3.PutBucketAsync(new PutBucketRequest { BucketName = name });
        return name;
    }

    public static async Task<List<string>> AllKeysAsync(IAmazonS3 s3, string bucket)
    {
        var keys = new List<string>();
        var req = new ListObjectsV2Request { BucketName = bucket };
        while (true)
        {
            var resp = await s3.ListObjectsV2Async(req);
            keys.AddRange((resp.S3Objects ?? new List<S3Object>()).Select(o => o.Key));
            if (resp.IsTruncated != true) return keys;
            req.ContinuationToken = resp.NextContinuationToken;
        }
    }
}

public class S3StoreTests
{
    private static byte[] B(string s) => Encoding.UTF8.GetBytes(s);

    [Fact]
    public void OptionsAreValidated()
    {
        using var s3 = new AmazonS3Client(new BasicAWSCredentials("test", "test"), new AmazonS3Config { ServiceURL = "http://127.0.0.1:1", ForcePathStyle = true });
        Assert.Equal("pushq/", new S3Store(s3, "bucket").Prefix);
        Assert.Equal("custom/", new S3Store(s3, "bucket", new S3StoreOptions { Prefix = "custom" }).Prefix);
        Assert.Equal("", new S3Store(s3, "bucket", new S3StoreOptions { Prefix = "" }).Prefix);
        Assert.Throws<ArgumentException>(() => new S3Store(s3, ""));
        Assert.Throws<ArgumentException>(() => new S3Store(s3, "bucket", new S3StoreOptions { ServerSideEncryption = "rot13" }));
        Assert.Throws<ArgumentException>(() => new S3Store(s3, "bucket", new S3StoreOptions { KmsKeyId = "k" }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new S3Store(s3, "bucket", new S3StoreOptions { MaxRecords = 0 }));
        new S3Store(s3, "bucket", new S3StoreOptions { ServerSideEncryption = "aws:kms", KmsKeyId = "alias/x" });
    }

    [S3Fact]
    public async Task PutGetListDelete()
    {
        using var s3 = S3Env.Client();
        var bucket = await S3Env.NewBucketAsync(s3);
        var store = new S3Store(s3, bucket, new S3StoreOptions { Prefix = "app1" });
        Assert.Empty(await store.ListAsync());
        Assert.Null(await store.GetAsync("k1"));
        await store.PutAsync("k1", B("one"));
        await store.PutAsync("k2", B("two"));
        await store.PutAsync("k1", B("uno"));
        Assert.Equal(new[] { "k1", "k2" }, (await store.ListAsync()).OrderBy(k => k));
        Assert.Equal("uno", Encoding.UTF8.GetString((await store.GetAsync("k1"))!));
        Assert.True(await store.TryClaimAsync("k1", "o1", TimeSpan.FromMinutes(1)));
        Assert.Equal(new[] { "app1/locks/k1.lock", "app1/pending/k1.json", "app1/pending/k2.json" }, (await S3Env.AllKeysAsync(s3, bucket)).OrderBy(k => k, StringComparer.Ordinal));
        var meta = await s3.GetObjectMetadataAsync(bucket, "app1/pending/k1.json");
        Assert.Equal("application/json", meta.Headers.ContentType);

        await store.DeleteAsync("k1");
        await store.DeleteAsync("k1"); // idempotent
        Assert.Equal(new[] { "app1/pending/k2.json" }, await S3Env.AllKeysAsync(s3, bucket));
        // Another prefix in the same bucket is another store.
        Assert.Empty(await new S3Store(s3, bucket).ListAsync());
    }

    [S3Fact]
    public async Task ListPaginates()
    {
        using var s3 = S3Env.Client();
        var bucket = await S3Env.NewBucketAsync(s3);
        var store = new S3Store(s3, bucket);
        var keys = Enumerable.Range(0, 1005).Select(i => "k" + i.ToString("D4")).ToList();
        using var gate = new SemaphoreSlim(16);
        await Task.WhenAll(keys.Select(async k =>
        {
            await gate.WaitAsync();
            try
            {
                await store.PutAsync(k, B("{}"));
            }
            finally
            {
                gate.Release();
            }
        }));
        Assert.Equal(keys, (await store.ListAsync()).OrderBy(k => k, StringComparer.Ordinal));
    }

    [S3Fact]
    public async Task ClaimTakeoverRelease()
    {
        using var s3 = S3Env.Client();
        var bucket = await S3Env.NewBucketAsync(s3);
        var store = new S3Store(s3, bucket);
        Assert.True(await store.TryClaimAsync("k", "o1", TimeSpan.FromMinutes(1)));
        Assert.False(await store.TryClaimAsync("k", "o2", TimeSpan.FromMinutes(1)));
        await store.ReleaseAsync("k", "o2"); // not the owner: kept
        Assert.False(await store.TryClaimAsync("k", "o2", TimeSpan.FromMinutes(1)));
        await store.ReleaseAsync("k", "o1");
        Assert.True(await store.TryClaimAsync("k", "o2", TimeSpan.FromMinutes(1)));
        await store.ReleaseAsync("k", "nobody");
        await store.ReleaseAsync("missing", "o1"); // no lock: fine

        // Expired locks are taken over (If-Match on the ETag), including the shared fixture lock.
        Assert.True(await store.TryClaimAsync("short", "o1", TimeSpan.FromMilliseconds(50)));
        await Task.Delay(100);
        Assert.True(await store.TryClaimAsync("short", "o2", TimeSpan.FromMinutes(1)));
        Assert.False(await store.TryClaimAsync("short", "o1", TimeSpan.FromMinutes(1)));
        await s3.PutObjectAsync(new PutObjectRequest { BucketName = bucket, Key = "pushq/locks/old.lock", InputStream = new System.IO.MemoryStream(FallbackFixtures.Lock) });
        Assert.True(await store.TryClaimAsync("old", "o3", TimeSpan.FromMinutes(1)));
        Assert.False(await store.TryClaimAsync("old", "3f6c2a9e8b7d4c1a", TimeSpan.FromMinutes(1)));
        // Held even by the same owner.
        Assert.False(await store.TryClaimAsync("old", "o3", TimeSpan.FromMinutes(1)));
        // A lock that isn't JSON counts as held for a lease after LastModified.
        await s3.PutObjectAsync(new PutObjectRequest { BucketName = bucket, Key = "pushq/locks/junk.lock", ContentBody = "{half-writ" });
        Assert.False(await store.TryClaimAsync("junk", "o1", TimeSpan.FromMinutes(1)));
        Assert.Empty(await store.ListAsync()); // locks aren't records
    }

    [S3Fact]
    public async Task MaxRecordsThrowsStoreFull()
    {
        using var s3 = S3Env.Client();
        var bucket = await S3Env.NewBucketAsync(s3);
        var store = new S3Store(s3, bucket, new S3StoreOptions { MaxRecords = 2 });
        await store.PutAsync("a", B("1"));
        await store.PutAsync("b", B("2"));
        await Assert.ThrowsAsync<StoreFullException>(() => store.PutAsync("c", B("3")));
        await store.PutAsync("a", B("replaced")); // replacing is allowed
        Assert.Equal("replaced", Encoding.UTF8.GetString((await store.GetAsync("a"))!));
    }

    [S3Fact]
    public async Task ServerSideEncryption()
    {
        using var s3 = S3Env.Client();
        var bucket = await S3Env.NewBucketAsync(s3);
        var store = new S3Store(s3, bucket, new S3StoreOptions { ServerSideEncryption = "AES256" });
        await store.PutAsync("k", B("secret"));
        Assert.True(await store.TryClaimAsync("k", "o", TimeSpan.FromMinutes(1)));
        var meta = await s3.GetObjectMetadataAsync(bucket, "pushq/pending/k.json");
        Assert.Equal(ServerSideEncryptionMethod.AES256, meta.ServerSideEncryptionMethod);
        Assert.Equal(ServerSideEncryptionMethod.AES256, (await s3.GetObjectMetadataAsync(bucket, "pushq/locks/k.lock")).ServerSideEncryptionMethod);
        Assert.Equal("secret", Encoding.UTF8.GetString((await store.GetAsync("k"))!));
    }
}
