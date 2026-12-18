using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;

namespace Pushq
{
    /// <summary>
    /// A fallback store in a local directory: one <c>&lt;key&gt;.json</c> file per record (mode 0600,
    /// written atomically) and <c>&lt;key&gt;.lock</c> files for claims. The directory is created with
    /// mode 0700. Several processes on one machine may share a directory. Not for serverless or
    /// ephemeral containers, whose disk disappears: use <c>Pushq.S3.S3Store</c> or your own store.
    /// </summary>
    public sealed class DirectoryStore : IFallbackStore
    {
        private const string RecordExt = ".json";
        private const string LockExt = ".lock";
        private static readonly TimeSpan TempMaxAge = TimeSpan.FromHours(1);
#if !NET7_0_OR_GREATER
        private static readonly bool IsWindows = RuntimeInformation.IsOSPlatform(OSPlatform.Windows);
#endif
        private static readonly RandomNumberGenerator Rng = RandomNumberGenerator.Create();
        private readonly object _limitLock = new object();

        /// <summary>
        /// Opens (creating it and missing parents with mode 0700) the directory <paramref name="path"/>.
        /// New records beyond <paramref name="maxRecords"/> records or <paramref name="maxBytes"/>
        /// total bytes throw <see cref="StoreFullException"/>; replacing a record is always allowed.
        /// </summary>
        public DirectoryStore(string path, int maxRecords = 10000, long maxBytes = 100L * 1024 * 1024)
        {
            if (string.IsNullOrEmpty(path)) throw new ArgumentException("path is required", nameof(path));
            if (maxRecords <= 0) throw new ArgumentOutOfRangeException(nameof(maxRecords), "must be positive");
            if (maxBytes <= 0) throw new ArgumentOutOfRangeException(nameof(maxBytes), "must be positive");
            Path = System.IO.Path.GetFullPath(path);
            MaxRecords = maxRecords;
            MaxBytes = maxBytes;
            CreateDirectory(Path);
        }

        /// <summary>The directory (absolute).</summary>
        public string Path { get; }
        /// <summary>Most records the store accepts.</summary>
        public int MaxRecords { get; }
        /// <summary>Most total bytes of records the store accepts.</summary>
        public long MaxBytes { get; }

        /// <inheritdoc/>
        public Task PutAsync(string key, byte[] data, CancellationToken ct = default)
        {
            if (data == null) throw new ArgumentNullException(nameof(data));
            var target = RecordPath(key);
            ct.ThrowIfCancellationRequested();
            lock (_limitLock)
            {
                if (!File.Exists(target))
                {
                    var count = 0;
                    long bytes = 0;
                    foreach (var f in RecordFiles())
                    {
                        count++;
                        try
                        {
                            bytes += new FileInfo(f).Length;
                        }
                        catch (IOException)
                        {
                            // deleted meanwhile
                        }
                    }
                    if (count + 1 > MaxRecords)
                        throw new StoreFullException($"pushq: fallback directory {Path} holds {count} records (max {MaxRecords})");
                    if (bytes + data.Length > MaxBytes)
                        throw new StoreFullException($"pushq: fallback directory {Path} would exceed {MaxBytes} bytes");
                }
                WriteAtomic(target, data);
            }
            return Task.CompletedTask;
        }

        /// <inheritdoc/>
        public Task<byte[]?> GetAsync(string key, CancellationToken ct = default)
        {
            var p = RecordPath(key);
            ct.ThrowIfCancellationRequested();
            return Task.FromResult(ReadOrNull(p));
        }

        /// <inheritdoc/>
        public Task<IReadOnlyList<string>> ListAsync(CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            CleanTempFiles();
            IReadOnlyList<string> keys = RecordFiles()
                .Select(f => System.IO.Path.GetFileNameWithoutExtension(f))
                .Where(IsValidKey)
                .OrderBy(k => k, StringComparer.Ordinal)
                .ToList();
            return Task.FromResult(keys);
        }

        /// <inheritdoc/>
        public Task DeleteAsync(string key, CancellationToken ct = default)
        {
            var p = RecordPath(key);
            ct.ThrowIfCancellationRequested();
            File.Delete(p);
            File.Delete(LockPath(key));
            return Task.CompletedTask;
        }

        /// <inheritdoc/>
        public Task<bool> TryClaimAsync(string key, string owner, TimeSpan lease, CancellationToken ct = default)
        {
            if (string.IsNullOrEmpty(owner)) throw new ArgumentException("owner is required", nameof(owner));
            var p = LockPath(key);
            ct.ThrowIfCancellationRequested();
            var data = FallbackLock.Create(owner, DateTimeOffset.UtcNow + lease);
            if (TryCreateNew(p, data)) return Task.FromResult(true);
            var existing = ReadOrNull(p);
            if (existing != null)
            {
                // Held (even by this owner) until it expires. A lock that isn't valid JSON
                // (e.g. a writer died mid-write) expires one lease after it was written.
                var expiresAt = FallbackLock.TryParse(existing, out _, out var exp)
                    ? exp
                    : new DateTimeOffset(File.GetLastWriteTimeUtc(p), TimeSpan.Zero) + FallbackLock.UnreadableLease;
                if (expiresAt > DateTimeOffset.UtcNow) return Task.FromResult(false);
            }
            // Missing (released meanwhile) or expired: take it over. Losing this race to
            // another process returns false; task-ID dedup protects correctness.
            if (existing != null) File.Delete(p);
            return Task.FromResult(TryCreateNew(p, data));
        }

        /// <inheritdoc/>
        public Task ReleaseAsync(string key, string owner, CancellationToken ct = default)
        {
            var p = LockPath(key);
            var existing = ReadOrNull(p);
            if (existing != null && FallbackLock.TryParse(existing, out var holder, out _) && holder == owner)
                File.Delete(p);
            return Task.CompletedTask;
        }

        // --- files ---

        private string RecordPath(string key) => System.IO.Path.Combine(Path, CheckKey(key) + RecordExt);

        private string LockPath(string key) => System.IO.Path.Combine(Path, CheckKey(key) + LockExt);

        private static string CheckKey(string key)
        {
            if (!IsValidKey(key)) throw new ArgumentException("pushq: invalid store key", nameof(key));
            return key;
        }

        // Keys are hex digests; allow a safe superset so they can never escape the directory.
        private static bool IsValidKey(string key)
            => !string.IsNullOrEmpty(key) && key.Length <= 200 && key[0] != '.'
               && key.All(c => (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_');

        private IEnumerable<string> RecordFiles()
            => Directory.EnumerateFiles(Path, "*" + RecordExt)
                .Where(f => !System.IO.Path.GetFileName(f).StartsWith(".", StringComparison.Ordinal)
                            && string.Equals(System.IO.Path.GetExtension(f), RecordExt, StringComparison.Ordinal));

        private static byte[]? ReadOrNull(string p)
        {
            try
            {
                return File.ReadAllBytes(p);
            }
            catch (FileNotFoundException)
            {
                return null;
            }
            catch (DirectoryNotFoundException)
            {
                return null;
            }
        }

        private static bool TryCreateNew(string p, byte[] data)
        {
            FileStream fs;
            try
            {
                fs = new FileStream(p, FileMode.CreateNew, FileAccess.Write, FileShare.None);
            }
            catch (IOException) when (File.Exists(p))
            {
                return false;
            }
            using (fs)
            {
                Chmod(p, 0x180); // 0600
                fs.Write(data, 0, data.Length);
                fs.Flush(true);
            }
            return true;
        }

        // Temp file in the same directory, fsync, rename over the target.
        private void WriteAtomic(string target, byte[] data)
        {
            var tmp = System.IO.Path.Combine(Path, "." + System.IO.Path.GetFileName(target) + "." + RandomHex() + ".tmp");
            try
            {
                using (var fs = new FileStream(tmp, FileMode.CreateNew, FileAccess.Write, FileShare.None))
                {
                    Chmod(tmp, 0x180); // 0600
                    fs.Write(data, 0, data.Length);
                    fs.Flush(true);
                }
#if NETCOREAPP3_0_OR_GREATER
                File.Move(tmp, target, overwrite: true);
#else
                try
                {
                    File.Move(tmp, target);
                }
                catch (IOException) when (File.Exists(target))
                {
                    File.Replace(tmp, target, null);
                }
#endif
            }
            catch
            {
                try
                {
                    File.Delete(tmp);
                }
                catch (IOException)
                {
                }
                throw;
            }
        }

        private void CleanTempFiles()
        {
            try
            {
                foreach (var f in Directory.EnumerateFiles(Path, ".*.tmp"))
                {
                    try
                    {
                        if (DateTime.UtcNow - File.GetLastWriteTimeUtc(f) > TempMaxAge) File.Delete(f);
                    }
                    catch (IOException)
                    {
                    }
                    catch (UnauthorizedAccessException)
                    {
                    }
                }
            }
            catch (IOException)
            {
                // opportunistic
            }
        }

        private static string RandomHex()
        {
            var b = new byte[8];
            lock (Rng) Rng.GetBytes(b);
            return BitConverter.ToString(b).Replace("-", "").ToLowerInvariant();
        }

        private static void CreateDirectory(string path)
        {
            var missing = new Stack<string>();
            for (var d = path; !string.IsNullOrEmpty(d) && !Directory.Exists(d); d = System.IO.Path.GetDirectoryName(d)!)
                missing.Push(d);
            while (missing.Count > 0)
            {
                var d = missing.Pop();
                Directory.CreateDirectory(d);
                Chmod(d, 0x1C0); // 0700
            }
        }

        private static void Chmod(string path, int mode)
        {
#if NET7_0_OR_GREATER
            if (OperatingSystem.IsWindows()) return;
            File.SetUnixFileMode(path, (UnixFileMode)mode);
#else
            if (IsWindows) return;
            int rc;
            try
            {
                rc = NativeChmod(path, mode);
            }
            catch (Exception e) when (e is DllNotFoundException || e is EntryPointNotFoundException)
            {
                return; // no libc: not a POSIX platform we can set modes on
            }
            if (rc != 0) throw new IOException($"pushq: chmod {path} failed (errno {Marshal.GetLastWin32Error()})");
#endif
        }

#if !NET7_0_OR_GREATER
        [DllImport("libc", EntryPoint = "chmod", SetLastError = true)]
        private static extern int NativeChmod([MarshalAs(UnmanagedType.LPStr)] string path, int mode);
#endif
    }
}
