using System;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Threading;

namespace Pushq
{
    /// <summary>
    /// How the client retries calls that fail because of pushq or the network
    /// (connection errors, timeouts, 429, 502/503/504, and 500 where it's safe).
    /// Retries are on by default; set <see cref="PushqClientOptions.Retry"/> to
    /// <see cref="None"/> (or null, or a zero <see cref="MaxElapsed"/>) to turn them off.
    /// </summary>
    public sealed class RetryOptions
    {
        /// <summary>
        /// Total time budget for a call, including waits between attempts. Default 30 seconds.
        /// No retry starts if it would end after this. <see cref="TimeSpan.Zero"/> disables retries.
        /// </summary>
        public TimeSpan MaxElapsed { get; set; } = TimeSpan.FromSeconds(30);
        /// <summary>Upper bound of the first backoff wait (full jitter). Default 0.5 seconds.</summary>
        public TimeSpan InitialDelay { get; set; } = TimeSpan.FromMilliseconds(500);
        /// <summary>Upper bound of any backoff wait. Default 10 seconds. A server's Retry-After is honoured even if longer.</summary>
        public TimeSpan MaxDelay { get; set; } = TimeSpan.FromSeconds(10);

        /// <summary>Retries disabled: every call makes exactly one attempt.</summary>
        public static RetryOptions None => new RetryOptions { MaxElapsed = TimeSpan.Zero };

        internal RetryOptions Snapshot()
        {
            if (InitialDelay < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(InitialDelay), "must not be negative");
            if (MaxDelay < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(MaxDelay), "must not be negative");
            return new RetryOptions { MaxElapsed = MaxElapsed, InitialDelay = InitialDelay, MaxDelay = MaxDelay };
        }
    }

    // Which failures a call may be retried on.
    internal enum RetryClass
    {
        // Transport errors, timeouts, 429, 500, 502, 503, 504.
        Safe,
        // Only failures where the request never reached the server (connection
        // refused, DNS), plus 429: the call is not idempotent.
        NotSent,
    }

    internal static class RetryPolicy
    {
        private static readonly Random Jitter = new Random();

        internal static bool RetryableStatus(int status, RetryClass cls)
        {
            if (status == 429) return true; // rejected before it ran
            if (cls == RetryClass.NotSent) return false;
            return status == 500 || status == 502 || status == 503 || status == 504;
        }

        // Transport failures the caller didn't cause: connection and I/O errors,
        // and the per-attempt timeout (a cancellation the caller didn't ask for).
        internal static bool IsTransport(Exception e, CancellationToken ct)
            => e is HttpRequestException || e is IOException
               || (e is OperationCanceledException && !ct.IsCancellationRequested);

        // True when the request can't have reached the server: the connection
        // was refused or the host name didn't resolve.
        internal static bool DefinitelyNotSent(Exception e)
        {
            for (var x = e; x != null; x = x.InnerException)
            {
#if NET8_0_OR_GREATER
                if (x is HttpRequestException hre
                    && (hre.HttpRequestError == HttpRequestError.NameResolutionError
                        || hre.HttpRequestError == HttpRequestError.ConnectionError))
                    return true;
#endif
                if (x is SocketException se)
                {
                    switch (se.SocketErrorCode)
                    {
                        case SocketError.ConnectionRefused:
                        case SocketError.HostNotFound:
                        case SocketError.NoData:
                        case SocketError.TryAgain:
                            return true;
                    }
                }
                if (x is WebException we
                    && (we.Status == WebExceptionStatus.ConnectFailure || we.Status == WebExceptionStatus.NameResolutionFailure))
                    return true;
            }
            return false;
        }

        // Full jitter: random(0, min(max, initial * 2^retry)).
        internal static TimeSpan Backoff(RetryOptions o, int retry)
        {
            var capMs = Math.Min(o.MaxDelay.TotalMilliseconds, o.InitialDelay.TotalMilliseconds * Math.Pow(2, Math.Min(retry, 62)));
            double r;
            lock (Jitter) r = Jitter.NextDouble();
            return TimeSpan.FromMilliseconds(r * capMs);
        }

        internal static TimeSpan? RetryAfter(RetryConditionHeaderValue? h, DateTimeOffset now)
        {
            if (h == null) return null;
            if (h.Delta != null) return h.Delta.Value < TimeSpan.Zero ? TimeSpan.Zero : h.Delta.Value;
            if (h.Date != null)
            {
                var d = h.Date.Value - now;
                return d < TimeSpan.Zero ? TimeSpan.Zero : d;
            }
            return null;
        }
    }

    // RFC 9562 UUIDv7 strings in the server's format (lowercase, hyphenated).
    // Guid.CreateVersion7 is .NET 9+ only, and this library targets netstandard2.0.
    internal static class Uuid7
    {
        private static readonly RandomNumberGenerator Rng = RandomNumberGenerator.Create();

        internal static string NewString() => NewString(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

        internal static string NewString(long unixMs)
        {
            var b = new byte[16];
            Rng.GetBytes(b);
            b[0] = (byte)(unixMs >> 40);
            b[1] = (byte)(unixMs >> 32);
            b[2] = (byte)(unixMs >> 24);
            b[3] = (byte)(unixMs >> 16);
            b[4] = (byte)(unixMs >> 8);
            b[5] = (byte)unixMs;
            b[6] = (byte)((b[6] & 0x0F) | 0x70); // version 7
            b[8] = (byte)((b[8] & 0x3F) | 0x80); // variant 10
            var hex = new char[36];
            var j = 0;
            for (var i = 0; i < 16; i++)
            {
                if (i == 4 || i == 6 || i == 8 || i == 10) hex[j++] = '-';
                hex[j++] = HexDigit(b[i] >> 4);
                hex[j++] = HexDigit(b[i] & 0xF);
            }
            return new string(hex);
        }

        private static char HexDigit(int v) => (char)(v < 10 ? '0' + v : 'a' + v - 10);
    }
}
