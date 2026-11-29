using System.Buffers;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using Beskar.Networking.Abstractions.Backoffs;
using Beskar.Networking.Abstractions.Enums;
using Beskar.Networking.Abstractions.Extensions;
using Beskar.Networking.Abstractions.Interfaces;
using Beskar.Networking.Abstractions.Interfaces.Misc;
using Beskar.Networking.Abstractions.Models;
using Beskar.Networking.Abstractions.Telemetry;
using Beskar.Networking.Abstractions.Threading;

namespace Beskar.Networking.Transports.Common.Tests;

public class StatsTrackingPipeAndAbstractionEdgeTests
{
   private sealed class DuplexPair(Pipe readPipe, Pipe writePipe) : IDuplexPipe
   {
      public PipeReader Input => readPipe.Reader;
      public PipeWriter Output => writePipe.Writer;
   }

   private sealed class MinimalNetworkStream : INetworkStream
   {
      public long StreamId => 1;
      public INetworkSession Session => null!;
      public NetworkStreamDirection Direction => NetworkStreamDirection.Bidirectional;
      public IDuplexPipe Transport { get; set; } = null!;
      public NetworkStats Stats { get; set; }
      public DateTimeOffset CreatedAt { get; } = DateTimeOffset.UtcNow;

      public ValueTask<LockReleaser> AcquireWriterLock(CancellationToken cancellationToken = default) =>
         ValueTask.FromResult(default(LockReleaser));

      public ValueTask DisposeAsync() => ValueTask.CompletedTask;
   }

   [Test]
   public async Task StatsTrackingDuplexPipe_NullCtorArgs_ThrowArgumentNullException()
   {
      var pipe = new DuplexPair(new Pipe(), new Pipe());
      var stream = new MinimalNetworkStream();

      await Assert.That(() => new StatsTrackingDuplexPipe(null!, stream)).Throws<ArgumentNullException>();
      await Assert.That(() => new StatsTrackingDuplexPipe(pipe, null!)).Throws<ArgumentNullException>();
   }

   [Test]
   public async Task INetworkStream_DefaultIncrementMethods_UpdateCountersAndTimestamps()
   {
      INetworkStream stream = new MinimalNetworkStream();
      var before = DateTimeOffset.UtcNow;

      stream.IncrementBytesReceived(128);
      stream.IncrementBytesReceived(64);
      stream.IncrementBytesSent(256);

      await Assert.That(stream.Stats.BytesReceived).IsEqualTo(192);
      await Assert.That(stream.Stats.BytesSent).IsEqualTo(256);
      await Assert.That(stream.Stats.LastReceivedTimestamp).IsNotNull();
      await Assert.That(stream.Stats.LastSentTimestamp).IsNotNull();
      await Assert.That(stream.Stats.LastReceivedTimestamp!.Value >= before).IsTrue();
      await Assert.That(stream.Stats.LastSentTimestamp!.Value >= before).IsTrue();
   }

   [Test]
   public async Task StatsTrackingDuplexPipe_PartialZeroTryReadAndMultiSegmentAdvance_TracksExactBytesWithoutDoubleCounting()
   {
      // Use small segment size so writing 100 bytes produces a multi-segment ReadOnlySequence<byte>
      var readPipe = new Pipe(new PipeOptions(minimumSegmentSize: 16, useSynchronizationContext: false));
      var writePipe = new Pipe(new PipeOptions(useSynchronizationContext: false));
      var stream = new MinimalNetworkStream();
      var tracked = new StatsTrackingDuplexPipe(new DuplexPair(readPipe, writePipe), stream);

      // 1. Write 10 bytes, zero-byte AdvanceTo(Start, End) should NOT increment BytesReceived
      await readPipe.Writer.WriteAsync(new byte[10]);
      var r1 = await tracked.Input.ReadAsync();
      tracked.Input.AdvanceTo(r1.Buffer.Start, r1.Buffer.End);
      await Assert.That(stream.Stats.BytesReceived).IsEqualTo(0);

      // 2. Write 5 more bytes -> ReadAsync returns 15 bytes; partial consume 4 (examined=pos4)
      await readPipe.Writer.WriteAsync(new byte[5]);
      var r2 = await tracked.Input.ReadAsync();
      await Assert.That(r2.Buffer.Length).IsEqualTo(15);

      var pos4 = r2.Buffer.GetPosition(4);
      tracked.Input.AdvanceTo(pos4, pos4);
      await Assert.That(stream.Stats.BytesReceived).IsEqualTo(4);

      // 3. TryRead picks up remaining 11 bytes; partial consume 5 with examined=End, then write 2 more bytes
      var hasTryRead = tracked.Input.TryRead(out var r3);
      await Assert.That(hasTryRead).IsTrue();
      await Assert.That(r3.Buffer.Length).IsEqualTo(11);
      var pos5 = r3.Buffer.GetPosition(5);
      tracked.Input.AdvanceTo(pos5, r3.Buffer.End);
      await Assert.That(stream.Stats.BytesReceived).IsEqualTo(9);

      // Next ReadAsync delivers the 6 unconsumed + 2 new = 8 bytes without double-counting prior 9 bytes
      await readPipe.Writer.WriteAsync(new byte[2]);
      var r4 = await tracked.Input.ReadAsync();
      await Assert.That(r4.Buffer.Length).IsEqualTo(8);
      tracked.Input.AdvanceTo(r4.Buffer.End);
      await Assert.That(stream.Stats.BytesReceived).IsEqualTo(17);

      // 4. Multi-segment ReadOnlySequence<byte>
      for (var i = 0; i < 4; i++)
      {
         var mem = readPipe.Writer.GetMemory(20);
         readPipe.Writer.Advance(20);
      }

      await readPipe.Writer.FlushAsync();
      var rMulti = await tracked.Input.ReadAsync();
      await Assert.That(rMulti.Buffer.IsSingleSegment).IsFalse();
      await Assert.That(rMulti.Buffer.Length).IsEqualTo(80);
      tracked.Input.AdvanceTo(rMulti.Buffer.End);
      await Assert.That(stream.Stats.BytesReceived).IsEqualTo(97);
   }

   [Test]
   [Timeout(5000)]
   public async Task StatsTrackingDuplexPipe_CancelCompleteAndWriterDelegation_WorkCorrectly(CancellationToken ct)
   {
      var readPipe = new Pipe(new PipeOptions(useSynchronizationContext: false));
      var writePipe = new Pipe(new PipeOptions(pauseWriterThreshold: 16, resumeWriterThreshold: 8, useSynchronizationContext: false));
      var stream = new MinimalNetworkStream();
      var tracked = new StatsTrackingDuplexPipe(new DuplexPair(readPipe, writePipe), stream);

      // CancelPendingRead cancels pending ReadAsync
      var readTask = tracked.Input.ReadAsync(ct).AsTask();
      tracked.Input.CancelPendingRead();
      var canceledRead = await readTask.WaitAsync(TimeSpan.FromSeconds(2), ct);
      await Assert.That(canceledRead.IsCanceled).IsTrue();

      // Complete(ex) on reader clears buffer and forwards error to the underlying writer
      await readPipe.Writer.WriteAsync(new byte[] { 1, 2, 3 }, ct);
      _ = await tracked.Input.ReadAsync(ct);
      var readerErr = new InvalidOperationException("reader failed");
      tracked.Input.Complete(readerErr);
      await Assert.That(async () => await readPipe.Writer.FlushAsync(ct))
         .Throws<InvalidOperationException>();

      // Writer GetSpan / GetMemory + Advance tracks BytesSent
      var span = tracked.Output.GetSpan(8);
      span[..8].Fill(0xAA);
      tracked.Output.Advance(8);

      var mem = tracked.Output.GetMemory(12);
      mem.Span[..12].Fill(0xBB);
      tracked.Output.Advance(12);
      await Assert.That(stream.Stats.BytesSent).IsEqualTo(20);

      // Flush exceeds pauseWriterThreshold (16) -> CancelPendingFlush cancels it
      var flushTask = tracked.Output.FlushAsync(ct).AsTask();
      tracked.Output.CancelPendingFlush();
      var flushRes = await flushTask.WaitAsync(TimeSpan.FromSeconds(2), ct);
      await Assert.That(flushRes.IsCanceled).IsTrue();

      // Complete(ex) on writer propagates error to reader of writePipe
      var writerErr = new IOException("writer failed");
      tracked.Output.Complete(writerErr);
      await Assert.That(async () => await writePipe.Reader.ReadAsync(ct))
         .Throws<IOException>();
   }

   [Test]
   public async Task LinearConstantAndExponentialBackoff_EdgeCasesAndProgressions()
   {
      var linear = new LinearBackoffPolicy(TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(50));
      await Assert.That(linear.InitialDelay).IsEqualTo(TimeSpan.FromMilliseconds(100));
      await Assert.That(linear.Increment).IsEqualTo(TimeSpan.FromMilliseconds(50));
      await Assert.That(linear.GetNextDelay(1)).IsEqualTo(TimeSpan.FromMilliseconds(100));
      await Assert.That(linear.GetNextDelay(2)).IsEqualTo(TimeSpan.FromMilliseconds(150));
      await Assert.That(linear.GetNextDelay(4)).IsEqualTo(TimeSpan.FromMilliseconds(250));

      var constant = new ConstantBackoffPolicy(TimeSpan.FromMilliseconds(250));
      await Assert.That(constant.ConstantDelay).IsEqualTo(TimeSpan.FromMilliseconds(250));
      await Assert.That(constant.GetNextDelay(1)).IsEqualTo(TimeSpan.FromMilliseconds(250));
      await Assert.That(constant.GetNextDelay(10)).IsEqualTo(TimeSpan.FromMilliseconds(250));

      var exp = new ExponentialBackoffPolicy(TimeSpan.FromMilliseconds(100));
      await Assert.That(exp.InitialDelay).IsEqualTo(TimeSpan.FromMilliseconds(100));
      await Assert.That(exp.GetNextDelay(-5)).IsEqualTo(TimeSpan.FromMilliseconds(100)); // clamped to 1
      await Assert.That(exp.GetNextDelay(0)).IsEqualTo(TimeSpan.FromMilliseconds(100));  // clamped to 1
      await Assert.That(exp.GetNextDelay(1)).IsEqualTo(TimeSpan.FromMilliseconds(100));
      await Assert.That(exp.GetNextDelay(2)).IsEqualTo(TimeSpan.FromMilliseconds(200));
      await Assert.That(exp.GetNextDelay(3)).IsEqualTo(TimeSpan.FromMilliseconds(400));

      var negExp = new ExponentialBackoffPolicy(TimeSpan.FromMilliseconds(-500));
      await Assert.That(negExp.GetNextDelay(1)).IsEqualTo(TimeSpan.Zero);
      await Assert.That(negExp.GetNextDelay(5)).IsEqualTo(TimeSpan.Zero);
   }

   [Test]
   public async Task JitterBackoffPolicyAndExtensions_EdgeCasesAndClamping()
   {
      await Assert.That(() => new JitterBackoffPolicy(null!)).Throws<ArgumentNullException>();
      await Assert.That(() => ((IBackoffPolicy)null!).WithJitter()).Throws<ArgumentNullException>();
      await Assert.That(() => ((IBackoffPolicy)null!).WithFullJitter()).Throws<ArgumentNullException>();
      await Assert.That(() => ((IBackoffPolicy)null!).WithEqualJitter()).Throws<ArgumentNullException>();

      var inner = new ConstantBackoffPolicy(TimeSpan.FromSeconds(10));

      // JitterFactor clamped to [0, 1]
      var lowFactor = new JitterBackoffPolicy(inner, JitterMode.Proportional, jitterFactor: -0.5);
      var highFactor = new JitterBackoffPolicy(inner, JitterMode.Proportional, jitterFactor: 2.5, randomProvider: () => 0.0);
      await Assert.That(lowFactor.JitterFactor).IsEqualTo(0.0);
      await Assert.That(highFactor.JitterFactor).IsEqualTo(1.0);
      await Assert.That(highFactor.InnerPolicy).IsSameReferenceAs(inner);
      // Proportional factor=1, r=0 -> 1 + (-1)*1 = 0, never negative
      await Assert.That(highFactor.GetNextDelay(1)).IsEqualTo(TimeSpan.Zero);

      // baseDelay <= 0 returns Zero
      var zeroBase = new JitterBackoffPolicy(new ConstantBackoffPolicy(TimeSpan.Zero), JitterMode.Full, randomProvider: () => 0.5);
      var negBase = new JitterBackoffPolicy(new ConstantBackoffPolicy(TimeSpan.FromSeconds(-2)), JitterMode.Equal, randomProvider: () => 0.5);
      await Assert.That(zeroBase.GetNextDelay(1)).IsEqualTo(TimeSpan.Zero);
      await Assert.That(negBase.GetNextDelay(1)).IsEqualTo(TimeSpan.Zero);

      // Random values clamped to [0, 1]
      var belowZeroRnd = new JitterBackoffPolicy(inner, JitterMode.Full, randomProvider: () => -5.0);
      var aboveOneRnd = new JitterBackoffPolicy(inner, JitterMode.Full, randomProvider: () => 5.0);
      await Assert.That(belowZeroRnd.GetNextDelay(1)).IsEqualTo(TimeSpan.Zero);
      await Assert.That(aboveOneRnd.GetNextDelay(1)).IsEqualTo(TimeSpan.FromSeconds(10));

      // Invalid JitterMode enum falls back to baseDelay
      var invalidMode = new JitterBackoffPolicy(inner, (JitterMode)99, randomProvider: () => 0.5);
      await Assert.That(invalidMode.GetNextDelay(1)).IsEqualTo(TimeSpan.FromSeconds(10));
   }

   [Test]
   public async Task DecorrelatedJitterBackoffPolicy_EdgeCasesResetsCapsAndNoOverflow()
   {
      // initialDelay <= 0 defaults to 100ms; maxDelay < initialDelay clamps to initialDelay
      var defaults = new DecorrelatedJitterBackoffPolicy(TimeSpan.Zero, TimeSpan.FromMilliseconds(20), randomProvider: () => 1.0);
      await Assert.That(defaults.InitialDelay).IsEqualTo(TimeSpan.FromMilliseconds(100));
      await Assert.That(defaults.MaxDelay).IsEqualTo(TimeSpan.FromMilliseconds(100));
      await Assert.That(defaults.GetNextDelay(1)).IsEqualTo(TimeSpan.FromMilliseconds(100));

      var negInitial = new DecorrelatedJitterBackoffPolicy(TimeSpan.FromMilliseconds(-5), TimeSpan.FromSeconds(1), randomProvider: () => 0.0);
      await Assert.That(negInitial.InitialDelay).IsEqualTo(TimeSpan.FromMilliseconds(100));
      await Assert.That(negInitial.GetNextDelay(1)).IsEqualTo(TimeSpan.FromMilliseconds(100)); // r=0 returns initial

      // Max cap reached & attempt <= 1 resets _lastDelay
      var capped = new DecorrelatedJitterBackoffPolicy(TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(500), randomProvider: () => 1.0);
      var d1 = capped.GetNextDelay(1); // min(500, 300) = 300
      var d2 = capped.GetNextDelay(2); // min(500, 900) = 500 (cap reached)
      var dReset = capped.GetNextDelay(1); // resets _lastDelay to 100 -> 300
      var dResetZero = capped.GetNextDelay(0); // attempt <= 1 also resets -> 300

      await Assert.That(d1).IsEqualTo(TimeSpan.FromMilliseconds(300));
      await Assert.That(d2).IsEqualTo(TimeSpan.FromMilliseconds(500));
      await Assert.That(dReset).IsEqualTo(TimeSpan.FromMilliseconds(300));
      await Assert.That(dResetZero).IsEqualTo(TimeSpan.FromMilliseconds(300));

      // TimeSpan.MaxValue must not overflow long multiplication
      var huge = new DecorrelatedJitterBackoffPolicy(TimeSpan.FromHours(1), TimeSpan.MaxValue, randomProvider: () => 1.0);
      await Assert.That(() =>
      {
         for (var i = 1; i <= 50; i++)
         {
            _ = huge.GetNextDelay(i);
         }
      }).ThrowsNothing();
   }

   // ==================== NetworkPropertyStore Edge Cases ====================

   [Test]
   public async Task NetworkPropertyStore_NullValuesTypeOverwritePreSetOperationsAndPolymorphicLookup()
   {
      var store = new NetworkPropertyStore();

      // Remove and Clear before first Set should not allocate or throw
      await Assert.That(store.Remove("missing")).IsFalse();
      store.Clear();
      await Assert.That(store.AllProperties.Count).IsEqualTo(0);

      // Storing null for nullable reference type
      store.Set<string?>("null-str", null);
      await Assert.That(store.TryGet<string?>("null-str", out var nullStr)).IsTrue();
      await Assert.That(nullStr).IsNull();
      await Assert.That(store.TryGet<int>("null-str", out var nonNullInt)).IsFalse();
      await Assert.That(nonNullInt).IsEqualTo(0);

      // Storing null for Nullable<int>
      store.Set<int?>("null-int", null);
      await Assert.That(store.TryGet<int?>("null-int", out var nullableInt)).IsTrue();
      await Assert.That(nullableInt).IsNull();

      // Overwriting with a different type
      store.Set("poly", "text-value");
      await Assert.That(store.TryGet<object>("poly", out var asObj)).IsTrue();
      await Assert.That(asObj).IsEqualTo("text-value");

      store.Set("poly", 123);
      await Assert.That(store.TryGet<string>("poly", out _)).IsFalse();
      await Assert.That(store.TryGet<int>("poly", out var overwritten)).IsTrue();
      await Assert.That(overwritten).IsEqualTo(123);
   }

   // ==================== DisposableExtensions Edge Cases ====================

   private sealed class DualDisposable : IAsyncDisposable, IDisposable
   {
      public int AsyncDisposeCount { get; private set; }
      public int SyncDisposeCount { get; private set; }

      public ValueTask DisposeAsync()
      {
         AsyncDisposeCount++;
         return ValueTask.CompletedTask;
      }

      public void Dispose()
      {
         SyncDisposeCount++;
      }
   }

   private sealed class ThrowingSyncDisposable(Action? onDispose = null) : IDisposable
   {
      public int DisposeCount { get; private set; }

      public void Dispose()
      {
         DisposeCount++;
         onDispose?.Invoke();
      }
   }

   [Test]
   public async Task DisposeAllAsync_DualDisposableThrowingSyncNullsNonDisposablesAndEmpty()
   {
      var dual = new DualDisposable();
      var throwingSync = new ThrowingSyncDisposable(() => throw new InvalidOperationException("sync boom"));
      var afterThrowing = new ThrowingSyncDisposable();

      var mixed = new object?[] { null, "non-disposable", 42, dual, throwingSync, afterThrowing };
      await mixed.DisposeAllAsync();

      // Dual disposable must call ONLY DisposeAsync
      await Assert.That(dual.AsyncDisposeCount).IsEqualTo(1);
      await Assert.That(dual.SyncDisposeCount).IsEqualTo(0);
      // Throwing sync disposable is swallowed and remaining items are still disposed
      await Assert.That(throwingSync.DisposeCount).IsEqualTo(1);
      await Assert.That(afterThrowing.DisposeCount).IsEqualTo(1);

      // Empty collection is a safe no-op
      await Array.Empty<IDisposable>().DisposeAllAsync();
   }

   // ==================== TransportMetrics Tags & Stream Counters ====================

   [Test]
   [Arguments(TransportKind.Unknown, "unknown")]
   [Arguments(TransportKind.Tcp, "tcp")]
   [Arguments(TransportKind.WebSocket, "websocket")]
   [Arguments(TransportKind.Quic, "quic")]
   [Arguments(TransportKind.Udp, "udp")]
   [Arguments(TransportKind.NamedPipe, "namedpipe")]
   [Arguments(TransportKind.UnixDomainSocket, "unixdomainsocket")]
   [Arguments(TransportKind.Memory, "memory")]
   [Arguments((TransportKind)(-1), "unknown")]
   [Arguments((TransportKind)99, "unknown")]
   public async Task TransportMetrics_GetTransportTags_MapsAllKindsAndFallsBackToUnknown(TransportKind kind, string expectedTag)
   {
      var tags = TransportMetrics.GetTransportTags(kind);
      var tagKey = tags[0].Key;
      var tagVal = tags[0].Value;
      var tagLen = tags.Length;

      await Assert.That(tagLen).IsEqualTo(1);
      await Assert.That(tagKey).IsEqualTo("transport");
      await Assert.That(tagVal).IsEqualTo(expectedTag);
   }

   [Test]
   [NotInParallel]
   public async Task TransportMetrics_VerifiesTagsAndStreamOpenedClosedCounters()
   {
      long streamsOpened = 0;
      long streamsClosed = 0;
      string? openedTransportTag = null;
      string? closedTransportTag = null;
      string? failedTransportTag = null;
      string? failedReasonTag = null;
      string? tlsFailureTag = null;
      string? wsFailureTag = null;

      using var listener = new MeterListener();
      listener.InstrumentPublished = (instrument, meterListener) =>
      {
         if (instrument.Meter.Name == TransportMetrics.MeterName)
         {
            meterListener.EnableMeasurementEvents(instrument);
         }
      };
      listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
      {
         switch (instrument.Name)
         {
            case "beskar.transport.streams.opened":
               Interlocked.Add(ref streamsOpened, measurement);
               foreach (var kv in tags)
               {
                  if (kv.Key == "transport") openedTransportTag = kv.Value?.ToString();
               }
               break;
            case "beskar.transport.streams.closed":
               Interlocked.Add(ref streamsClosed, measurement);
               foreach (var kv in tags)
               {
                  if (kv.Key == "transport") closedTransportTag = kv.Value?.ToString();
               }
               break;
            case "beskar.transport.connections.failed":
               foreach (var kv in tags)
               {
                  if (kv.Key == "transport") failedTransportTag = kv.Value?.ToString();
                  if (kv.Key == "failure") failedReasonTag = kv.Value?.ToString();
               }
               break;
            case "beskar.transport.tls.handshake.failures":
               foreach (var kv in tags)
               {
                  if (kv.Key == "failure") tlsFailureTag = kv.Value?.ToString();
               }
               break;
            case "beskar.transport.ws.handshake.failures":
               foreach (var kv in tags)
               {
                  if (kv.Key == "failure") wsFailureTag = kv.Value?.ToString();
               }
               break;
         }
      });
      listener.Start();

      TransportMetrics.RecordStreamOpened(TransportKind.Quic);
      TransportMetrics.RecordStreamClosed(TransportKind.Quic);
      TransportMetrics.RecordConnectionFailed(TransportKind.NamedPipe, "PipeBusy");
      TransportMetrics.RecordTlsHandshakeFailure("ExpiredCert");
      TransportMetrics.RecordWsHandshakeFailure("InvalidKey");

      await Assert.That(Volatile.Read(ref streamsOpened)).IsGreaterThanOrEqualTo(1);
      await Assert.That(Volatile.Read(ref streamsClosed)).IsGreaterThanOrEqualTo(1);
      await Assert.That(openedTransportTag).IsEqualTo("quic");
      await Assert.That(closedTransportTag).IsEqualTo("quic");
      await Assert.That(failedTransportTag).IsEqualTo("namedpipe");
      await Assert.That(failedReasonTag).IsEqualTo("PipeBusy");
      await Assert.That(tlsFailureTag).IsEqualTo("ExpiredCert");
      await Assert.That(wsFailureTag).IsEqualTo("InvalidKey");
   }
}
