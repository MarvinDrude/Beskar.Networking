using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using Beskar.Networking.Transports.Common.Options;
using Beskar.Networking.Transports.Common.Pipelines;
using Beskar.Networking.Transports.Common.Settings;
using Beskar.Networking.Transports.Common.Sockets;
using Beskar.Networking.Transports.Common.Streams;

namespace Beskar.Networking.Transports.Common.Tests;

[NotInParallel]
public class OptionsSocketAndStreamConnectionTests
{
   private sealed class TrackingMemoryPool : MemoryPool<byte>
   {
      public int DisposeCount { get; private set; }
      public override int MaxBufferSize => 4096;
      public override IMemoryOwner<byte> Rent(int minBufferSize = -1) => MemoryPool<byte>.Shared.Rent(minBufferSize);

      protected override void Dispose(bool disposing)
      {
         DisposeCount++;
      }
   }

   private static async Task<(Socket Client, Socket Server)> CreateLoopbackSocketPairAsync(CancellationToken ct)
   {
      using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
      listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
      listener.Listen(1);

      var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
      var acceptTask = listener.AcceptAsync(ct).AsTask();
      await client.ConnectAsync(listener.LocalEndPoint!, ct);
      var server = await acceptTask;

      return (client, server);
   }

   private static async Task<byte[]> ReadExactAsync(PipeReader reader, int count, CancellationToken ct)
   {
      var result = new byte[count];
      var offset = 0;
      while (offset < count)
      {
         var readResult = await reader.ReadAsync(ct);
         var buffer = readResult.Buffer;
         var toCopy = (int)Math.Min(buffer.Length, count - offset);
         if (toCopy > 0)
         {
            buffer.Slice(0, toCopy).CopyTo(result.AsSpan(offset));
            offset += toCopy;
            reader.AdvanceTo(buffer.GetPosition(toCopy));
         }
         else
         {
            reader.AdvanceTo(buffer.End);
            if (readResult.IsCompleted) break;
         }
      }

      return result;
   }

   // ==================== BaseQueueSettings & TransportOptions & SharedTransportMemoryPool ====================

   [Test]
   public async Task BaseQueueSettings_Dispose_RespectsOwnsMemoryPoolAndIsIdempotent()
   {
      var ownedPool = new TrackingMemoryPool();
      var owningSettings = new BaseQueueSettings
      {
         ReceiveOptions = PipeOptions.Default,
         SendOptions = PipeOptions.Default,
         MemoryPool = ownedPool,
         OwnsMemoryPool = true
      };

      owningSettings.Dispose();
      owningSettings.Dispose(); // idempotent double dispose
      await Assert.That(ownedPool.DisposeCount).IsEqualTo(1);

      var sharedPool = new TrackingMemoryPool();
      var nonOwningSettings = new BaseQueueSettings
      {
         ReceiveOptions = PipeOptions.Default,
         SendOptions = PipeOptions.Default,
         MemoryPool = sharedPool,
         OwnsMemoryPool = false
      };

      nonOwningSettings.Dispose();
      nonOwningSettings.Dispose();
      await Assert.That(sharedPool.DisposeCount).IsEqualTo(0);
   }

   [Test]
   public async Task SocketAndStreamTransportOptions_CreateQueueSettings_CoversDefaultsExplicitAndNullThresholds()
   {
      // SocketTransportOptions defaults
      var socketDefaults = new SocketTransportOptions();
      using var sDefaultQ = socketDefaults.CreateQueueSettings();
      await Assert.That(sDefaultQ.OwnsMemoryPool).IsFalse();
      await Assert.That(sDefaultQ.PipeScheduler).IsNotNull();
      await Assert.That(sDefaultQ.ReceiveOptions.PauseWriterThreshold).IsEqualTo(1024L * 1024);
      await Assert.That(sDefaultQ.ReceiveOptions.ResumeWriterThreshold).IsEqualTo(512L * 1024);
      await Assert.That(sDefaultQ.SendOptions.PauseWriterThreshold).IsEqualTo(64L * 1024);
      await Assert.That(sDefaultQ.SendOptions.ResumeWriterThreshold).IsEqualTo(32L * 1024);

      // SocketTransportOptions explicit & null thresholds
      var socketCustom = new SocketTransportOptions { MaxReadBufferSize = 16384, MaxWriteBufferSize = null };
      using var sCustomQ = socketCustom.CreateQueueSettings();
      await Assert.That(sCustomQ.ReceiveOptions.PauseWriterThreshold).IsEqualTo(16384L);
      await Assert.That(sCustomQ.ReceiveOptions.ResumeWriterThreshold).IsEqualTo(8192L);
      // PipeOptions replaces -1 with default 65536 / 32768
      await Assert.That(sCustomQ.SendOptions.PauseWriterThreshold).IsEqualTo(PipeOptions.Default.PauseWriterThreshold);
      await Assert.That(sCustomQ.SendOptions.ResumeWriterThreshold).IsEqualTo(PipeOptions.Default.ResumeWriterThreshold);

      // StreamTransportOptions defaults
      var streamDefaults = new StreamTransportOptions();
      using var stDefaultQ = streamDefaults.CreateQueueSettings();
      await Assert.That(stDefaultQ.OwnsMemoryPool).IsFalse();
      await Assert.That(stDefaultQ.ReceiveOptions.ReaderScheduler).IsSameReferenceAs(PipeScheduler.ThreadPool);
      await Assert.That(stDefaultQ.SendOptions.WriterScheduler).IsSameReferenceAs(PipeScheduler.ThreadPool);
      await Assert.That(stDefaultQ.ReceiveOptions.PauseWriterThreshold).IsEqualTo(1024L * 1024);
      await Assert.That(stDefaultQ.ReceiveOptions.ResumeWriterThreshold).IsEqualTo(512L * 1024);
      await Assert.That(stDefaultQ.SendOptions.PauseWriterThreshold).IsEqualTo(64L * 1024);
      await Assert.That(stDefaultQ.SendOptions.ResumeWriterThreshold).IsEqualTo(32L * 1024);

      // StreamTransportOptions null read & explicit write
      var streamCustom = new StreamTransportOptions { MaxReadBufferSize = null, MaxWriteBufferSize = 8192 };
      using var stCustomQ = streamCustom.CreateQueueSettings();
      await Assert.That(stCustomQ.ReceiveOptions.PauseWriterThreshold).IsEqualTo(PipeOptions.Default.PauseWriterThreshold);
      await Assert.That(stCustomQ.SendOptions.PauseWriterThreshold).IsEqualTo(8192L);
      await Assert.That(stCustomQ.SendOptions.ResumeWriterThreshold).IsEqualTo(4096L);
   }

   [Test]
   public async Task SharedTransportMemoryPool_PoolCountRoundRobinAndStatsTracking()
   {
      var expectedCount = Math.Min(Environment.ProcessorCount, 12);
      await Assert.That(SharedTransportMemoryPool.PoolCount).IsEqualTo(expectedCount);

      var seen = new List<NetworkPinnedBlockMemoryPool>(expectedCount);
      for (var i = 0; i < expectedCount; i++)
      {
         seen.Add(SharedTransportMemoryPool.GetNext());
      }

      // Distinct across a full cycle and wraps around in exact round-robin order
      await Assert.That(seen.Distinct().Count()).IsEqualTo(expectedCount);
      var wrapped = SharedTransportMemoryPool.GetNext();
      await Assert.That(wrapped).IsSameReferenceAs(seen[0]);

      var before = SharedTransportMemoryPool.GetStats();
      using (var block = wrapped.Rent())
      {
         var during = SharedTransportMemoryPool.GetStats();
         await Assert.That(during.Rented - before.Rented).IsEqualTo(1);
      }

      var after = SharedTransportMemoryPool.GetStats();
      await Assert.That(after.Rented).IsEqualTo(before.Rented);
   }

   [Test]
   [Timeout(5000)]
   public async Task SocketConnection_LoopbackBidirectionalAndConnectionClosedOnEofAbortLateReplayAndExceptionIsolation(CancellationToken ct)
   {
      using var pool = new NetworkPinnedBlockMemoryPool();
      var (clientSocket, serverSocket) = await CreateLoopbackSocketPairAsync(ct);

      await using var clientConn = new SocketConnection(PipeScheduler.ThreadPool, pool);
      await using var serverConn = new SocketConnection(PipeScheduler.ThreadPool, pool);

      clientConn.Initialize(clientSocket);
      serverConn.Initialize(serverSocket);
      clientConn.Start();
      serverConn.Start();

      // Bidirectional exchange
      var c2s = "ping-from-client"u8.ToArray();
      var s2c = "pong-from-server"u8.ToArray();

      await clientConn.Output.WriteAsync(c2s, ct);
      await clientConn.Output.FlushAsync(ct);
      var serverReceived = await ReadExactAsync(serverConn.Input, c2s.Length, ct);
      await Assert.That(serverReceived).IsEquivalentTo(c2s);

      await serverConn.Output.WriteAsync(s2c, ct);
      await serverConn.Output.FlushAsync(ct);
      var clientReceived = await ReadExactAsync(clientConn.Input, s2c.Length, ct);
      await Assert.That(clientReceived).IsEquivalentTo(s2c);

      // ConnectionClosed fires once on remote EOF, swallows subscriber exceptions, and replays to late subscribers
      var closeCount = 0;
      var closedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      serverConn.ConnectionClosed += () =>
      {
         Interlocked.Increment(ref closeCount);
         closedTcs.TrySetResult();
         throw new InvalidOperationException("subscriber error must be swallowed");
      };

      // Trigger remote EOF by stopping client connection
      await clientConn.StopAsync();
      await closedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);

      // Subsequent Abort() must NOT fire ConnectionClosed a second time
      serverConn.Abort();
      await Assert.That(Volatile.Read(ref closeCount)).IsEqualTo(1);

      // Late subscriber receives immediate replay (and exceptions from late subscriber are also swallowed)
      var lateReplayed = false;
      serverConn.ConnectionClosed += () =>
      {
         lateReplayed = true;
         throw new InvalidOperationException("late subscriber boom");
      };
      await Assert.That(lateReplayed).IsTrue();
   }

   [Test]
   [Timeout(5000)]
   public async Task SocketReceiverAndSender_StartGuardsLazyStartAndSendErrorAbortsConnection(CancellationToken ct)
   {
      using var pool = new NetworkPinnedBlockMemoryPool();
      var pipeOpts = new PipeOptions(pool: pool, useSynchronizationContext: false);

      // Receiver: Start before Initialize throws; Start after Stop throws
      await using var receiver = new SocketReceiver(pipeOpts);
      await Assert.That(() => receiver.Start()).Throws<InvalidOperationException>();

      using var dummySock1 = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
      await using var dummyConn1 = new SocketConnection(pipeOpts, pipeOpts);
      receiver.Initialize(dummyConn1, dummySock1);
      receiver.Stop();
      await Assert.That(() => receiver.Start()).Throws<InvalidOperationException>();

      // Sender: Start before Initialize throws; Start after Stop throws
      await using var sender = new SocketSender(pipeOpts);
      await Assert.That(() => sender.Start()).Throws<InvalidOperationException>();

      using var dummySock2 = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
      sender.Initialize(dummyConn1, dummySock2);
      sender.Stop();
      await Assert.That(() => sender.Start()).Throws<InvalidOperationException>();

      // Sender lazy start via FlushAsync() without calling Start()
      var (clientSock, serverSock) = await CreateLoopbackSocketPairAsync(ct);
      using (clientSock)
      using (serverSock)
      {
         await using var lazySender = new SocketSender(pipeOpts);
         lazySender.Initialize(null!, clientSock);

         var payload = "lazy-start-bytes"u8.ToArray();
         await lazySender.WriteAsync(payload, ct);
         await lazySender.FlushAsync(ct); // triggers EnsureStarted()

         var recvBuf = new byte[payload.Length];
         var total = 0;
         while (total < payload.Length)
         {
            var n = await serverSock.ReceiveAsync(recvBuf.AsMemory(total), SocketFlags.None, ct);
            if (n == 0) break;
            total += n;
         }

         await Assert.That(recvBuf).IsEquivalentTo(payload);
      }

      // SocketSender send error aborts owning SocketConnection and fires ConnectionClosed
      using var unconnected = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
      await using var errorConn = new SocketConnection(pipeOpts, pipeOpts);
      var closedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      errorConn.ConnectionClosed += () => closedTcs.TrySetResult();

      await using var errorSender = new SocketSender(pipeOpts);
      errorSender.Initialize(errorConn, unconnected);
      await errorSender.WriteAsync("boom"u8.ToArray(), ct);
      await errorSender.FlushAsync(ct);

      await closedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
   }

   [Test]
   [Timeout(5000)]
   public async Task SocketConnection_TryResetState_LifecycleAndReuseOnSecondSocketPairWithoutPoolLeaks(CancellationToken ct)
   {
      using var pool = new NetworkPinnedBlockMemoryPool();
      var conn = new SocketConnection(PipeScheduler.ThreadPool, pool);

      // Pair 1
      var (c1, s1) = await CreateLoopbackSocketPairAsync(ct);
      using (s1)
      {
         conn.Initialize(c1);
         conn.Start();

         // While running, TryResetState() must return false
         await Assert.That(conn.TryResetState()).IsFalse();

         await conn.StopAsync();

         // After StopAsync(), TryResetState() returns true
         await Assert.That(conn.TryResetState()).IsTrue();
      }

      // Pair 2 — reuse same SocketConnection instance
      var (c2, s2) = await CreateLoopbackSocketPairAsync(ct);
      using (s2)
      {
         conn.Initialize(c2);
         conn.Start();

         var msgOut = "reused-out"u8.ToArray();
         await conn.Output.WriteAsync(msgOut, ct);
         await conn.Output.FlushAsync(ct);

         var gotAtServer = new byte[msgOut.Length];
         var total = 0;
         while (total < msgOut.Length)
         {
            var n = await s2.ReceiveAsync(gotAtServer.AsMemory(total), SocketFlags.None, ct);
            if (n == 0) break;
            total += n;
         }

         await Assert.That(gotAtServer).IsEquivalentTo(msgOut);

         var msgIn = "reused-in"u8.ToArray();
         await s2.SendAsync(msgIn, SocketFlags.None, ct);
         var gotAtClient = await ReadExactAsync(conn.Input, msgIn.Length, ct);
         await Assert.That(gotAtClient).IsEquivalentTo(msgIn);

         await conn.StopAsync();
         await Assert.That(conn.TryResetState()).IsTrue();
      }

      // After DisposeAsync(), TryResetState() returns false and no pool blocks are leaked
      await conn.DisposeAsync();
      await Assert.That(conn.TryResetState()).IsFalse();
      await Assert.That(pool.RentedBlocksCount).IsEqualTo(0);
   }

   private sealed class UnusableStream : Stream
   {
      public override bool CanRead => false;
      public override bool CanSeek => false;
      public override bool CanWrite => false;
      public override long Length => 0;
      public override long Position { get => 0; set { } }
      public override void Flush() { }
      public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
      public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
      public override void SetLength(long value) => throw new NotSupportedException();
      public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
   }

   private sealed class DirectionalMemoryStream(bool canRead, bool canWrite, byte[]? initialData = null) : Stream
   {
      private readonly MemoryStream _inner = initialData is not null ? new MemoryStream(initialData) : new MemoryStream();
      public byte[] WrittenBytes => _inner.ToArray();
      public override bool CanRead => canRead;
      public override bool CanSeek => false;
      public override bool CanWrite => canWrite;
      public override long Length => _inner.Length;
      public override long Position { get => _inner.Position; set => _inner.Position = value; }
      public override void Flush() => _inner.Flush();
      public override int Read(byte[] buffer, int offset, int count) => _inner.Read(buffer, offset, count);
      public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) => _inner.ReadAsync(buffer, cancellationToken);
      public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
      public override void SetLength(long value) => _inner.SetLength(value);
      public override void Write(byte[] buffer, int offset, int count) => _inner.Write(buffer, offset, count);
      public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) => _inner.WriteAsync(buffer, cancellationToken);
   }

   private sealed class ThrowingReadStream : Stream
   {
      public override bool CanRead => true;
      public override bool CanSeek => false;
      public override bool CanWrite => false;
      public override long Length => 0;
      public override long Position { get => 0; set { } }
      public override void Flush() { }
      public override int Read(byte[] buffer, int offset, int count) => throw new IOException("read failure");
      public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
         ValueTask.FromException<int>(new IOException("read failure"));
      public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
      public override void SetLength(long value) => throw new NotSupportedException();
      public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
   }

   private sealed class BlockingDuplexStream : Stream
   {
      private readonly MemoryStream _written = new();
      private int _flushesDuringStop;
      private volatile bool _inStop;

      public int FlushesDuringStop => Volatile.Read(ref _flushesDuringStop);
      public byte[] WrittenBytes => _written.ToArray();

      public void MarkStopStarted() => _inStop = true;

      public override bool CanRead => true;
      public override bool CanSeek => false;
      public override bool CanWrite => true;
      public override long Length => 0;
      public override long Position { get => 0; set { } }
      public override void Flush() { }

      public override Task FlushAsync(CancellationToken cancellationToken)
      {
         if (_inStop)
         {
            Interlocked.Increment(ref _flushesDuringStop);
         }

         return Task.CompletedTask;
      }

      public override int Read(byte[] buffer, int offset, int count) => 0;

      public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
      {
         await Task.Delay(Timeout.Infinite, cancellationToken);
         return 0;
      }

      public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
      public override void SetLength(long value) => throw new NotSupportedException();
      public override void Write(byte[] buffer, int offset, int count) => _written.Write(buffer, offset, count);

      public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
      {
         _written.Write(buffer.Span);
         return ValueTask.CompletedTask;
      }
   }

   [Test]
   public async Task StreamConnection_UnusableStreamAndStartAfterStop_ThrowExpectedExceptions()
   {
      await using var conn = new StreamConnection(PipeOptions.Default, PipeOptions.Default);

      await Assert.That(() => conn.Initialize(new UnusableStream())).Throws<ArgumentException>();

      conn.Initialize(new DirectionalMemoryStream(canRead: true, canWrite: false, initialData: [1, 2]));
      conn.Stop();
      await Assert.That(() => conn.Start()).Throws<InvalidOperationException>();
   }

   [Test]
   [Timeout(5000)]
   public async Task StreamConnection_ReadOnlyAndWriteOnlyStreams_CompleteUnusedPipeAndTransferActiveDirection(CancellationToken ct)
   {
      // Read-only stream: Output is completed immediately; Input reads all data & fires ConnectionClosed on EOF
      var payload = "read-only-payload"u8.ToArray();
      await using var roConn = new StreamConnection(PipeOptions.Default, PipeOptions.Default);
      var roClosedCount = 0;
      var roClosedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      roConn.ConnectionClosed += () =>
      {
         Interlocked.Increment(ref roClosedCount);
         roClosedTcs.TrySetResult();
         throw new InvalidOperationException("swallow subscriber exception");
      };

      roConn.Initialize(new DirectionalMemoryStream(canRead: true, canWrite: false, initialData: payload));
      roConn.Start();

      var writeFlush = await roConn.Output.FlushAsync(ct);
      await Assert.That(writeFlush.IsCompleted).IsTrue();

      var received = await ReadExactAsync(roConn.Input, payload.Length, ct);
      await Assert.That(received).IsEquivalentTo(payload);

      await roClosedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
      await Assert.That(Volatile.Read(ref roClosedCount)).IsEqualTo(1);

      var lateCalled = false;
      roConn.ConnectionClosed += () => lateCalled = true;
      await Assert.That(lateCalled).IsTrue();

      await roConn.StopAsync();

      // Write-only stream: Input is completed immediately; multi-segment (>8KB) writes transfer accurately
      var writeStream = new DirectionalMemoryStream(canRead: false, canWrite: true);
      var smallSegmentOpts = new PipeOptions(minimumSegmentSize: 1024, useSynchronizationContext: false);
      await using var woConn = new StreamConnection(smallSegmentOpts, smallSegmentOpts);
      woConn.Initialize(writeStream);
      woConn.Start();

      var inputRes = await woConn.Input.ReadAsync(ct);
      await Assert.That(inputRes.IsCompleted).IsTrue();
      woConn.Input.AdvanceTo(inputRes.Buffer.End);

      var bigPayload = new byte[12 * 1024]; // > 8KB, spans multiple 1KB segments
      Random.Shared.NextBytes(bigPayload);
      for (var offset = 0; offset < bigPayload.Length; offset += 1024)
      {
         var mem = woConn.Output.GetMemory(1024);
         bigPayload.AsSpan(offset, 1024).CopyTo(mem.Span);
         woConn.Output.Advance(1024);
      }

      await woConn.Output.FlushAsync(ct);
      await woConn.StopAsync();

      await Assert.That(writeStream.WrittenBytes).IsEquivalentTo(bigPayload);
   }

   [Test]
   [Timeout(5000)]
   public async Task StreamConnection_ReadErrorFiresConnectionClosedAndPropagatesErrorToInput(CancellationToken ct)
   {
      await using var conn = new StreamConnection(PipeOptions.Default, PipeOptions.Default);
      var closedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      conn.ConnectionClosed += () => closedTcs.TrySetResult();

      conn.Initialize(new ThrowingReadStream());
      conn.Start();

      await closedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
      await Assert.That(async () => await conn.Input.ReadAsync(ct)).Throws<IOException>();
   }

   [Test]
   [Timeout(5000)]
   public async Task StreamConnection_AllowFlushOnStopFalseAndTryResetStateReuseLifecycle(CancellationToken ct)
   {
      var conn = new StreamConnection(PipeOptions.Default, PipeOptions.Default);
      var blocking = new BlockingDuplexStream();

      conn.Initialize(blocking, allowFlushOnStop: false);
      conn.Start();

      // While read/write tasks are actively running, TryResetState() returns false
      await Assert.That(conn.TryResetState()).IsFalse();

      var msg1 = "first-use"u8.ToArray();
      await conn.Output.WriteAsync(msg1, ct);
      await conn.Output.FlushAsync(ct);

      blocking.MarkStopStarted();
      await conn.StopAsync();

      await Assert.That(blocking.WrittenBytes).IsEquivalentTo(msg1);
      await Assert.That(blocking.FlushesDuringStop).IsEqualTo(0);

      // After StopAsync(), TryResetState() returns true and allows full reuse with a second stream
      await Assert.That(conn.TryResetState()).IsTrue();

      var payload2 = "second-use-data"u8.ToArray();
      var secondRead = new MemoryStream(payload2);
      var secondWrite = new MemoryStream();
      conn.Initialize(new DuplexStream(secondRead, secondWrite));
      conn.Start();

      var got2 = await ReadExactAsync(conn.Input, payload2.Length, ct);
      await Assert.That(got2).IsEquivalentTo(payload2);

      await conn.Output.WriteAsync(payload2, ct);
      await conn.Output.FlushAsync(ct);
      await conn.StopAsync();
      await Assert.That(secondWrite.ToArray()).IsEquivalentTo(payload2);

      // After DisposeAsync(), TryResetState() returns false
      await conn.DisposeAsync();
      await Assert.That(conn.TryResetState()).IsFalse();
   }
}
