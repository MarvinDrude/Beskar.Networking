using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Beskar.Memory.Results;
using Beskar.Networking.Abstractions.Enums;
using Beskar.Networking.Abstractions.Errors;
using Beskar.Networking.Abstractions.Interfaces;
using Beskar.Networking.Abstractions.Models;
using Beskar.Networking.Protocol.Frames;
using Beskar.Networking.Protocol.Payloads;
using Beskar.Networking.Protocol.Utilities;
using Beskar.Networking.Resilient.Client;
using Beskar.Networking.Resilient.Common.Enums;
using Beskar.Networking.Resilient.Common.Telemetry;
using Beskar.Networking.Resilient.Server;
using Beskar.Networking.Resilient.Server.Models;
using Beskar.Networking.Transports.Memory;
using Beskar.Networking.Transports.NamedPipes;
using Beskar.Networking.Transports.Tcp;
using Beskar.Networking.Transports.Ws;

namespace Beskar.Networking.Protocol.Tests;

[NotInParallel]
public sealed class ResilientMetricsAndEdgeLifecycleTests
{
   private static async Task<bool> SpinWaitUntilAsync(Func<bool> condition, TimeSpan timeout, CancellationToken ct = default)
   {
      using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
      timeoutCts.CancelAfter(timeout);

      while (!timeoutCts.IsCancellationRequested)
      {
         if (condition())
         {
            return true;
         }

         try
         {
            await Task.Delay(15, timeoutCts.Token);
         }
         catch (OperationCanceledException)
         {
            break;
         }
      }

      return condition();
   }

   private sealed class PrefixUtf8Serializer(string prefix) : IResilientSerializer
   {
      public void Serialize<T>(T value, IBufferWriter<byte> writer)
      {
         var text = prefix + (value?.ToString() ?? string.Empty);
         var len = Encoding.UTF8.GetByteCount(text);
         var span = writer.GetSpan(len);
         var written = Encoding.UTF8.GetBytes(text, span);
         writer.Advance(written);
      }

      public T? Deserialize<T>(in ReadOnlySequence<byte> sequence)
      {
         var text = Encoding.UTF8.GetString(sequence.ToArray());
         var stripped = text.StartsWith(prefix, StringComparison.Ordinal) ? text[prefix.Length..] : text;
         return (T?)(object)stripped;
      }
   }

   private sealed class StubNetworkListener(EndPoint localAddress, bool failBind) : INetworkListener
   {
      public EndPoint LocalAddress { get; } = localAddress;
      public bool IsBound { get; private set; }
      public TransportKind Transport => TransportKind.Memory;
      public NetworkListenerStats Stats { get; } = new();

      public int BindCount { get; private set; }
      public int UnbindCount { get; private set; }

      public ValueTask<VoidResult<NetworkCodeError>> BindAsync(CancellationToken ct = default)
      {
         BindCount++;
         if (failBind)
         {
            return ValueTask.FromResult<VoidResult<NetworkCodeError>>(new NetworkCodeError(500, "Simulated bind failure"));
         }

         IsBound = true;
         return ValueTask.FromResult<VoidResult<NetworkCodeError>>(true);
      }

      public ValueTask<VoidResult<NetworkCodeError>> UnbindAsync(CancellationToken ct = default)
      {
         UnbindCount++;
         IsBound = false;
         return ValueTask.FromResult<VoidResult<NetworkCodeError>>(true);
      }

      public async ValueTask<Result<INetworkSession, NetworkCodeError>> AcceptSessionAsync(CancellationToken ct = default)
      {
         try
         {
            await Task.Delay(Timeout.Infinite, ct);
         }
         catch (OperationCanceledException)
         {
            // expected when server stops or rolls back
         }

         return new NetworkCodeError(-1, "Cancelled");
      }

      public ValueTask DisposeAsync()
      {
         IsBound = false;
         return ValueTask.CompletedTask;
      }
   }

   private sealed record LongMetricRecord(string Name, long Value, (string Key, object? Value)[] Tags);
   private sealed record DoubleMetricRecord(string Name, double Value, (string Key, object? Value)[] Tags);

   private static MeterListener CreateResilientMeterListener(
      ConcurrentQueue<LongMetricRecord> longRecords,
      ConcurrentQueue<DoubleMetricRecord> doubleRecords)
   {
      var listener = new MeterListener();
      listener.InstrumentPublished = (instrument, l) =>
      {
         if (instrument.Meter.Name == ResilientMetrics.MeterName)
         {
            l.EnableMeasurementEvents(instrument);
         }
      };

      listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
      {
         var tagArray = new (string Key, object? Value)[tags.Length];
         for (var i = 0; i < tags.Length; i++)
         {
            tagArray[i] = (tags[i].Key, tags[i].Value);
         }

         longRecords.Enqueue(new LongMetricRecord(instrument.Name, measurement, tagArray));
      });

      listener.SetMeasurementEventCallback<double>((instrument, measurement, tags, _) =>
      {
         var tagArray = new (string Key, object? Value)[tags.Length];
         for (var i = 0; i < tags.Length; i++)
         {
            tagArray[i] = (tags[i].Key, tags[i].Value);
         }

         doubleRecords.Enqueue(new DoubleMetricRecord(instrument.Name, measurement, tagArray));
      });

      listener.Start();
      return listener;
   }

   private static bool HasTag((string Key, object? Value)[] tags, string key, string value)
   {
      foreach (var (k, v) in tags)
      {
         if (k == key && Equals(v, value))
         {
            return true;
         }
      }

      return false;
   }

   private static async ValueTask WriteFrameAsync(INetworkStream stream, BeskarPacket frame, CancellationToken ct)
   {
      using var writer = new PooledBufferWriter();
      frame.WriteTo(writer);
      await stream.Transport.Output.WriteAsync(writer.WrittenMemory, ct);
      await stream.Transport.Output.FlushAsync(ct);
   }

   private static async ValueTask<BeskarPacket?> ReadNextFrameAsync(INetworkStream stream, CancellationToken ct)
   {
      var reader = stream.Transport.Input;
      while (!ct.IsCancellationRequested)
      {
         var result = await reader.ReadAsync(ct);
         var buffer = result.Buffer;

         var parsed = false;
         BeskarPacket frame = default;
         SequencePosition consumed = buffer.Start;

         {
            var seqReader = new SequenceReader<byte>(buffer);
            if (BeskarPacket.TryRead(ref seqReader, out frame))
            {
               parsed = true;
               consumed = seqReader.Position;
            }
         }

         if (parsed)
         {
            reader.AdvanceTo(consumed);
            return frame;
         }

         reader.AdvanceTo(buffer.Start, buffer.End);
         if (result.IsCompleted)
         {
            return null;
         }
      }

      return null;
   }

   [Test]
   public async Task ResilientMetrics_All8Instruments_ShouldEmitExactTagsAndEnforceZeroOrNegativeGuards()
   {
      var longRecords = new ConcurrentQueue<LongMetricRecord>();
      var doubleRecords = new ConcurrentQueue<DoubleMetricRecord>();

      using var meterListener = CreateResilientMeterListener(longRecords, doubleRecords);

      ResilientMetrics.RecordSessionStateChange(1, isClient: true);
      ResilientMetrics.RecordSessionStateChange(-1, isClient: false);
      ResilientMetrics.RecordReconnectAttempt(success: true, durationMs: 12.5);
      ResilientMetrics.RecordReconnectAttempt(success: false, durationMs: 42.25);
      ResilientMetrics.RecordPingRtt(3.5, isClient: true);
      ResilientMetrics.RecordPingRtt(7.25, isClient: false);
      ResilientMetrics.RecordPingTimeout(isClient: true);
      ResilientMetrics.RecordPingTimeout(isClient: false);
      ResilientMetrics.RecordAuthAttempt(success: true);
      ResilientMetrics.RecordAuthAttempt(success: false);

      // OfflineQueueSize: zero guard must suppress recording
      ResilientMetrics.RecordOfflineQueueSizeChange(3);
      ResilientMetrics.RecordOfflineQueueSizeChange(0);
      ResilientMetrics.RecordOfflineQueueSizeChange(-2);

      // OfflineQueueDropped: zero and negative guards must suppress recording
      ResilientMetrics.RecordOfflineQueueDropped(5);
      ResilientMetrics.RecordOfflineQueueDropped(0);
      ResilientMetrics.RecordOfflineQueueDropped(-1);
      ResilientMetrics.RecordOfflineQueueDropped();

      var longs = longRecords.ToArray();
      var doubles = doubleRecords.ToArray();

      // 1) beskar.resilient.sessions.active
      var sessions = longs.Where(static r => r.Name == "beskar.resilient.sessions.active").ToArray();
      await Assert.That(sessions.Length).IsEqualTo(2);
      await Assert.That(sessions[0].Value).IsEqualTo(1L);
      await Assert.That(HasTag(sessions[0].Tags, "role", "client")).IsTrue();
      await Assert.That(sessions[1].Value).IsEqualTo(-1L);
      await Assert.That(HasTag(sessions[1].Tags, "role", "server")).IsTrue();

      // 2) beskar.resilient.reconnect.attempts
      var reconnectAttempts = longs.Where(static r => r.Name == "beskar.resilient.reconnect.attempts").ToArray();
      await Assert.That(reconnectAttempts.Length).IsEqualTo(2);
      await Assert.That(reconnectAttempts[0].Value).IsEqualTo(1L);
      await Assert.That(HasTag(reconnectAttempts[0].Tags, "status", "success")).IsTrue();
      await Assert.That(reconnectAttempts[1].Value).IsEqualTo(1L);
      await Assert.That(HasTag(reconnectAttempts[1].Tags, "status", "failed")).IsTrue();

      // 3) beskar.resilient.reconnect.duration
      var reconnectDurations = doubles.Where(static r => r.Name == "beskar.resilient.reconnect.duration").ToArray();
      await Assert.That(reconnectDurations.Length).IsEqualTo(2);
      await Assert.That(reconnectDurations[0].Value).IsEqualTo(12.5);
      await Assert.That(HasTag(reconnectDurations[0].Tags, "status", "success")).IsTrue();
      await Assert.That(reconnectDurations[1].Value).IsEqualTo(42.25);
      await Assert.That(HasTag(reconnectDurations[1].Tags, "status", "failed")).IsTrue();

      // 4) beskar.resilient.ping.rtt
      var pingRtts = doubles.Where(static r => r.Name == "beskar.resilient.ping.rtt").ToArray();
      await Assert.That(pingRtts.Length).IsEqualTo(2);
      await Assert.That(pingRtts[0].Value).IsEqualTo(3.5);
      await Assert.That(HasTag(pingRtts[0].Tags, "role", "client")).IsTrue();
      await Assert.That(pingRtts[1].Value).IsEqualTo(7.25);
      await Assert.That(HasTag(pingRtts[1].Tags, "role", "server")).IsTrue();

      // 5) beskar.resilient.ping.timeouts
      var pingTimeouts = longs.Where(static r => r.Name == "beskar.resilient.ping.timeouts").ToArray();
      await Assert.That(pingTimeouts.Length).IsEqualTo(2);
      await Assert.That(HasTag(pingTimeouts[0].Tags, "role", "client")).IsTrue();
      await Assert.That(HasTag(pingTimeouts[1].Tags, "role", "server")).IsTrue();

      // 6) beskar.resilient.auth.attempts
      var authAttempts = longs.Where(static r => r.Name == "beskar.resilient.auth.attempts").ToArray();
      await Assert.That(authAttempts.Length).IsEqualTo(2);
      await Assert.That(HasTag(authAttempts[0].Tags, "status", "success")).IsTrue();
      await Assert.That(HasTag(authAttempts[1].Tags, "status", "failed")).IsTrue();

      // 7) beskar.resilient.offline_queue.size (0 skipped)
      var queueSizes = longs.Where(static r => r.Name == "beskar.resilient.offline_queue.size").ToArray();
      await Assert.That(queueSizes.Length).IsEqualTo(2);
      await Assert.That(queueSizes[0].Value).IsEqualTo(3L);
      await Assert.That(queueSizes[1].Value).IsEqualTo(-2L);

      // 8) beskar.resilient.offline_queue.dropped (0 and -1 skipped)
      var queueDropped = longs.Where(static r => r.Name == "beskar.resilient.offline_queue.dropped").ToArray();
      await Assert.That(queueDropped.Length).IsEqualTo(2);
      await Assert.That(queueDropped[0].Value).IsEqualTo(5L);
      await Assert.That(queueDropped[1].Value).IsEqualTo(1L);
   }

   [Test]
   [Timeout(8000)]
   public async Task Telemetry_SessionsActive_ShouldReturnToZeroAfterConnectAndDisconnect_ForBothRoles(CancellationToken ct)
   {
      var longRecords = new ConcurrentQueue<LongMetricRecord>();
      var doubleRecords = new ConcurrentQueue<DoubleMetricRecord>();
      using var meterListener = CreateResilientMeterListener(longRecords, doubleRecords);

      var endpoint = new MemoryEndPoint($"telemetry_net_zero_{Guid.NewGuid():N}");
      var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
      await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions());
      await server.StartAsync();

      await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
      {
         Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
         KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
      });

      var connectRes = await client.ConnectAsync(endpoint, ct);
      await Assert.That(connectRes.IsSuccess).IsTrue();

      long SumRole(string role) => longRecords
         .Where(r => r.Name == "beskar.resilient.sessions.active" && HasTag(r.Tags, "role", role))
         .Sum(static r => r.Value);

      var bothActive = await SpinWaitUntilAsync(() => SumRole("client") == 1 && SumRole("server") == 1, TimeSpan.FromSeconds(3), ct);
      await Assert.That(bothActive).IsTrue();

      await client.DisconnectAsync();

      var bothReturnedToZero = await SpinWaitUntilAsync(() => SumRole("client") == 0 && SumRole("server") == 0, TimeSpan.FromSeconds(3), ct);
      await Assert.That(bothReturnedToZero).IsTrue();

      await server.StopAsync();
   }

   [Test]
   [Timeout(8000)]
   public async Task Telemetry_PingRtt_ServerPingTimeout_AndFailedAuth_ShouldBeRecordedEndToEnd(CancellationToken ct)
   {
      var longRecords = new ConcurrentQueue<LongMetricRecord>();
      var doubleRecords = new ConcurrentQueue<DoubleMetricRecord>();
      using var meterListener = CreateResilientMeterListener(longRecords, doubleRecords);

      // 1) PingRtt recorded on actual Ping -> Pong roundtrip
      {
         var endpoint = new MemoryEndPoint($"telemetry_rtt_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions());
         await server.StartAsync();

         await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            KeepAlive = new ResilientClientKeepAliveOptions
            {
               Enabled = true,
               KeepAliveInterval = TimeSpan.FromMilliseconds(60),
               Timeout = TimeSpan.FromSeconds(2)
            },
            Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false }
         });

         var connectRes = await client.ConnectAsync(endpoint, ct);
         await Assert.That(connectRes.IsSuccess).IsTrue();

         var rttRecorded = await SpinWaitUntilAsync(
            () => doubleRecords.Any(r => r.Name == "beskar.resilient.ping.rtt" && HasTag(r.Tags, "role", "client") && r.Value >= 0.0),
            TimeSpan.FromSeconds(3),
            ct);
         await Assert.That(rttRecorded).IsTrue();

         await client.DisconnectAsync();
         await server.StopAsync();
      }

      // 2) PingTimeouts (role=server) recorded on server keep-alive timeout
      {
         var endpoint = new MemoryEndPoint($"telemetry_ping_to_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions
         {
            KeepAlive = new ResilientServerKeepAliveOptions
            {
               Mode = ResilientServerKeepAliveMode.Alawys,
               CheckInterval = TimeSpan.FromMilliseconds(30),
               DefaultKeepAliveTime = TimeSpan.FromMilliseconds(100)
            }
         });
         await server.StartAsync();

         await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false },
            Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false }
         });

         var connectRes = await client.ConnectAsync(endpoint, ct);
         await Assert.That(connectRes.IsSuccess).IsTrue();

         var timeoutRecorded = await SpinWaitUntilAsync(
            () => longRecords.Any(r => r.Name == "beskar.resilient.ping.timeouts" && HasTag(r.Tags, "role", "server")),
            TimeSpan.FromSeconds(3),
            ct);
         await Assert.That(timeoutRecorded).IsTrue();

         await server.StopAsync();
      }

      // 3) AuthAttempts (status=failed) recorded on denied OnConnect
      {
         var endpoint = new MemoryEndPoint($"telemetry_auth_fail_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions());
         server.Events.OnConnect.Add((ctx, _) =>
         {
            ctx.Deny();
            return ValueTask.CompletedTask;
         });
         await server.StartAsync();

         await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false }
         });

         var connectRes = await client.ConnectAsync(endpoint, ct);
         await Assert.That(connectRes.Failed).IsTrue();

         var authFailRecorded = await SpinWaitUntilAsync(
            () => longRecords.Any(r => r.Name == "beskar.resilient.auth.attempts" && HasTag(r.Tags, "status", "failed")),
            TimeSpan.FromSeconds(3),
            ct);
         await Assert.That(authFailRecorded).IsTrue();

         await server.StopAsync();
      }
   }

   [Test]
   [Timeout(10000)]
   public async Task Telemetry_ReconnectFailedAndSuccess_AndOfflineQueueSizePlusMinus_ShouldBeRecorded(CancellationToken ct)
   {
      var longRecords = new ConcurrentQueue<LongMetricRecord>();
      var doubleRecords = new ConcurrentQueue<DoubleMetricRecord>();
      using var meterListener = CreateResilientMeterListener(longRecords, doubleRecords);

      // 1) ReconnectAttempts & ReconnectDuration with both failed and success
      {
         var endpoint = new MemoryEndPoint($"telemetry_reconnect_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions());
         await server.StartAsync();

         await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            Reconnecting = new ResilientClientReconnectionOptions
            {
               AutoReconnect = true,
               RetryInterval = TimeSpan.FromMilliseconds(40),
               MaxRetries = 30
            },
            KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
         });

         var connectRes = await client.ConnectAsync(endpoint, ct);
         await Assert.That(connectRes.IsSuccess).IsTrue();

         // Stop server so reconnect attempts fail at least once
         await server.StopAsync();

         var sawFailedAttempt = await SpinWaitUntilAsync(
            () => longRecords.Any(r => r.Name == "beskar.resilient.reconnect.attempts" && HasTag(r.Tags, "status", "failed"))
                  && doubleRecords.Any(r => r.Name == "beskar.resilient.reconnect.duration" && HasTag(r.Tags, "status", "failed")),
            TimeSpan.FromSeconds(3),
            ct);
         await Assert.That(sawFailedAttempt).IsTrue();

         // Restart server so reconnect succeeds
         await server.StartAsync();

         var sawSuccessAttempt = await SpinWaitUntilAsync(
            () => client.IsConnected
                  && longRecords.Any(r => r.Name == "beskar.resilient.reconnect.attempts" && HasTag(r.Tags, "status", "success"))
                  && doubleRecords.Any(r => r.Name == "beskar.resilient.reconnect.duration" && HasTag(r.Tags, "status", "success")),
            TimeSpan.FromSeconds(4),
            ct);
         await Assert.That(sawSuccessAttempt).IsTrue();

         await client.DisconnectAsync();
         await server.StopAsync();
      }

      // 2) OfflineQueueSize +1 / -1 on pre-handshake frame buffering & drain
      {
         var server = ResilientServerFactory.CreateBuilder<BeskarPacket>()
            .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
            .Build();

         var releaseHandshake = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
         var drainedMessages = 0;
         var bothDrainedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         server.Events.OnConnect.Add(async (_, token) =>
         {
            await releaseHandshake.Task.WaitAsync(token);
         });

         server.Events.FrameReceived.Add((_, _) =>
         {
            if (Interlocked.Increment(ref drainedMessages) >= 2)
            {
               bothDrainedTcs.TrySetResult();
            }

            return ValueTask.CompletedTask;
         });

         await server.StartAsync();
         try
         {
            var boundEndPoint = (IPEndPoint)server.Listeners[0].LocalAddress;
            using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
            await socket.ConnectAsync(boundEndPoint, ct);

            using var connectPayloadWriter = new PooledBufferWriter();
            var connectPayload = new ConnectPacketPayload();
            var cLen = connectPayload.GetEncodedLength();
            connectPayload.TryWrite(connectPayloadWriter.GetSpan(cLen), out var cWritten);
            connectPayloadWriter.Advance(cWritten);

            using var wireWriter = new PooledBufferWriter();
            BeskarPacket.CreateFrame(ResilientFrameKind.Connect, new ReadOnlySequence<byte>(connectPayloadWriter.WrittenMemory))
               .WriteTo(wireWriter);
            BeskarPacket.CreateMessage("BufferedOne"u8.ToArray()).WriteTo(wireWriter);
            BeskarPacket.CreateMessage("BufferedTwo"u8.ToArray()).WriteTo(wireWriter);

            await socket.SendAsync(wireWriter.WrittenMemory, ct);

            var buffered = await SpinWaitUntilAsync(
               () => longRecords.Count(r => r.Name == "beskar.resilient.offline_queue.size" && r.Value == 1) >= 2,
               TimeSpan.FromSeconds(3),
               ct);
            await Assert.That(buffered).IsTrue();

            releaseHandshake.TrySetResult();
            await bothDrainedTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);

            var drained = await SpinWaitUntilAsync(
               () => longRecords.Count(r => r.Name == "beskar.resilient.offline_queue.size" && r.Value == -1) >= 2,
               TimeSpan.FromSeconds(3),
               ct);
            await Assert.That(drained).IsTrue();

            var netQueue = longRecords
               .Where(static r => r.Name == "beskar.resilient.offline_queue.size")
               .Sum(static r => r.Value);
            await Assert.That(netQueue).IsEqualTo(0L);
         }
         finally
         {
            releaseHandshake.TrySetResult();
            await server.StopAsync();
            await server.DisposeAsync();
         }
      }
   }

   [Test]
   [Timeout(8000)]
   public async Task ResilientClient_ParameterlessConnect_AndStateDisposalGuards_ShouldEnforceContracts(CancellationToken ct)
   {
      var endpoint = new MemoryEndPoint($"client_guards_{Guid.NewGuid():N}");
      var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
      await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions());
      await server.StartAsync();

      var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
      {
         Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
         KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
      });

      // Parameterless ConnectAsync fails before any endpoint has been used
      var noEpResult = await client.ConnectAsync(ct);
      await Assert.That(noEpResult.Failed).IsTrue();

      // Disconnected guards
      var discWhenDisconnected = await client.DisconnectAsync();
      await Assert.That(discWhenDisconnected.Failed).IsTrue();

      await Assert.That(async () => await client.SendAsync(BeskarPacket.CreateMessage("x"u8.ToArray()), ct))
         .Throws<InvalidOperationException>();
      await Assert.That(async () => await client.SendPayloadAsync("x", cancellationToken: ct))
         .Throws<InvalidOperationException>();

      var openDisconnected = await client.OpenStreamAsync(cancellationToken: ct);
      await Assert.That(openDisconnected.Failed).IsTrue();
      await Assert.That(openDisconnected.Error.Code).IsEqualTo(-1);

      var acceptDisconnected = await client.AcceptStreamAsync(ct);
      await Assert.That(acceptDisconnected.Failed).IsTrue();
      await Assert.That(acceptDisconnected.Error.Code).IsEqualTo(-1);

      // Connect with endpoint -> succeeds; without serializer SendPayloadAsync/DeserializePayload throw
      var firstConnect = await client.ConnectAsync(endpoint, ct);
      await Assert.That(firstConnect.IsSuccess).IsTrue();

      await Assert.That(async () => await client.SendPayloadAsync("no-serializer", cancellationToken: ct))
         .Throws<InvalidOperationException>();
      await Assert.That(() => client.DeserializePayload<string>(BeskarPacket.CreateMessage("raw"u8.ToArray())))
         .Throws<InvalidOperationException>();

      // Disconnect, then reconnect via parameterless ConnectAsync() using cached _remoteEndPoint
      var disconnectRes = await client.DisconnectAsync();
      await Assert.That(disconnectRes.IsSuccess).IsTrue();
      await Assert.That(client.IsConnected).IsFalse();

      var cachedReconnect = await client.ConnectAsync(ct);
      await Assert.That(cachedReconnect.IsSuccess).IsTrue();
      await Assert.That(client.IsConnected).IsTrue();

      // Dispose and verify double-dispose idempotency & post-dispose guards
      await client.DisposeAsync();
      await Assert.That(async () => await client.DisposeAsync()).ThrowsNothing();

      var connectAfterDispose = await client.ConnectAsync(endpoint, ct);
      await Assert.That(connectAfterDispose.Failed).IsTrue();

      var disconnectAfterDispose = await client.DisconnectAsync();
      await Assert.That(disconnectAfterDispose.Failed).IsTrue();

      await server.StopAsync();
   }

   [Test]
   [Timeout(8000)]
   public async Task ResilientClient_SendOverloads_AndClientSideDeserializePayload_ShouldWork(CancellationToken ct)
   {
      var defaultSerializer = new PrefixUtf8Serializer("DEF:");
      var overrideSerializer = new PrefixUtf8Serializer("OVR:");

      var endpoint = new MemoryEndPoint($"client_overloads_{Guid.NewGuid():N}");
      var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
      await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions
      {
         Serializer = defaultSerializer
      });

      var serverMessages = new ConcurrentQueue<string>();
      var serverDoneTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      server.Events.FrameReceived.Add((ctx, _) =>
      {
         serverMessages.Enqueue(Encoding.UTF8.GetString(ctx.Frame.Payload.ToArray()));
         if (serverMessages.Count >= 3)
         {
            serverDoneTcs.TrySetResult();
         }

         return ValueTask.CompletedTask;
      });

      await server.StartAsync();

      await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
      {
         Serializer = defaultSerializer,
         Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
         KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
      });

      var decodedMessages = new ConcurrentQueue<string?>();
      var clientReceivedCount = 0;
      var clientReceivedTwoTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      client.Events.FrameReceived.Add((ctx, _) =>
      {
         var idx = Interlocked.Increment(ref clientReceivedCount);
         var decoded = idx == 1
            ? ctx.Client.DeserializePayload<string>(ctx.Frame)
            : ctx.Client.DeserializePayload<string>(ctx.Frame, serializer: overrideSerializer);
         decodedMessages.Enqueue(decoded);
         if (idx >= 2)
         {
            clientReceivedTwoTcs.TrySetResult();
         }

         return ValueTask.CompletedTask;
      });

      var connectRes = await client.ConnectAsync(endpoint, ct);
      await Assert.That(connectRes.IsSuccess).IsTrue();

      var controlStream = client.ControlStream!;

      // SendAsync(frame, nonMatchingStreamId) -> no-op
      await client.SendAsync(BeskarPacket.CreateMessage("ShouldNotArrive"u8.ToArray()), streamId: 999999L, ct);

      // SendAsync(frame, matchingStreamId)
      await client.SendAsync(BeskarPacket.CreateMessage("ByStreamId"u8.ToArray()), streamId: controlStream.StreamId, ct);

      // SendAsync(ReadOnlyMemory<byte>)
      await client.SendAsync(new ReadOnlyMemory<byte>("RawMemoryDefault"u8.ToArray()), ct);

      // SendAsync(ReadOnlyMemory<byte>, explicitStream)
      await client.SendAsync(new ReadOnlyMemory<byte>("RawMemoryExplicit"u8.ToArray()), controlStream, ct);

      await serverDoneTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
      await Assert.That(serverMessages.ToArray()).IsEquivalentTo(new[]
      {
         "ByStreamId",
         "RawMemoryDefault",
         "RawMemoryExplicit"
      });

      // Server sends payloads with default and override serializers -> client calls DeserializePayload (default & override)
      var serverClient = server.Clients.GetAll().First();
      await serverClient.SendPayloadAsync("HelloDefaultClient", cancellationToken: ct);
      await serverClient.SendPayloadAsync("HelloOverrideClient", serializer: overrideSerializer, cancellationToken: ct);

      await clientReceivedTwoTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
      var decodedArray = decodedMessages.ToArray();

      await Assert.That(decodedArray[0]).IsEqualTo("HelloDefaultClient");
      await Assert.That(decodedArray[1]).IsEqualTo("HelloOverrideClient");

      await client.DisconnectAsync();
      await server.StopAsync();
   }

   [Test]
   [Timeout(8000)]
   public async Task ResilientClient_ServerInitiatedPing_AutoRespondsPong_AndFrameReceivedAllPacketsCapturesControlFrames(CancellationToken ct)
   {
      var endpoint = new MemoryEndPoint($"client_ping_all_{Guid.NewGuid():N}");
      var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
      await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions
      {
         FrameReceivedAllPackets = true
      });

      var serverPongTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      server.Events.FrameReceived.Add((ctx, _) =>
      {
         if (ctx.Frame.GetFrameKind() == ResilientFrameKind.Pong)
         {
            serverPongTcs.TrySetResult();
         }

         return ValueTask.CompletedTask;
      });

      await server.StartAsync();

      await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
      {
         FrameReceivedAllPackets = true,
         KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false },
         Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false }
      });

      var clientReceivedKinds = new ConcurrentQueue<ResilientFrameKind>();
      var clientSawPongTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      client.Events.FrameReceived.Add((ctx, _) =>
      {
         var kind = ctx.Frame.GetFrameKind();
         clientReceivedKinds.Enqueue(kind);
         if (kind == ResilientFrameKind.Pong)
         {
            clientSawPongTcs.TrySetResult();
         }

         return ValueTask.CompletedTask;
      });

      var connectRes = await client.ConnectAsync(endpoint, ct);
      await Assert.That(connectRes.IsSuccess).IsTrue();

      // Server sends Ping -> client must auto-respond Pong
      var serverClient = server.Clients.GetAll().First();
      await serverClient.SendAsync(BeskarPacket.CreateFrame(ResilientFrameKind.Ping), ct);
      await serverPongTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);

      // Client sends Ping -> server auto-responds Pong -> client FrameReceived receives Pong
      await client.SendAsync(BeskarPacket.CreateFrame(ResilientFrameKind.Ping), ct);
      await clientSawPongTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);

      var kinds = clientReceivedKinds.ToArray();
      await Assert.That(kinds).Contains(ResilientFrameKind.ConnectAcknowledged);
      await Assert.That(kinds).Contains(ResilientFrameKind.Ping);
      await Assert.That(kinds).Contains(ResilientFrameKind.Pong);

      await client.DisconnectAsync();
      await server.StopAsync();
   }

   [Test]
   [Timeout(8000)]
   public async Task ResilientClient_ConnectCancelledByCallerToken_ShouldSuppressBackgroundAutoReconnect(CancellationToken ct)
   {
      var endpoint = new MemoryEndPoint($"caller_cancel_connect_{Guid.NewGuid():N}");
      var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
      await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions());

      var serverConnectEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var releaseServerConnect = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var serverConnectAttempts = 0;

      server.Events.OnConnect.Add(async (_, token) =>
      {
         Interlocked.Increment(ref serverConnectAttempts);
         serverConnectEntered.TrySetResult();
         await releaseServerConnect.Task.WaitAsync(token);
      });

      await server.StartAsync();

      try
      {
         await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            Reconnecting = new ResilientClientReconnectionOptions
            {
               AutoReconnect = true,
               RetryInterval = TimeSpan.FromMilliseconds(30),
               MaxRetries = 5
            },
            KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
         });

         var reconnectingFired = 0;
         client.Events.OnReconnecting.Add((_, _) =>
         {
            Interlocked.Increment(ref reconnectingFired);
            return ValueTask.CompletedTask;
         });

         using var callerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
         var connectTask = client.ConnectAsync(endpoint, callerCts.Token);

         await serverConnectEntered.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
         await callerCts.CancelAsync();

         var connectResult = await connectTask;
         await Assert.That(connectResult.Failed).IsTrue();

         releaseServerConnect.TrySetResult();
         await Task.Delay(200, ct);

         await Assert.That(client.State).IsEqualTo(ResilientClientState.Disconnected);
         await Assert.That(Volatile.Read(ref reconnectingFired)).IsEqualTo(0);
         await Assert.That(Volatile.Read(ref serverConnectAttempts)).IsEqualTo(1);
      }
      finally
      {
         releaseServerConnect.TrySetResult();
         await server.StopAsync();
      }
   }

   [Test]
   [Timeout(10000)]
   public async Task ResilientClient_KeepAliveEdgeCases_ExplicitValuePreserved_DisabledNoPings_AndTimeoutAutoReconnects(CancellationToken ct)
   {
      // 1) Explicit non-zero ConnectPayload.KeepAliveSeconds is NOT overwritten
      {
         var endpoint = new MemoryEndPoint($"ka_explicit_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions());
         await server.StartAsync();

         var clientOptions = new ResilientClientOptions
         {
            ConnectPayload = new ConnectPacketPayload { KeepAliveSeconds = 77 },
            KeepAlive = new ResilientClientKeepAliveOptions
            {
               Enabled = true,
               KeepAliveInterval = TimeSpan.FromSeconds(15)
            },
            Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false }
         };

         await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: clientOptions);
         var res = await client.ConnectAsync(endpoint, ct);
         await Assert.That(res.IsSuccess).IsTrue();

         await Assert.That(client.Options.ConnectPayload.KeepAliveSeconds).IsEqualTo((ushort)77);
         var serverClient = server.Clients.GetAll().First();
         await Assert.That(serverClient.ConnectPayload!.KeepAliveSeconds).IsEqualTo((ushort)77);

         await client.DisconnectAsync();
         await server.StopAsync();
      }

      // 2) KeepAlive.Enabled = false leaves KeepAliveSeconds == 0 and sends no pings
      {
         var endpoint = new MemoryEndPoint($"ka_disabled_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions
         {
            FrameReceivedAllPackets = true
         });

         var pingsReceived = 0;
         server.Events.FrameReceived.Add((ctx, _) =>
         {
            if (ctx.Frame.GetFrameKind() == ResilientFrameKind.Ping)
            {
               Interlocked.Increment(ref pingsReceived);
            }

            return ValueTask.CompletedTask;
         });

         await server.StartAsync();

         await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            KeepAlive = new ResilientClientKeepAliveOptions
            {
               Enabled = false,
               KeepAliveInterval = TimeSpan.FromMilliseconds(40)
            },
            Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false }
         });

         var res = await client.ConnectAsync(endpoint, ct);
         await Assert.That(res.IsSuccess).IsTrue();
         await Assert.That(client.Options.ConnectPayload.KeepAliveSeconds).IsEqualTo((ushort)0);

         await Task.Delay(250, ct);
         await Assert.That(Volatile.Read(ref pingsReceived)).IsEqualTo(0);

         await client.DisconnectAsync();
         await server.StopAsync();
      }

      // 3) Keep-alive timeout WITH AutoReconnect = true fires OnReconnecting (TimeoutException) and reconnects when server resumes Pong
      {
         var endpoint = new MemoryEndPoint($"ka_timeout_reconnect_{Guid.NewGuid():N}");
         var rawListener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await rawListener.BindAsync(ct);

         using var serverStopCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
         var serverLoop = Task.Run(async () =>
         {
            var connectionNumber = 0;
            while (!serverStopCts.IsCancellationRequested)
            {
               var sessRes = await rawListener.AcceptSessionAsync(serverStopCts.Token);
               if (sessRes.Failed) break;
               var connNum = Interlocked.Increment(ref connectionNumber);

               _ = Task.Run(async () =>
               {
                  await using var session = sessRes.Success!;
                  var streamRes = await session.AcceptStreamAsync(serverStopCts.Token);
                  if (streamRes.Failed) return;
                  var stream = streamRes.Success!;

                  // Read Connect
                  var connectFrame = await ReadNextFrameAsync(stream, serverStopCts.Token);
                  if (connectFrame is null) return;

                  // Reply ConnectAcknowledged
                  await WriteFrameAsync(stream, BeskarPacket.CreateFrame(ResilientFrameKind.ConnectAcknowledged), serverStopCts.Token);

                  if (connNum == 1)
                  {
                     // Ignore all Pings on connection #1 to force client KeepAlive timeout
                     try
                     {
                        await Task.Delay(Timeout.Infinite, serverStopCts.Token);
                     }
                     catch (OperationCanceledException)
                     {
                     }
                  }
                  else
                  {
                     // On connection #2, reply Pong to every Ping so reconnect succeeds and stays healthy
                     while (!serverStopCts.IsCancellationRequested)
                     {
                        var frame = await ReadNextFrameAsync(stream, serverStopCts.Token);
                        if (frame is null) break;
                        if (frame.Value.GetFrameKind() == ResilientFrameKind.Ping)
                        {
                           await WriteFrameAsync(stream, BeskarPacket.CreateFrame(ResilientFrameKind.Pong), serverStopCts.Token);
                        }
                     }
                  }
               }, CancellationToken.None);
            }
         }, CancellationToken.None);

         try
         {
            var clientOptions = new ResilientClientOptions
            {
               KeepAlive = new ResilientClientKeepAliveOptions
               {
                  Enabled = true,
                  KeepAliveInterval = TimeSpan.FromMilliseconds(80),
                  Timeout = TimeSpan.FromMilliseconds(120)
               },
               Reconnecting = new ResilientClientReconnectionOptions
               {
                  AutoReconnect = true,
                  RetryInterval = TimeSpan.FromMilliseconds(40),
                  MaxRetries = 10
               }
            };

            await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: clientOptions);

            Exception? reconnectingException = null;
            var reconnectingTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var connectedCount = 0;
            var reconnectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            client.Events.OnReconnecting.Add((ctx, _) =>
            {
               reconnectingException ??= ctx.LastException;
               reconnectingTcs.TrySetResult();
               return ValueTask.CompletedTask;
            });

            client.Events.OnConnected.Add((_, _) =>
            {
               if (Interlocked.Increment(ref connectedCount) == 2)
               {
                  reconnectedTcs.TrySetResult();
               }

               return ValueTask.CompletedTask;
            });

            var connectRes = await client.ConnectAsync(endpoint, ct);
            await Assert.That(connectRes.IsSuccess).IsTrue();

            await reconnectingTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
            await Assert.That(reconnectingException).IsTypeOf<TimeoutException>();

            await reconnectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(4), ct);
            await Assert.That(client.IsConnected).IsTrue();

            await client.DisconnectAsync();
         }
         finally
         {
            await serverStopCts.CancelAsync();
            await rawListener.UnbindAsync(CancellationToken.None);
            await rawListener.DisposeAsync();
            await Task.WhenAny(serverLoop, Task.Delay(500, CancellationToken.None));
         }
      }
   }

   [Test]
   public async Task ResilientClientFactory_AllTransportMethods_ShouldWireTransportsAndSingleIoQueue()
   {
      var tcpOptions = new TcpTransportOptions();
      tcpOptions.StreamOptions.IoQueueCount = 4;
      tcpOptions.SocketOptions.IoQueueCount = 4;

      var wsOptions = new WsTransportOptions();
      wsOptions.TcpOptions.StreamOptions.IoQueueCount = 4;
      wsOptions.TcpOptions.SocketOptions.IoQueueCount = 4;

      await using var tcpClient = ResilientClientFactory.CreateTcp<BeskarPacket>(tcpOptions);
      await using var wsClient = ResilientClientFactory.CreateWs<BeskarPacket>(wsOptions);
      await using var pipeClient = ResilientClientFactory.CreateNamedPipes<BeskarPacket>();
      await using var udsClient = ResilientClientFactory.CreateUds<BeskarPacket>();
      await using var udpClient = ResilientClientFactory.CreateUdp<BeskarPacket>();
      await using var memClient = ResilientClientFactory.CreateMemory<BeskarPacket>();
      await using var customClient = ResilientClientFactory.Create<BeskarPacket>(new MemoryNetworkClient(new MemoryTransportOptions()));

      await Assert.That(tcpClient.NetworkClient.Transport).IsEqualTo(TransportKind.Tcp);
      await Assert.That(tcpOptions.StreamOptions.IoQueueCount).IsEqualTo(1);
      await Assert.That(tcpOptions.SocketOptions.IoQueueCount).IsEqualTo(1);

      await Assert.That(wsClient.NetworkClient.Transport).IsEqualTo(TransportKind.WebSocket);
      await Assert.That(wsOptions.TcpOptions.StreamOptions.IoQueueCount).IsEqualTo(1);
      await Assert.That(wsOptions.TcpOptions.SocketOptions.IoQueueCount).IsEqualTo(1);

      await Assert.That(pipeClient.NetworkClient.Transport).IsEqualTo(TransportKind.NamedPipe);
      await Assert.That(udsClient.NetworkClient.Transport).IsEqualTo(TransportKind.UnixDomainSocket);
      await Assert.That(udpClient.NetworkClient.Transport).IsEqualTo(TransportKind.Udp);
      await Assert.That(memClient.NetworkClient.Transport).IsEqualTo(TransportKind.Memory);
      await Assert.That(customClient.NetworkClient.Transport).IsEqualTo(TransportKind.Memory);
   }

   [Test]
   [Timeout(8000)]
   public async Task ResilientServer_LifecycleGuards_DoubleDispose_AndRestartCycle_ShouldEnforceStateMachine(CancellationToken ct)
   {
      var endpoint = new MemoryEndPoint($"server_lifecycle_{Guid.NewGuid():N}");
      var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
      var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions());

      var onStopCount = 0;
      server.Events.OnStop.Add((_, _) =>
      {
         Interlocked.Increment(ref onStopCount);
         return ValueTask.CompletedTask;
      });

      // StopAsync when stopped fails
      var stopWhileStopped = await server.StopAsync();
      await Assert.That(stopWhileStopped.Failed).IsTrue();
      await Assert.That(server.State).IsEqualTo(ResilientServerState.Stopped);

      // StartAsync succeeds; second StartAsync while running fails
      var start1 = await server.StartAsync();
      await Assert.That(start1.IsSuccess).IsTrue();
      await Assert.That(server.IsRunning).IsTrue();

      var startWhileRunning = await server.StartAsync();
      await Assert.That(startWhileRunning.Failed).IsTrue();

      // StopAsync succeeds
      var stop1 = await server.StopAsync();
      await Assert.That(stop1.IsSuccess).IsTrue();
      await Assert.That(server.State).IsEqualTo(ResilientServerState.Stopped);
      await Assert.That(Volatile.Read(ref onStopCount)).IsEqualTo(1);

      // Restart: StartAsync -> StopAsync -> StartAsync accepts new connections
      var start2 = await server.StartAsync();
      await Assert.That(start2.IsSuccess).IsTrue();
      await Assert.That(server.IsRunning).IsTrue();

      await using (var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
      {
         Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
         KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
      }))
      {
         var connectRes = await client.ConnectAsync(endpoint, ct);
         await Assert.That(connectRes.IsSuccess).IsTrue();
         await client.DisconnectAsync();
      }

      // DisposeAsync while running fires OnStop once; second DisposeAsync does not fire OnStop again
      await server.DisposeAsync();
      await Assert.That(server.State).IsEqualTo(ResilientServerState.Stopped);
      await Assert.That(Volatile.Read(ref onStopCount)).IsEqualTo(2);

      await server.DisposeAsync();
      await Assert.That(Volatile.Read(ref onStopCount)).IsEqualTo(2);

      // StartAsync / StopAsync after dispose fail
      var startAfterDispose = await server.StartAsync();
      await Assert.That(startAfterDispose.Failed).IsTrue();

      var stopAfterDispose = await server.StopAsync();
      await Assert.That(stopAfterDispose.Failed).IsTrue();
   }

   [Test]
   [Timeout(8000)]
   public async Task ResilientServer_MultiListener_PartialBindFailureRollsBack_AndConcurrentAcceptPassesMatchingListener(CancellationToken ct)
   {
      // 1) Partial BindAsync failure rolls back already-bound listener
      var goodListener = new StubNetworkListener(new MemoryEndPoint($"good_{Guid.NewGuid():N}"), failBind: false);
      var failingListener = new StubNetworkListener(new MemoryEndPoint($"bad_{Guid.NewGuid():N}"), failBind: true);

      await using (var rollbackServer = new ResilientServer<BeskarPacket>([goodListener, failingListener], new ResilientServerOptions()))
      {
         var startRes = await rollbackServer.StartAsync();
         await Assert.That(startRes.Failed).IsTrue();
         await Assert.That(rollbackServer.State).IsEqualTo(ResilientServerState.Stopped);
         await Assert.That(goodListener.BindCount).IsEqualTo(1);
         await Assert.That(goodListener.UnbindCount).IsEqualTo(1);
         await Assert.That(goodListener.IsBound).IsFalse();
      }

      // 2) Multi-listener concurrent accept delivers matching ctx.Listener in OnPreHandshake
      var epA = new MemoryEndPoint($"multi_a_{Guid.NewGuid():N}");
      var epB = new MemoryEndPoint($"multi_b_{Guid.NewGuid():N}");
      var listenerA = new MemoryNetworkListener(epA, new MemoryTransportOptions());
      var listenerB = new MemoryNetworkListener(epB, new MemoryTransportOptions());

      await using var server = new ResilientServer<BeskarPacket>([listenerA, listenerB], new ResilientServerOptions());
      var listenerSeen = new ConcurrentBag<INetworkListener>();

      server.Events.OnPreHandshake.Add((ctx, _) =>
      {
         listenerSeen.Add(ctx.Listener);
         return ValueTask.CompletedTask;
      });

      var multiStart = await server.StartAsync();
      await Assert.That(multiStart.IsSuccess).IsTrue();

      await using var clientA = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
      {
         Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
         KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
      });
      await using var clientB = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
      {
         Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
         KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
      });

      var results = await Task.WhenAll(clientA.ConnectAsync(epA, ct), clientB.ConnectAsync(epB, ct));
      await Assert.That(results[0].IsSuccess).IsTrue();
      await Assert.That(results[1].IsSuccess).IsTrue();
      await Assert.That(server.Clients.Count).IsEqualTo(2);

      var seen = listenerSeen.ToArray();
      await Assert.That(seen.Length).IsEqualTo(2);
      await Assert.That(seen).Contains(listenerA);
      await Assert.That(seen).Contains(listenerB);

      await clientA.DisconnectAsync();
      await clientB.DisconnectAsync();
      await server.StopAsync();
   }

   [Test]
   [Timeout(8000)]
   public async Task ResilientServer_OpenToNewConnections_RejectsBeforeEvents_AndAcceptsAfterToggle(CancellationToken ct)
   {
      var endpoint = new MemoryEndPoint($"open_toggle_{Guid.NewGuid():N}");
      var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
      await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions
      {
         OpenToNewConnections = false
      });

      var preHandshakeCount = 0;
      var onConnectCount = 0;
      var disconnectedCount = 0;

      server.Events.OnPreHandshake.Add((_, _) =>
      {
         Interlocked.Increment(ref preHandshakeCount);
         return ValueTask.CompletedTask;
      });
      server.Events.OnConnect.Add((_, _) =>
      {
         Interlocked.Increment(ref onConnectCount);
         return ValueTask.CompletedTask;
      });
      server.Events.ClientDisconnected.Add((_, _) =>
      {
         Interlocked.Increment(ref disconnectedCount);
         return ValueTask.CompletedTask;
      });

      await server.StartAsync();

      await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
      {
         HandshakeTimeout = TimeSpan.FromMilliseconds(500),
         Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
         KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
      });

      var rejectedRes = await client.ConnectAsync(endpoint, ct);
      await Assert.That(rejectedRes.Failed).IsTrue();
      await Task.Delay(100, ct);

      await Assert.That(Volatile.Read(ref preHandshakeCount)).IsEqualTo(0);
      await Assert.That(Volatile.Read(ref onConnectCount)).IsEqualTo(0);
      await Assert.That(Volatile.Read(ref disconnectedCount)).IsEqualTo(0);
      await Assert.That(server.Clients.Count).IsEqualTo(0);

      // Re-open server -> connection now succeeds
      server.Options.OpenToNewConnections = true;

      var acceptedRes = await client.ConnectAsync(endpoint, ct);
      await Assert.That(acceptedRes.IsSuccess).IsTrue();
      await Assert.That(server.Clients.Count).IsEqualTo(1);
      await Assert.That(Volatile.Read(ref preHandshakeCount)).IsEqualTo(1);
      await Assert.That(Volatile.Read(ref onConnectCount)).IsEqualTo(1);

      await client.DisconnectAsync();
      await server.StopAsync();
   }

   [Test]
   [Timeout(10000)]
   public async Task ResilientServer_KeepAliveModes_None_ClientConfiguredZero_AndClientConfiguredOneSecond(CancellationToken ct)
   {
      // 1) Mode.None never disconnects idle client
      {
         var endpoint = new MemoryEndPoint($"srv_ka_none_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions
         {
            KeepAlive = new ResilientServerKeepAliveOptions
            {
               Mode = ResilientServerKeepAliveMode.None,
               CheckInterval = TimeSpan.FromMilliseconds(30),
               DefaultKeepAliveTime = TimeSpan.FromMilliseconds(60)
            }
         });
         await server.StartAsync();

         await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false },
            Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false }
         });

         var res = await client.ConnectAsync(endpoint, ct);
         await Assert.That(res.IsSuccess).IsTrue();

         await Task.Delay(250, ct);
         await Assert.That(client.IsConnected).IsTrue();
         await Assert.That(server.Clients.Count).IsEqualTo(1);

         await client.DisconnectAsync();
         await server.StopAsync();
      }

      // 2) Mode.ClientConfigured with KeepAliveSeconds == 0 never disconnects idle client
      {
         var endpoint = new MemoryEndPoint($"srv_ka_zero_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions
         {
            KeepAlive = new ResilientServerKeepAliveOptions
            {
               Mode = ResilientServerKeepAliveMode.ClientConfigured,
               CheckInterval = TimeSpan.FromMilliseconds(30),
               DefaultKeepAliveTime = TimeSpan.FromMilliseconds(60)
            }
         });
         await server.StartAsync();

         await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            ConnectPayload = new ConnectPacketPayload { KeepAliveSeconds = 0 },
            KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false },
            Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false }
         });

         var res = await client.ConnectAsync(endpoint, ct);
         await Assert.That(res.IsSuccess).IsTrue();

         await Task.Delay(250, ct);
         await Assert.That(client.IsConnected).IsTrue();
         await Assert.That(server.Clients.Count).IsEqualTo(1);

         await client.DisconnectAsync();
         await server.StopAsync();
      }

      // 3) Mode.ClientConfigured with KeepAliveSeconds == 1 disconnects silent client with 0x8D "KeepAlive timeout"
      {
         var endpoint = new MemoryEndPoint($"srv_ka_1s_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions
         {
            KeepAlive = new ResilientServerKeepAliveOptions
            {
               Mode = ResilientServerKeepAliveMode.ClientConfigured,
               CheckInterval = TimeSpan.FromMilliseconds(50),
               DefaultKeepAliveTime = TimeSpan.FromMinutes(1)
            }
         });
         await server.StartAsync();

         var disconnectPayloadTcs = new TaskCompletionSource<DisconnectPacketPayload>(TaskCreationOptions.RunContinuationsAsynchronously);
         await using var client = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            ConnectPayload = new ConnectPacketPayload { KeepAliveSeconds = 1 },
            KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false },
            Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false }
         });

         client.Events.OnDisconnected.Add((ctx, _) =>
         {
            if (ctx.DisconnectPayload != null)
            {
               disconnectPayloadTcs.TrySetResult(ctx.DisconnectPayload);
            }

            return ValueTask.CompletedTask;
         });

         var res = await client.ConnectAsync(endpoint, ct);
         await Assert.That(res.IsSuccess).IsTrue();

         // KeepAliveSeconds = 1 => server timeout is 1.5s
         var payload = await disconnectPayloadTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
         await Assert.That(payload.ReasonCode).IsEqualTo((byte)0x8D);
         await Assert.That(payload.ReasonString).IsEqualTo("KeepAlive timeout");
         await Assert.That(client.IsConnected).IsFalse();

         await server.StopAsync();
      }
   }

   [Test]
   [Timeout(10000)]
   public async Task ResilientServer_ProtocolEdgeCases_EmptyControls_DuplicateControls_MalformedFrames_AndReasonCode(CancellationToken ct)
   {
      // 1) Empty-payload Connect/Authenticate/Disconnect fallbacks + duplicate Connect/Authenticate ignored after handshake
      {
         var endpoint = new MemoryEndPoint($"proto_edge_empty_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions());

         ConnectPacketPayload? observedConnect = null;
         AuthenticatePacketPayload? observedAuth = null;
         var messageTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
         var disconnectCtxTcs = new TaskCompletionSource<(DisconnectPacketPayload? Payload, byte? ReasonCode)>(TaskCreationOptions.RunContinuationsAsynchronously);

         server.Events.OnConnect.Add(async (ctx, token) =>
         {
            observedConnect = ctx.ConnectPayload;
            await ctx.SendAuthenticateAsync(new AuthenticatePacketPayload { AuthMethod = "EMPTY-TEST" }, token);
            observedAuth = await ctx.ReceiveAuthenticateAsync(token);
         });

         server.Events.FrameReceived.Add((ctx, _) =>
         {
            messageTcs.TrySetResult(Encoding.UTF8.GetString(ctx.Frame.Payload.ToArray()));
            return ValueTask.CompletedTask;
         });

         server.Events.ClientDisconnected.Add((ctx, _) =>
         {
            disconnectCtxTcs.TrySetResult((ctx.Client.DisconnectPayload, ctx.ReasonCode));
            return ValueTask.CompletedTask;
         });

         await server.StartAsync();

         await using var rawClient = new MemoryNetworkClient(new MemoryTransportOptions());
         var sessRes = await rawClient.ConnectAsync(endpoint, ct);
         await using var session = sessRes.Success!;
         var streamRes = await session.OpenStreamAsync(NetworkStreamDirection.Bidirectional, ct);
         var stream = streamRes.Success!;

         // Send empty-payload Connect
         await WriteFrameAsync(stream, BeskarPacket.CreateFrame(ResilientFrameKind.Connect), ct);

         // Read Authenticate challenge, reply with empty-payload Authenticate
         var challengeFrame = await ReadNextFrameAsync(stream, ct);
         await Assert.That(challengeFrame).IsNotNull();
         await Assert.That(challengeFrame!.Value.GetFrameKind()).IsEqualTo(ResilientFrameKind.Authenticate);

         await WriteFrameAsync(stream, BeskarPacket.CreateFrame(ResilientFrameKind.Authenticate), ct);

         // Read ConnectAcknowledged
         var ackFrame = await ReadNextFrameAsync(stream, ct);
         await Assert.That(ackFrame).IsNotNull();
         await Assert.That(ackFrame!.Value.GetFrameKind()).IsEqualTo(ResilientFrameKind.ConnectAcknowledged);

         await Assert.That(observedConnect).IsNotNull();
         await Assert.That(observedConnect!.KeepAliveSeconds).IsEqualTo((ushort)0);
         await Assert.That(observedAuth).IsNotNull();
         await Assert.That(observedAuth!.AuthMethod).IsNull();
         await Assert.That(observedAuth.AuthData).IsNull();

         // Send duplicate Connect & Authenticate after handshake (must be ignored) followed by a Message
         await WriteFrameAsync(stream, BeskarPacket.CreateFrame(ResilientFrameKind.Connect), ct);
         await WriteFrameAsync(stream, BeskarPacket.CreateFrame(ResilientFrameKind.Authenticate), ct);
         await WriteFrameAsync(stream, BeskarPacket.CreateMessage("StillHealthy"u8.ToArray()), ct);

         var msg = await messageTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
         await Assert.That(msg).IsEqualTo("StillHealthy");

         // Send empty-payload Disconnect
         await WriteFrameAsync(stream, BeskarPacket.CreateFrame(ResilientFrameKind.Disconnect), ct);

         var (discPayload, reasonCode) = await disconnectCtxTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
         await Assert.That(discPayload).IsNotNull();
         await Assert.That(reasonCode).IsEqualTo((byte)0);

         await server.StopAsync();
      }

      // 2) ReasonCode populated on graceful disconnect and null on abrupt drop
      {
         var endpoint = new MemoryEndPoint($"proto_reason_{Guid.NewGuid():N}");
         var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());
         await using var server = new ResilientServer<BeskarPacket>([listener], new ResilientServerOptions());

         var gracefulReasonTcs = new TaskCompletionSource<byte?>(TaskCreationOptions.RunContinuationsAsynchronously);
         var abruptReasonTcs = new TaskCompletionSource<byte?>(TaskCreationOptions.RunContinuationsAsynchronously);
         var disconnectIndex = 0;

         server.Events.ClientDisconnected.Add((ctx, _) =>
         {
            if (Interlocked.Increment(ref disconnectIndex) == 1)
            {
               gracefulReasonTcs.TrySetResult(ctx.ReasonCode);
            }
            else
            {
               abruptReasonTcs.TrySetResult(ctx.ReasonCode);
            }

            return ValueTask.CompletedTask;
         });

         await server.StartAsync();

         await using var clientA = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
            KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
         });
         await clientA.ConnectAsync(endpoint, ct);
         await clientA.DisconnectAsync(new DisconnectPacketPayload { ReasonCode = 0x77, ReasonString = "Bye" });

         var gracefulReason = await gracefulReasonTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
         await Assert.That(gracefulReason).IsEqualTo((byte)0x77);

         await using var clientB = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
         {
            Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
            KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
         });
         await clientB.ConnectAsync(endpoint, ct);
         // Abrupt drop without sending Disconnect frame
         await clientB.Session!.DisposeAsync();

         var abruptReason = await abruptReasonTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
         await Assert.That(abruptReason).IsNull();

         await server.StopAsync();
      }

      // 3) Malformed overlong varint AND negative PayloadLength trigger immediate server disconnect
      byte[][] malformedFrames =
      [
         // Negative PayloadLength (-1 = FF FF FF FF 0F)
         [0xBE, 0x5C, 0x01, 0x00, 0x06, 0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F],
         // Overlong 10+ continuation-byte varint
         [0xBE, 0x5C, 0x01, 0x00, 0x06, 0x00, 0x00, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01]
      ];

      foreach (var malformed in malformedFrames)
      {
         var server = ResilientServerFactory.CreateBuilder<BeskarPacket>()
            .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
            .Build();

         var disconnectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
         server.Events.ClientDisconnected.Add((_, _) =>
         {
            disconnectedTcs.TrySetResult();
            return ValueTask.CompletedTask;
         });

         await server.StartAsync();
         try
         {
            var boundEndPoint = (IPEndPoint)server.Listeners[0].LocalAddress;
            using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
            await socket.ConnectAsync(boundEndPoint, ct);

            // Complete handshake first
            using (var connectWriter = new PooledBufferWriter())
            {
               BeskarPacket.CreateFrame(ResilientFrameKind.Connect).WriteTo(connectWriter);
               await socket.SendAsync(connectWriter.WrittenMemory, ct);
            }

            var ackBuf = new byte[64];
            var ackRead = await socket.ReceiveAsync(ackBuf, ct);
            await Assert.That(ackRead).IsGreaterThan(0);

            // Send malformed bytes
            await socket.SendAsync(malformed, ct);

            // Server must immediately disconnect the client
            await disconnectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
            await Assert.That(server.Clients.Count).IsEqualTo(0);
         }
         finally
         {
            await server.StopAsync();
            await server.DisposeAsync();
         }
      }
   }

   [Test]
   [Timeout(8000)]
   public async Task ResilientServerClients_AndResilientServerClient_EdgeCases_ShouldBehaveCorrectly(CancellationToken ct)
   {
      // 1) ResilientServerClients unit tests using real Memory sessions
      var rawEp = new MemoryEndPoint($"clients_unit_{Guid.NewGuid():N}");
      var rawListener = new MemoryNetworkListener(rawEp, new MemoryTransportOptions());
      await rawListener.BindAsync(ct);

      try
      {
         async Task<(ResilientServerClient<BeskarPacket> ServerClient, MemoryNetworkClient PeerClient)> CreateClientPairAsync()
         {
            var peer = new MemoryNetworkClient(new MemoryTransportOptions());
            var connectTask = peer.ConnectAsync(rawEp, ct).AsTask();
            var acceptTask = rawListener.AcceptSessionAsync(ct).AsTask();
            await Task.WhenAll(connectTask, acceptTask);

            var peerSession = (await connectTask).Success!;
            var serverSession = (await acceptTask).Success!;

            var openTask = peerSession.OpenStreamAsync(NetworkStreamDirection.Bidirectional, ct).AsTask();
            var acceptStreamTask = serverSession.AcceptStreamAsync(ct).AsTask();
            await Task.WhenAll(openTask, acceptStreamTask);

            var connCtx = new NetworkServerConnectionContext(rawListener, serverSession);
            var streamCtx = new NetworkServerStreamContext(connCtx, (await acceptStreamTask).Success!);
            return (new ResilientServerClient<BeskarPacket>(streamCtx), peer);
         }

         var (c1, peer1) = await CreateClientPairAsync();
         var (c2, peer2) = await CreateClientPairAsync();

         await using var clients = new ResilientServerClients<BeskarPacket>();
         await Assert.That(clients.TryAdd(c1, maxConnections: 1)).IsTrue();
         await Assert.That(clients.Count).IsEqualTo(1);

         // Duplicate Guid fails
         await Assert.That(clients.TryAdd(c1)).IsFalse();

         // maxConnections = 1 rejects second client
         await Assert.That(clients.TryAdd(c2, maxConnections: 1)).IsFalse();

         // TryGet finds c1 and misses unknown Guid
         await Assert.That(clients.TryGet(c1.Id, out var found1)).IsTrue();
         await Assert.That(found1).IsEqualTo(c1);
         await Assert.That(clients.TryGet(Guid.NewGuid(), out var missing)).IsFalse();
         await Assert.That(missing).IsNull();

         // Unlimited TryAdd accepts c2
         await Assert.That(clients.TryAdd(c2)).IsTrue();
         await Assert.That(clients.Count).IsEqualTo(2);

         // TryRemove removes c1; second TryRemove returns false
         await Assert.That(clients.TryRemove(c1.Id, out var removed1)).IsTrue();
         await Assert.That(removed1).IsEqualTo(c1);
         await Assert.That(clients.TryRemove(c1.Id, out _)).IsFalse();

         // Double DisconnectAsync on ResilientServerClient is idempotent
         await c1.DisconnectAsync();
         await Assert.That(async () => await c1.DisconnectAsync()).ThrowsNothing();

         // DisconnectAllAsync disconnects & clears remaining clients
         await clients.DisconnectAllAsync();
         await Assert.That(clients.Count).IsEqualTo(0);
         await Assert.That(c2.IsConnected).IsFalse();

         await peer1.DisposeAsync();
         await peer2.DisposeAsync();
      }
      finally
      {
         await rawListener.UnbindAsync(CancellationToken.None);
         await rawListener.DisposeAsync();
      }

      // 2) ResilientServerClient: HandshakeCompletedTask (true & false), SendPayloadAsync (default/override/null), SendAsync overloads
      var defaultSer = new PrefixUtf8Serializer("SDEF:");
      var overrideSer = new PrefixUtf8Serializer("SOVR:");
      var endpoint = new MemoryEndPoint($"srv_client_edges_{Guid.NewGuid():N}");
      var listener = new MemoryNetworkListener(endpoint, new MemoryTransportOptions());

      var serverOptions = new ResilientServerOptions { Serializer = defaultSer };
      await using var server = new ResilientServer<BeskarPacket>([listener], serverOptions);

      var denyNext = false;
      var handshakeTasks = new ConcurrentQueue<Task<bool>>();

      server.Events.OnConnect.Add((ctx, _) =>
      {
         handshakeTasks.Enqueue(ctx.Client.HandshakeCompletedTask);
         if (denyNext)
         {
            ctx.Deny();
         }

         return ValueTask.CompletedTask;
      });

      await server.StartAsync();

      await using var acceptedClient = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
      {
         Serializer = defaultSer,
         Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
         KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
      });

      var receivedByClient = new ConcurrentQueue<string?>();
      var receivedCount = 0;
      var receivedFiveTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      acceptedClient.Events.FrameReceived.Add((ctx, _) =>
      {
         var idx = Interlocked.Increment(ref receivedCount);
         var decoded = idx switch
         {
            1 => ctx.Client.DeserializePayload<string>(ctx.Frame),
            2 => ctx.Client.DeserializePayload<string>(ctx.Frame, serializer: overrideSer),
            _ => Encoding.UTF8.GetString(ctx.Frame.Payload.ToArray())
         };
         receivedByClient.Enqueue(decoded);
         if (idx >= 5)
         {
            receivedFiveTcs.TrySetResult();
         }

         return ValueTask.CompletedTask;
      });

      var conn1 = await acceptedClient.ConnectAsync(endpoint, ct);
      await Assert.That(conn1.IsSuccess).IsTrue();

      await Assert.That(handshakeTasks.TryDequeue(out var acceptedHandshakeTask)).IsTrue();
      await Assert.That(await acceptedHandshakeTask!.WaitAsync(TimeSpan.FromSeconds(2), ct)).IsTrue();

      var srvClient = server.Clients.GetAll().First();

      // SendPayloadAsync with default & per-call serializer override
      await srvClient.SendPayloadAsync("FromServerDefault", cancellationToken: ct);
      await srvClient.SendPayloadAsync("FromServerOverride", serializer: overrideSer, cancellationToken: ct);

      // SendAsync(frame, matchingStreamId) and non-matching streamId no-op
      await srvClient.SendAsync(BeskarPacket.CreateMessage("NoOpStream"u8.ToArray()), streamId: 888888L, ct);
      await srvClient.SendAsync(BeskarPacket.CreateMessage("MatchedStream"u8.ToArray()), streamId: srvClient.ControlStream.StreamId, ct);

      // SendAsync(ReadOnlyMemory<byte>) and explicit-stream overload
      await srvClient.SendAsync(new ReadOnlyMemory<byte>("ServerRawMem"u8.ToArray()), ct);
      await srvClient.SendAsync(new ReadOnlyMemory<byte>("ServerRawMemStream"u8.ToArray()), srvClient.ControlStream, ct);

      await receivedFiveTcs.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
      var clientDecoded = receivedByClient.ToArray();

      await Assert.That(clientDecoded[0]).IsEqualTo("FromServerDefault");
      await Assert.That(clientDecoded[1]).IsEqualTo("FromServerOverride");
      await Assert.That(clientDecoded[2]).IsEqualTo("MatchedStream");
      await Assert.That(clientDecoded[3]).IsEqualTo("ServerRawMem");
      await Assert.That(clientDecoded[4]).IsEqualTo("ServerRawMemStream");

      // Null serializer on server options throws InvalidOperationException on SendPayloadAsync and DeserializePayload
      serverOptions.Serializer = null;
      await Assert.That(async () => await srvClient.SendPayloadAsync("fail", cancellationToken: ct))
         .Throws<InvalidOperationException>();
      await Assert.That(() => srvClient.DeserializePayload<string>(BeskarPacket.CreateMessage("fail"u8.ToArray())))
         .Throws<InvalidOperationException>();

      // Denied client -> HandshakeCompletedTask resolves to false
      denyNext = true;
      await using var deniedClient = ResilientClientFactory.CreateMemory<BeskarPacket>(clientOptions: new ResilientClientOptions
      {
         Reconnecting = new ResilientClientReconnectionOptions { AutoReconnect = false },
         KeepAlive = new ResilientClientKeepAliveOptions { Enabled = false }
      });

      var conn2 = await deniedClient.ConnectAsync(endpoint, ct);
      await Assert.That(conn2.Failed).IsTrue();

      await Assert.That(handshakeTasks.TryDequeue(out var deniedHandshakeTask)).IsTrue();
      await Assert.That(await deniedHandshakeTask!.WaitAsync(TimeSpan.FromSeconds(2), ct)).IsFalse();

      await acceptedClient.DisconnectAsync();
      await server.StopAsync();
   }

   [Test]
   public async Task ResilientServerFactory_AndResilientServerBuilder_FluentMethods_ShouldConfigureAllTransports()
   {
      var defaultBuilderServer = ResilientServerFactory.CreateBuilder().Build();
      await using (defaultBuilderServer)
      {
         await Assert.That(defaultBuilderServer.Listeners.Count).IsEqualTo(0);
         await Assert.That(defaultBuilderServer.Options).IsNotNull();
      }

      var customOptions = new ResilientServerOptions { MaxConnections = 42 };
      var customListener = new StubNetworkListener(new MemoryEndPoint($"custom_{Guid.NewGuid():N}"), failBind: false);
      var pipeName1 = $"beskar_pipe_1_{Guid.NewGuid():N}";
      var pipeName2 = $"beskar_pipe_2_{Guid.NewGuid():N}";

      await using var server = ResilientServerFactory.CreateBuilder(customOptions)
         .Use(customListener)
         .UseMemory($"mem_str_{Guid.NewGuid():N}")
         .UseMemory(new MemoryEndPoint($"mem_ep_{Guid.NewGuid():N}"))
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .UseTcp(0)
         .UseWs(new IPEndPoint(IPAddress.Loopback, 0))
         .UseWs(0)
         .UseUdp(new IPEndPoint(IPAddress.Loopback, 0))
         .UseUdp(0)
         .UseNamedPipes(pipeName1)
         .UseNamedPipes(new NamedPipeEndPoint(pipeName2))
         .Build();

      await Assert.That(server.Options).IsEqualTo(customOptions);
      await Assert.That(server.Listeners.Count).IsEqualTo(11);

      await Assert.That(server.Listeners[0]).IsEqualTo(customListener);
      await Assert.That(server.Listeners[1].Transport).IsEqualTo(TransportKind.Memory);
      await Assert.That(server.Listeners[2].Transport).IsEqualTo(TransportKind.Memory);
      await Assert.That(server.Listeners[3].Transport).IsEqualTo(TransportKind.Tcp);
      await Assert.That(server.Listeners[4].Transport).IsEqualTo(TransportKind.Tcp);
      await Assert.That(server.Listeners[5].Transport).IsEqualTo(TransportKind.WebSocket);
      await Assert.That(server.Listeners[6].Transport).IsEqualTo(TransportKind.WebSocket);
      await Assert.That(server.Listeners[7].Transport).IsEqualTo(TransportKind.Udp);
      await Assert.That(server.Listeners[8].Transport).IsEqualTo(TransportKind.Udp);
      await Assert.That(server.Listeners[9].Transport).IsEqualTo(TransportKind.NamedPipe);
      await Assert.That(server.Listeners[10].Transport).IsEqualTo(TransportKind.NamedPipe);
   }
}
