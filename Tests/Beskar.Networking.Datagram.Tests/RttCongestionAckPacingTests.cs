using System.Net;
using Beskar.Networking.Datagram.Enums;
using Beskar.Networking.Datagram.Options;
using Beskar.Networking.Datagram.Protocol;
using Beskar.Networking.Datagram.Reliability;
using Beskar.Networking.Datagram.Transport;

namespace Beskar.Networking.Datagram.Tests;

public class RttCongestionAckPacingTests
{
   private static DatagramOptions CreateOptions(
      double minRtoMs = 50.0,
      double maxRtoMs = 2000.0,
      TimeSpan? keepAliveInterval = null,
      TimeSpan? timeSyncInterval = null,
      int maxDatagramSize = 1200,
      long? maxBytesPerSecondPerPeer = null,
      int pacingBurstBytes = 32 * 1024)
   {
      return new DatagramOptions
      {
         ManualTick = true,
         DispatchMode = DatagramEventDispatchMode.Poll,
         MaxDatagramSize = maxDatagramSize,
         MaxBytesPerSecondPerPeer = maxBytesPerSecondPerPeer,
         PacingBurstBytes = pacingBurstBytes,
         MinRtoMs = minRtoMs,
         MaxRtoMs = maxRtoMs,
         KeepAliveInterval = keepAliveInterval ?? TimeSpan.FromMilliseconds(250),
         TimeSyncInterval = timeSyncInterval ?? TimeSpan.Zero,
         PeerTimeout = TimeSpan.FromSeconds(30),
         MaxReliableRetryDuration = TimeSpan.FromSeconds(30),
         Security = new DatagramSecurityOptions
         {
            Mode = DatagramSecurityMode.Crc32C,
            AllowEndpointMigration = true
         }
      }
      .AddChannel(0, DatagramDeliveryMode.ReliableOrdered)
      .AddChannel(1, DatagramDeliveryMode.UnreliableUnordered);
   }

   private static async Task<(DatagramHost Server, DatagramHost Client, DatagramPeer ClientPeer, DatagramPeer ServerPeer)>
      ConnectPairAsync(
         SimulatedNetworkHub hub,
         DatagramOptions serverOpts,
         DatagramOptions clientOpts,
         int port,
         SimulatedTimeProvider? serverTime = null,
         SimulatedTimeProvider? clientTime = null,
         SimulatedDatagramTransport? clientTransport = null,
         IPEndPoint? clientBindEp = null)
   {
      var sTime = serverTime ?? hub.Time;
      var cTime = clientTime ?? hub.Time;
      var serverEp = new IPEndPoint(IPAddress.Loopback, port);

      var server = new DatagramHost(serverEp, serverOpts, hub.CreateTransport(), sTime);
      var client = new DatagramHost(clientBindEp ?? new IPEndPoint(IPAddress.Loopback, 0), clientOpts, clientTransport ?? hub.CreateTransport(), cTime);
      server.Start();
      client.Start();

      var ct = client.ConnectAsync(serverEp);
      for (var i = 0; i < 60 && !ct.IsCompleted && client.PeerCount == 0; i++)
      {
         client.Tick();
         if (client.PeerCount > 0) break;
         AdvanceClocks(hub, sTime, cTime, TimeSpan.FromMilliseconds(20));
         server.Tick();
         AdvanceClocks(hub, sTime, cTime, TimeSpan.FromMilliseconds(20));
      }

      var cp = await ct;
      DatagramPeer? sp = null;
      server.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.PeerConnected)
         {
            sp = evt.Peer;
         }
      });
      client.PollEvents(_ => { });
      await Assert.That(sp).IsNotNull();
      return (server, client, cp, sp!);
   }

   private static void AdvanceClocks(SimulatedNetworkHub hub, SimulatedTimeProvider sTime, SimulatedTimeProvider cTime, TimeSpan delta)
   {
      hub.Time.Advance(delta);
      if (!ReferenceEquals(sTime, hub.Time))
      {
         sTime.Advance(delta);
      }
      if (!ReferenceEquals(cTime, hub.Time) && !ReferenceEquals(cTime, sTime))
      {
         cTime.Advance(delta);
      }
      hub.DeliverDue();
   }

   [Test]
   public async Task CongestionState_PureRttInflationWithZeroLoss_TransitionsFromHealthyToCongested()
   {
      var hub = new SimulatedNetworkHub(seed: 8101, chaos: new SimulatedChaosProfile
      {
         MinLatency = TimeSpan.FromMilliseconds(10),
         MaxLatency = TimeSpan.FromMilliseconds(10)
      });

      // Keep MinRtoMs high enough (400ms -> lossCutoff >= 600ms) so 120ms RTT produces ZERO false loss!
      var (server, client, clientPeer, _) = await ConnectPairAsync(
         hub,
         CreateOptions(minRtoMs: 400.0, maxRtoMs: 2000.0),
         CreateOptions(minRtoMs: 400.0, maxRtoMs: 2000.0),
         port: 11201);

      var burstPayload = new byte[700]; // 2 messages => 2 physical datagrams => immediate RFC-1122 ACK from server!

      // Phase 1: Establish ~20ms baseline RTT across >1.5s with 0% drop -> Healthy (1.0f)
      for (var step = 0; step < 30; step++)
      {
         clientPeer.TrySend(1, burstPayload);
         clientPeer.TrySend(1, burstPayload);
         client.Tick();

         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(10));
         server.Tick(); // receives 2 Data packets -> immediate AckOnly!
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(10));
         client.Tick(); // records exact 20ms RTT sample!
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(40));

         server.PollEvents(_ => { });
         client.PollEvents(_ => { });
      }

      var baselineStats = clientPeer.Stats;
      await Assert.That(baselineStats.PacketLossRate).IsEqualTo(0.0);
      await Assert.That(baselineStats.SmoothedRttMs).IsGreaterThanOrEqualTo(15.0);
      await Assert.That(baselineStats.SmoothedRttMs).IsLessThanOrEqualTo(30.0);
      await Assert.That(baselineStats.CongestionState).IsEqualTo(DatagramCongestionState.Healthy);
      await Assert.That(baselineStats.RecommendedSendScale).IsEqualTo(1.0f);

      // Phase 2: Raise latency to 60ms one-way (120ms RTT) with STILL 0% drop -> pure RTT-inflation Congested (0.5f)!
      hub.Chaos.MinLatency = TimeSpan.FromMilliseconds(60);
      hub.Chaos.MaxLatency = TimeSpan.FromMilliseconds(60);

      for (var step = 0; step < 25; step++)
      {
         clientPeer.TrySend(1, burstPayload);
         clientPeer.TrySend(1, burstPayload);
         client.Tick();

         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(60));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(60));
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));

         server.PollEvents(_ => { });
         client.PollEvents(_ => { });
      }

      var inflatedStats = clientPeer.Stats;
      await Assert.That(inflatedStats.PacketLossRate).IsEqualTo(0.0);
      await Assert.That(inflatedStats.MessagesRetransmitted).IsEqualTo(0L);
      await Assert.That(inflatedStats.SmoothedRttMs).IsGreaterThan(80.0);
      await Assert.That(inflatedStats.CongestionState).IsEqualTo(DatagramCongestionState.Congested);
      await Assert.That(inflatedStats.RecommendedSendScale).IsEqualTo(0.5f);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task CongestionState_CriticalUnderHighLoss_RecoversBackToHealthyOverCleanWindows()
   {
      var hub = new SimulatedNetworkHub(seed: 8102, chaos: new SimulatedChaosProfile
      {
         MinLatency = TimeSpan.FromMilliseconds(10),
         MaxLatency = TimeSpan.FromMilliseconds(10)
      });

      var (server, client, clientPeer, _) = await ConnectPairAsync(
         hub,
         CreateOptions(minRtoMs: 60.0, maxRtoMs: 300.0),
         CreateOptions(minRtoMs: 60.0, maxRtoMs: 300.0),
         port: 11202);

      // Phase 1: Drop 40% of client Data packets deterministically (2 of every 5) -> PacketLossRate >= 0.12 => Critical (0.25f)!
      var dataSeq = 0;
      hub.OnPacketSending = (src, _, raw) =>
      {
         if (src.Equals(client.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
         {
            dataSeq++;
            return dataSeq % 5 is not (2 or 4);
         }
         return true;
      };

      var payload = new byte[700];
      for (var step = 0; step < 90; step++)
      {
         clientPeer.TrySend(1, payload);
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(25));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(25));
         server.PollEvents(_ => { });
         client.PollEvents(_ => { });
      }

      var criticalStats = clientPeer.Stats;
      await Assert.That(criticalStats.PacketLossRate).IsGreaterThanOrEqualTo(0.12);
      await Assert.That(criticalStats.CongestionState).IsEqualTo(DatagramCongestionState.Critical);
      await Assert.That(criticalStats.RecommendedSendScale).IsEqualTo(0.25f);

      // Phase 2: Restore 0% loss and pump clean traffic across multiple 1-second windows -> decays back to Healthy (1.0f)!
      hub.OnPacketSending = null;

      for (var step = 0; step < 200; step++)
      {
         clientPeer.TrySend(1, payload);
         clientPeer.TrySend(1, payload);
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(25));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(25));
         server.PollEvents(_ => { });
         client.PollEvents(_ => { });

         if (step > 40 && clientPeer.Stats.CongestionState == DatagramCongestionState.Healthy)
         {
            break;
         }
      }

      var recoveredStats = clientPeer.Stats;
      await Assert.That(recoveredStats.PacketLossRate).IsLessThan(0.03);
      await Assert.That(recoveredStats.CongestionState).IsEqualTo(DatagramCongestionState.Healthy);
      await Assert.That(recoveredStats.RecommendedSendScale).IsEqualTo(1.0f);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task RttEstimator_ClampsNegativeRttAndRtoBoundsDirectly()
   {
      var time = new SimulatedTimeProvider();
      var estimator = new RttEstimator(
         minRtoMs: 75.0,
         maxRtoMs: 1500.0,
         tickInterval: TimeSpan.FromMilliseconds(10),
         timeProvider: time,
         nowTimestamp: time.GetTimestamp());

      // Negative sample clamps to 0.0ms and CurrentRtoMs clamps to MinRtoMs (75ms)
      estimator.RecordRttSample(-42.5);
      await Assert.That(estimator.SmoothedRttMs).IsEqualTo(0.0);
      await Assert.That(estimator.RttVarianceMs).IsEqualTo(0.0);
      await Assert.That(estimator.CurrentRtoMs).IsEqualTo(75.0);
      await Assert.That(estimator.GetCurrentRtoTicks(time)).IsEqualTo(TimeSpan.FromMilliseconds(75).Ticks);

      // Extreme spike sample clamps CurrentRtoMs to MaxRtoMs (1500ms)
      estimator.RecordRttSample(10_000.0);
      await Assert.That(estimator.CurrentRtoMs).IsEqualTo(1500.0);
      await Assert.That(estimator.GetCurrentRtoTicks(time)).IsEqualTo(TimeSpan.FromMilliseconds(1500).Ticks);

      // Mid-range sample produces exact RFC 6298 initial estimate on a fresh estimator
      var fresh = new RttEstimator(50.0, 2000.0, TimeSpan.FromMilliseconds(10), time, time.GetTimestamp());
      fresh.RecordRttSample(100.0);
      // SRTT = 100, RTTVAR = 50, RTO = 100 + max(10, 4*50) = 300ms
      await Assert.That(fresh.SmoothedRttMs).IsEqualTo(100.0);
      await Assert.That(fresh.RttVarianceMs).IsEqualTo(50.0);
      await Assert.That(fresh.CurrentRtoMs).IsEqualTo(300.0);
   }

   [Test]
   public async Task TimeSync_NegativeClockOffset_ServerBehindClient_TracksEstimatedRemoteUtcNow()
   {
      var clientTime = new SimulatedTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, 500, TimeSpan.Zero));
      var serverTime = new SimulatedTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, 0, TimeSpan.Zero)); // 500ms behind client!

      var hub = new SimulatedNetworkHub(
         seed: 8103,
         chaos: new SimulatedChaosProfile
         {
            MinLatency = TimeSpan.FromMilliseconds(15),
            MaxLatency = TimeSpan.FromMilliseconds(15)
         },
         time: clientTime);

      var (server, client, clientPeer, _) = await ConnectPairAsync(
         hub,
         CreateOptions(timeSyncInterval: TimeSpan.FromMilliseconds(100)),
         CreateOptions(timeSyncInterval: TimeSpan.FromMilliseconds(100)),
         port: 11203,
         serverTime: serverTime,
         clientTime: clientTime);

      for (var i = 0; i < 30; i++)
      {
         client.Tick();
         AdvanceClocks(hub, serverTime, clientTime, TimeSpan.FromMilliseconds(15));
         server.Tick();
         AdvanceClocks(hub, serverTime, clientTime, TimeSpan.FromMilliseconds(15));
         server.PollEvents(_ => { });
         client.PollEvents(_ => { });
      }

      var offsetTicks = clientPeer.Stats.EstimatedClockOffsetTicks;
      await Assert.That(offsetTicks).IsLessThan(0L);
      await Assert.That(Math.Abs(TimeSpan.FromTicks(offsetTicks).TotalMilliseconds - (-500.0))).IsLessThan(30.0);

      var remoteDeltaMs = Math.Abs((clientPeer.EstimatedRemoteUtcNow - serverTime.GetUtcNow()).TotalMilliseconds);
      await Assert.That(remoteDeltaMs).IsLessThan(30.0);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task TimeSyncPing_FromMigratedClientEndPoint_MigratesPeerAndRepliesTimeSyncPongToNewEndPoint()
   {
      var clientTime = new SimulatedTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, 0, TimeSpan.Zero));
      var serverTime = new SimulatedTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, 300, TimeSpan.Zero));
      var hub = new SimulatedNetworkHub(seed: 8104, time: clientTime);

      var oldEp = new IPEndPoint(IPAddress.Loopback, 52101);
      var newEp = new IPEndPoint(IPAddress.Parse("10.22.33.44"), 52102);
      var clientTransport = hub.CreateTransport();

      // Long KeepAlive (10s) and short TimeSyncInterval (100ms) so TimeSyncPing is the FIRST packet from newEp!
      var (server, client, clientPeer, serverPeer) = await ConnectPairAsync(
         hub,
         CreateOptions(keepAliveInterval: TimeSpan.FromSeconds(10), timeSyncInterval: TimeSpan.FromMilliseconds(100)),
         CreateOptions(keepAliveInterval: TimeSpan.FromSeconds(10), timeSyncInterval: TimeSpan.FromMilliseconds(100)),
         port: 11204,
         serverTime: serverTime,
         clientTime: clientTime,
         clientTransport: clientTransport,
         clientBindEp: oldEp);

      // Migrate client before any TimeSyncPing has fired
      hub.MigrateEndpoint(clientTransport, newEp);

      IPEndPoint? pingSource = null;
      IPEndPoint? pongDest = null;
      hub.OnPacketSending = (src, dst, raw) =>
      {
         if (DatagramWireHeader.TryRead(raw, out var hdr))
         {
            if (hdr.Kind == DatagramPacketKind.TimeSyncPing) pingSource = src;
            if (hdr.Kind == DatagramPacketKind.TimeSyncPong) pongDest = dst;
         }
         return true;
      };

      // Advance past TimeSyncInterval (100ms) without queuing any Data!
      AdvanceClocks(hub, serverTime, clientTime, TimeSpan.FromMilliseconds(120));
      client.Tick(); // Emits TimeSyncPing from newEp
      server.Tick(); // Processes TimeSyncPing -> migrates peer -> emits TimeSyncPong to newEp!
      client.Tick(); // Receives TimeSyncPong on newEp -> records +300ms clock offset!

      IPEndPoint? migratedOld = null;
      IPEndPoint? migratedNew = null;
      server.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.PeerMigrated)
         {
            migratedOld = evt.PreviousEndPoint;
            migratedNew = evt.NewEndPoint;
         }
      });
      client.PollEvents(_ => { });

      await Assert.That(pingSource).IsEqualTo(newEp);
      await Assert.That(pongDest).IsEqualTo(newEp);
      await Assert.That(migratedOld).IsEqualTo(oldEp);
      await Assert.That(migratedNew).IsEqualTo(newEp);
      await Assert.That(serverPeer.RemoteEndPoint).IsEqualTo(newEp);
      await Assert.That(Math.Abs(TimeSpan.FromTicks(clientPeer.Stats.EstimatedClockOffsetTicks).TotalMilliseconds - 300.0)).IsLessThan(20.0);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task ExponentialRtoBackoff_Doubles1x2x4x8x16xAndClampsAtMaxRtoMs()
   {
      // Case 1: MinRtoMs=100, MaxRtoMs=1200 -> exact retry gaps: 100, 200, 400, 800, 1200 (16x=1600 clamped to 1200)
      await VerifyBackoffSchedule(minRtoMs: 100.0, maxRtoMs: 1200.0, port: 11205, expectedGapsMs: [100, 200, 400, 800, 1200]);

      // Case 2: MinRtoMs=50, MaxRtoMs=2000 -> exact retry gaps: 50, 100, 200, 400, 800, 800 (shift capped at 4 => 16x=800)
      await VerifyBackoffSchedule(minRtoMs: 50.0, maxRtoMs: 2000.0, port: 11206, expectedGapsMs: [50, 100, 200, 400, 800, 800]);

      static async Task VerifyBackoffSchedule(double minRtoMs, double maxRtoMs, int port, int[] expectedGapsMs)
      {
         var hub = new SimulatedNetworkHub(seed: 8105 + port);
         var (server, client, clientPeer, _) = await ConnectPairAsync(
            hub,
            CreateOptions(minRtoMs: minRtoMs, maxRtoMs: maxRtoMs, keepAliveInterval: TimeSpan.FromSeconds(10)),
            CreateOptions(minRtoMs: minRtoMs, maxRtoMs: maxRtoMs, keepAliveInterval: TimeSpan.FromSeconds(10)),
            port: port);

         // Send 1 clean packet at 0ms latency and ACK it so CurrentRtoMs locks to exact MinRtoMs!
         clientPeer.TrySend(0, "prime-rtt"u8);
         client.Tick();
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick(); // delayed ACK returns with 20ms RTT? Better: send 2 packets so server ACKs at 0ms -> RTT=0 -> RTO=MinRtoMs!

         // Re-prime with 2 packets for exact 0ms RTT -> CurrentRtoMs == MinRtoMs
         var p700 = new byte[700];
         for (var i = 0; i < 40; i++)
         {
            clientPeer.TrySend(1, p700);
            clientPeer.TrySend(1, p700);
            client.Tick();
            server.Tick(); // 0ms immediate ACK
            client.Tick(); // records 0ms RTT sample
            server.PollEvents(_ => { });
            client.PollEvents(_ => { });
         }
         await Assert.That(clientPeer.Stats.CurrentRtoMs).IsEqualTo(minRtoMs);

         // Now drop ALL client Data packets and record exact virtual timestamps of initial send + retries!
         var sendTimestampsMs = new List<double>();
         var origin = hub.Time.GetUtcNow();

         hub.OnPacketSending = (src, _, raw) =>
         {
            if (src.Equals(client.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
            {
               sendTimestampsMs.Add((hub.Time.GetUtcNow() - origin).TotalMilliseconds);
               return false;
            }
            return true;
         };

         clientPeer.TrySend(0, "backoff-probe"u8);
         client.Tick(); // Initial send at t = 0ms

         var neededTotal = expectedGapsMs.Length + 1;
         for (var step = 0; step < 1200 && sendTimestampsMs.Count < neededTotal; step++)
         {
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(5));
            client.Tick();
         }

         await Assert.That(sendTimestampsMs.Count).IsEqualTo(neededTotal);
         for (var i = 0; i < expectedGapsMs.Length; i++)
         {
            var actualGap = sendTimestampsMs[i + 1] - sendTimestampsMs[i];
            await Assert.That(Math.Abs(actualGap - expectedGapsMs[i])).IsLessThanOrEqualTo(5.0);
         }

         await client.DisposeAsync();
         await server.DisposeAsync();
      }
   }

   [Test]
   public async Task AckTiming_DelayedAckVsPiggybackingVsRfc1122ImmediateAck()
   {
      var hub = new SimulatedNetworkHub(seed: 8107);
      var (server, client, clientPeer, serverPeer) = await ConnectPairAsync(
         hub,
         CreateOptions(keepAliveInterval: TimeSpan.FromSeconds(10)),
         CreateOptions(keepAliveInterval: TimeSpan.FromSeconds(10)),
         port: 11207);

      var serverAckOnlyCount = 0;
      var serverDataCount = 0;
      uint lastServerDataAckSeq = 0;

      hub.OnPacketSending = (src, _, raw) =>
      {
         if (src.Equals(server.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var hdr))
         {
            if (hdr.Kind == DatagramPacketKind.AckOnly) serverAckOnlyCount++;
            if (hdr.Kind == DatagramPacketKind.Data)
            {
               serverDataCount++;
               lastServerDataAckSeq = hdr.AckSeq;
            }
         }
         return true;
      };

      // 1. Single Data packet -> +0ms: 0 AckOnly, +5ms: 0 AckOnly, +16ms: 1 AckOnly!
      clientPeer.TrySend(0, "one-pkt"u8);
      client.Tick();
      server.Tick(); // +0ms
      await Assert.That(serverAckOnlyCount).IsEqualTo(0);

      hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(5));
      server.Tick(); // +5ms (< ~15.4ms delayedAckTicks)
      await Assert.That(serverAckOnlyCount).IsEqualTo(0);

      hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(11)); // total +16ms (>= delayedAckTicks)
      server.Tick();
      await Assert.That(serverAckOnlyCount).IsEqualTo(1);
      client.Tick();
      server.PollEvents(_ => { });
      client.PollEvents(_ => { });

      // 2. Piggybacking: 1 incoming Data packet + immediate outbound server Data -> 0 separate AckOnly!
      serverAckOnlyCount = 0;
      serverDataCount = 0;
      uint clientSentSeq = 0;
      var prevInterceptor = hub.OnPacketSending;
      hub.OnPacketSending = (src, dst, raw) =>
      {
         if (src.Equals(client.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var chdr) && chdr.Kind == DatagramPacketKind.Data)
         {
            clientSentSeq = chdr.PacketSeq;
         }
         return prevInterceptor!(src, dst, raw);
      };

      clientPeer.TrySend(0, "needs-ack"u8);
      client.Tick();
      server.Tick(); // Processes incoming Data -> _ackDirty = true, 0 AckOnly yet
      await Assert.That(serverAckOnlyCount).IsEqualTo(0);

      serverPeer.TrySend(0, "piggyback-reply"u8);
      hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(2));
      server.Tick(); // Sends Data packet carrying piggybacked ACK, resets _ackDirty!
      await Assert.That(serverDataCount).IsEqualTo(1);
      await Assert.That(lastServerDataAckSeq).IsEqualTo(clientSentSeq);
      await Assert.That(serverAckOnlyCount).IsEqualTo(0);

      // Even after +25ms, no stray AckOnly should be emitted because ACK was already piggybacked!
      hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(25));
      server.Tick();
      await Assert.That(serverAckOnlyCount).IsEqualTo(0);
      client.Tick();
      server.PollEvents(_ => { });
      client.PollEvents(_ => { });

      // 3. RFC-1122 immediate ACK: 2 incoming Data packets -> server emits AckOnly immediately at +0ms!
      serverAckOnlyCount = 0;
      clientPeer.TrySend(0, "burst-1"u8);
      client.Tick();
      clientPeer.TrySend(0, "burst-2"u8);
      client.Tick();

      server.Tick(); // Receives 2 Data packets -> _unackedDataPacketsReceived == 2 -> immediate AckOnly at +0ms!
      await Assert.That(serverAckOnlyCount).IsEqualTo(1);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task TokenBucketPacer_JumboDatagramExceedingBurst_ClampsNegativeDebtAndNeverDeadlocks()
   {
      // 1. Direct unit test on TokenBucketPacer invariants
      var time = new SimulatedTimeProvider();
      // burstBytes = 1024 is floored internally to Math.Max(2048, 1024) = 2048
      var pacer = new TokenBucketPacer(maxBytesPerSecond: 10_000, burstBytes: 1024, nowTimestamp: time.GetTimestamp());

      // Jumbo 5500B > 2048B burst: allowed at t=0 because availableTokens (2048) >= 50% burst (1024)
      await Assert.That(pacer.CanSend(5500, time.GetTimestamp(), time)).IsTrue();

      // Consume 5500B -> 2048 - 5500 = -3452, clamped at -_burstBytes (-2048)!
      pacer.Consume(5500, time.GetTimestamp(), time);
      await Assert.That(pacer.CanSend(5500, time.GetTimestamp(), time)).IsFalse();

      // At +300ms (+3000B): -2048 + 3000 = +952 < 1024 (50% burst) -> still blocked
      time.Advance(TimeSpan.FromMilliseconds(300));
      await Assert.That(pacer.CanSend(5500, time.GetTimestamp(), time)).IsFalse();

      // At +310ms (+3100B total): -2048 + 3100 = +1052 >= 1024 (50% burst) -> allowed!
      // (If debt had NOT clamped at -2048, tokens would be -3452 + 3100 = -352 and still blocked!)
      time.Advance(TimeSpan.FromMilliseconds(10));
      await Assert.That(pacer.CanSend(5500, time.GetTimestamp(), time)).IsTrue();

      // Uncapped pacer always allows sending
      var uncapped = new TokenBucketPacer(maxBytesPerSecond: null, burstBytes: 0, nowTimestamp: time.GetTimestamp());
      await Assert.That(uncapped.CanSend(1_000_000, time.GetTimestamp(), time)).IsTrue();
      uncapped.Consume(1_000_000, time.GetTimestamp(), time);
      await Assert.That(uncapped.CanSend(1_000_000, time.GetTimestamp(), time)).IsTrue();

      // 2. End-to-end DatagramHost verification with 5500B jumbo datagrams & PacingBurstBytes=1024 (floored to 2048)
      var hub = new SimulatedNetworkHub(seed: 8108);
      var (server, client, clientPeer, _) = await ConnectPairAsync(
         hub,
         CreateOptions(maxDatagramSize: 6000, maxBytesPerSecondPerPeer: 10_000, pacingBurstBytes: 1024),
         CreateOptions(maxDatagramSize: 6000, maxBytesPerSecondPerPeer: 10_000, pacingBurstBytes: 1024),
         port: 11208);

      var jumbo = new byte[5500];
      new Random(88).NextBytes(jumbo);

      for (var i = 0; i < 3; i++)
      {
         await Assert.That(clientPeer.TrySend(0, jumbo)).IsEqualTo(DatagramSendResult.Queued);
      }

      // First tick sends at most 1 jumbo datagram (debt drops to -2048)
      var sentBefore = clientPeer.Stats.DatagramsSent;
      client.Tick();
      await Assert.That(clientPeer.Stats.DatagramsSent - sentBefore).IsEqualTo(1L);

      // Subsequent ticks over ~1.5s refill tokens to >=50% burst and deliver all 3 jumbo datagrams cleanly!
      var received = new List<byte[]>();
      for (var t = 0; t < 40 && received.Count < 3; t++)
      {
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(50));
         client.Tick();
         server.Tick();
         server.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.MessageReceived && evt.ChannelId == 0)
            {
               received.Add(evt.Payload.ToArray());
            }
         });
         client.PollEvents(_ => { });
      }

      await Assert.That(received.Count).IsEqualTo(3);
      for (var i = 0; i < 3; i++)
      {
         await Assert.That(received[i]).IsEquivalentTo(jumbo);
      }

      await client.DisposeAsync();
      await server.DisposeAsync();
   }
}
