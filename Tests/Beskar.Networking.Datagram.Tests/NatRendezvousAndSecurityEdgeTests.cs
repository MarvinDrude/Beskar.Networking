using System.Buffers.Binary;
using System.Diagnostics.Metrics;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using Beskar.Networking.Datagram.Enums;
using Beskar.Networking.Datagram.Nat;
using Beskar.Networking.Datagram.Options;
using Beskar.Networking.Datagram.Protocol;
using Beskar.Networking.Datagram.Security;
using Beskar.Networking.Datagram.Telemetry;
using Beskar.Networking.Datagram.Transport;

namespace Beskar.Networking.Datagram.Tests;

public class NatRendezvousAndSecurityEdgeTests
{
   private static DatagramOptions CreateOptions(
      DatagramSecurityMode mode = DatagramSecurityMode.Aead,
      DatagramAeadCipher cipher = DatagramAeadCipher.Auto,
      bool padConnectRequests = true,
      TimeSpan? connectTimeout = null,
      TimeSpan? challengeCookieLifetime = null)
   {
      return new DatagramOptions
      {
         ManualTick = true,
         DispatchMode = DatagramEventDispatchMode.Poll,
         MaxBytesPerSecondPerPeer = null,
         TimeSyncInterval = TimeSpan.Zero,
         ConnectTimeout = connectTimeout ?? TimeSpan.FromSeconds(5),
         HandshakeRetryInterval = TimeSpan.FromMilliseconds(100),
         PeerTimeout = TimeSpan.FromSeconds(15),
         Security = new DatagramSecurityOptions
         {
            Mode = mode,
            AeadCipher = cipher,
            PadConnectRequests = padConnectRequests,
            ChallengeCookieLifetime = challengeCookieLifetime ?? TimeSpan.FromSeconds(10)
         }
      }
      .AddChannel(0, DatagramDeliveryMode.ReliableOrdered)
      .AddChannel(1, DatagramDeliveryMode.UnreliableUnordered);
   }

   private static async Task<(DatagramHost Server, DatagramHost Client, DatagramPeer ClientPeer, DatagramPeer ServerPeer)>
      ConnectPairAsync(SimulatedNetworkHub hub, DatagramOptions? serverOpts = null, DatagramOptions? clientOpts = null, int port = 11300)
   {
      var serverEp = new IPEndPoint(IPAddress.Loopback, port);
      var server = new DatagramHost(serverEp, serverOpts ?? CreateOptions(), hub.CreateTransport(), hub.Time);
      var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), clientOpts ?? CreateOptions(), hub.CreateTransport(), hub.Time);
      server.Start();
      client.Start();

      var ct = client.ConnectAsync(serverEp);
      for (var i = 0; i < 40 && !ct.IsCompleted && client.PeerCount == 0; i++)
      {
         client.Tick();
         if (client.PeerCount > 0) break;
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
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

   private static async Task<IPEndPoint?> DiscoverWithManualTickAsync(
      SimulatedNetworkHub hub,
      DatagramHost client,
      IPEndPoint rdvEp,
      byte[] nodeId,
      IPEndPoint? lanHint = null,
      TimeSpan? timeout = null)
   {
      var task = client.DiscoverPublicEndPointAsync(rdvEp, nodeId, lanHint: lanHint, timeout: timeout ?? TimeSpan.FromSeconds(2)).AsTask();
      for (var i = 0; i < 80 && !task.IsCompleted; i++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(10));
         if (!task.IsCompleted)
         {
            await Task.Delay(5);
         }
      }
      return await task.WaitAsync(TimeSpan.FromSeconds(2));
   }

   private static byte[] BuildRawControlPacket(DatagramPacketKind kind, ReadOnlySpan<byte> body, bool withCrc, bool isEncrypted = false, uint sessionToken = 0, uint packetSeq = 0)
   {
      var trailerLen = withCrc ? Crc32C.Size : 0;
      var packet = new byte[DatagramWireHeader.Size + body.Length + trailerLen];
      var header = new DatagramWireHeader(kind, DatagramWireHeader.CurrentVersion, isEncrypted, sessionToken, packetSeq, 0, 0);
      header.Write(packet.AsSpan(0, DatagramWireHeader.Size));
      body.CopyTo(packet.AsSpan(DatagramWireHeader.Size, body.Length));
      if (withCrc)
      {
         var crc = Crc32C.Compute(packet.AsSpan(0, DatagramWireHeader.Size + body.Length));
         BinaryPrimitives.WriteUInt32LittleEndian(packet.AsSpan(DatagramWireHeader.Size + body.Length, Crc32C.Size), crc);
      }
      return packet;
   }

   // =========================================================================
   // 1. NAT HOLE PUNCHING EDGE CASES
   // =========================================================================

   [Test]
   public async Task PunchAsync_LanFallbackWhenPublicEndPointBlackholed_ResolvesPeerLanEndPoint()
   {
      var hub = new SimulatedNetworkHub(seed: 9101);
      var lanEpA = new IPEndPoint(IPAddress.Loopback, 53101);
      var lanEpB = new IPEndPoint(IPAddress.Loopback, 53102);
      var blackholedPublicA = new IPEndPoint(IPAddress.Parse("198.51.100.11"), 61001);
      var blackholedPublicB = new IPEndPoint(IPAddress.Parse("198.51.100.22"), 61002);

      // Explicitly drop anything aimed at the public NAT endpoints
      hub.OnPacketSending = (_, dst, _) => !dst.Equals(blackholedPublicA) && !dst.Equals(blackholedPublicB);

      await using var hostA = new DatagramHost(lanEpA, CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      await using var hostB = new DatagramHost(lanEpB, CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      hostA.Start();
      hostB.Start();

      const ulong token = 0xAABB_CCDD_0011_2233UL;
      var punchOpts = new DatagramPunchOptions
      {
         ProbeInterval = TimeSpan.FromMilliseconds(30),
         Timeout = TimeSpan.FromSeconds(2)
      };

      var taskA = hostA.PunchAsync(blackholedPublicB, lanEpB, token, punchOpts).AsTask();
      var taskB = hostB.PunchAsync(blackholedPublicA, lanEpA, token, punchOpts).AsTask();

      for (var i = 0; i < 30 && (!taskA.IsCompleted || !taskB.IsCompleted); i++)
      {
         hostA.Tick();
         hostB.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      }

      var resA = await taskA;
      var resB = await taskB;

      await Assert.That(resA.Succeeded).IsTrue();
      await Assert.That(resA.NeedsRelayFallback).IsFalse();
      await Assert.That(resA.ResolvedEndPoint).IsEqualTo(lanEpB);
      await Assert.That(resB.Succeeded).IsTrue();
      await Assert.That(resB.ResolvedEndPoint).IsEqualTo(lanEpA);
   }

   [Test]
   public async Task PunchAsync_RecentPunchTokensRepliesToTrailingProbe_AndStopsReplyingAfterExpiry()
   {
      var hub = new SimulatedNetworkHub(seed: 9102);
      var epA = new IPEndPoint(IPAddress.Loopback, 53111);
      var epB = new IPEndPoint(IPAddress.Loopback, 53112);

      await using var hostA = new DatagramHost(epA, CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      await using var hostB = new DatagramHost(epB, CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      hostA.Start();
      hostB.Start();

      const ulong token = 0x5544_3322_1100_9988UL;
      var dropReplyFromA = true;
      var repliesFromAAfterExpiry = 0;
      var trackingPostExpiry = false;

      hub.OnPacketSending = (src, dst, raw) =>
      {
         if (!src.Equals(epA)) return true;
         if (!DatagramWireHeader.TryRead(raw, out var hdr) || hdr.Kind != DatagramPacketKind.PunchProbe) return true;
         var body = raw.AsSpan(DatagramWireHeader.Size, raw.Length - DatagramWireHeader.Size - Crc32C.Size);
         if (DatagramRendezvousCodec.TryReadPunchProbe(body, out _, out var isReply) && isReply)
         {
            if (dropReplyFromA) return false;
            if (trackingPostExpiry) repliesFromAAfterExpiry++;
         }
         return true;
      };

      var punchOpts = new DatagramPunchOptions
      {
         ProbeInterval = TimeSpan.FromMilliseconds(40),
         Timeout = TimeSpan.FromSeconds(2)
      };

      var punchA = hostA.PunchAsync(epB, null, token, punchOpts).AsTask();
      var punchB = hostB.PunchAsync(epA, null, token, punchOpts).AsTask();

      // Step until A finishes (B's reply reached A) while A's reply to B was dropped!
      for (var i = 0; i < 15 && !punchA.IsCompleted; i++)
      {
         hostA.Tick();
         hostB.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      }

      var resA = await punchA;
      await Assert.That(resA.Succeeded).IsTrue();
      await Assert.That(punchB.IsCompleted).IsFalse();

      // Stop dropping A's replies -> B sends another probe -> A responds from _recentPunchTokens so B succeeds!
      dropReplyFromA = false;
      for (var i = 0; i < 15 && !punchB.IsCompleted; i++)
      {
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(25));
         hostB.Tick();
         hostA.Tick();
         hostB.Tick();
      }

      var resB = await punchB;
      await Assert.That(resB.Succeeded).IsTrue();
      await Assert.That(resB.ResolvedEndPoint).IsEqualTo(epA);

      // Advance 3.5 seconds (> 3s TTL of _recentPunchTokens) and inject a raw trailing probe -> A MUST NOT reply!
      hub.AdvanceAndDeliver(TimeSpan.FromSeconds(3.5));
      hostA.Tick(); // cleans up expired _recentPunchTokens

      trackingPostExpiry = true;
      Span<byte> probeBody = stackalloc byte[9];
      DatagramRendezvousCodec.WritePunchProbe(probeBody, token, isReply: false);
      var rawProbe = BuildRawControlPacket(DatagramPacketKind.PunchProbe, probeBody, withCrc: true);
      hub.InjectRawPacket(epB, epA, rawProbe);
      hostA.Tick();

      await Assert.That(repliesFromAAfterExpiry).IsEqualTo(0);
   }

   [Test]
   public async Task PunchAndDiscover_DuplicateTokenThrows_CancellationCleansUpStateForReuse_AndUnreachablePunchAndConnectReturnsNull()
   {
      var hub = new SimulatedNetworkHub(seed: 9103);
      var rdvEp = new IPEndPoint(IPAddress.Loopback, 11303);
      var rdvOpts = new DatagramOptions { Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C } };
      await using var rdv = new DatagramRendezvousServer(rdvEp, hub.CreateTransport(), rdvOpts, hub.Time);
      rdv.Start();

      var epA = new IPEndPoint(IPAddress.Loopback, 53121);
      var epB = new IPEndPoint(IPAddress.Loopback, 53122);
      await using var hostA = new DatagramHost(epA, CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      await using var hostB = new DatagramHost(epB, CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      hostA.Start();
      hostB.Start();

      // 1. Duplicate active punch token throws InvalidOperationException; cancelling cleans up state so token can be reused!
      const ulong sharedToken = 0x1010_2020UL;
      using var punchCts = new CancellationTokenSource();
      var firstPunch = hostA.PunchAsync(epB, null, sharedToken, ct: punchCts.Token).AsTask();

      await Assert.That(async () => { await hostA.PunchAsync(epB, null, sharedToken); })
         .Throws<InvalidOperationException>();

      await punchCts.CancelAsync();
      await Assert.That(async () => { await firstPunch; }).Throws<OperationCanceledException>();

      // Reusing exact same token now succeeds cleanly without InvalidOperationException!
      var reuseA = hostA.PunchAsync(epB, null, sharedToken).AsTask();
      var reuseB = hostB.PunchAsync(epA, null, sharedToken).AsTask();
      for (var i = 0; i < 20 && (!reuseA.IsCompleted || !reuseB.IsCompleted); i++)
      {
         hostA.Tick();
         hostB.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      }
      await Assert.That((await reuseA).Succeeded).IsTrue();
      await Assert.That((await reuseB).Succeeded).IsTrue();

      // 2. Cancelling DiscoverPublicEndPointAsync throws OperationCanceledException and cleans up for reuse!
      hub.OnPacketSending = (_, _, _) => false; // block discovery while we cancel
      using var discCts = new CancellationTokenSource();
      var cancelledDisc = hostA.DiscoverPublicEndPointAsync(rdvEp, "reusable-node"u8.ToArray(), ct: discCts.Token).AsTask();
      await discCts.CancelAsync();
      await Assert.That(async () => { await cancelledDisc; }).Throws<OperationCanceledException>();

      hub.OnPacketSending = null;
      var mapped = await DiscoverWithManualTickAsync(hub, hostA, rdvEp, "reusable-node"u8.ToArray());
      await Assert.That(mapped).IsEqualTo(epA);

      // 3. PunchAndConnectAsync to unreachable peer returns null
      var unreachableEp = new IPEndPoint(IPAddress.Loopback, 59999);
      var connectTask = hostA.PunchAndConnectAsync(
         unreachableEp,
         peerLanEndPoint: null,
         punchToken: 0xDEAD_BEEFUL,
         punchOptions: new DatagramPunchOptions
         {
            ProbeInterval = TimeSpan.FromMilliseconds(30),
            Timeout = TimeSpan.FromMilliseconds(150)
         });

      for (var i = 0; i < 20 && !connectTask.IsCompleted; i++)
      {
         hostA.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(25));
      }

      var resultPeer = await connectTask;
      await Assert.That(resultPeer).IsNull();
      await Assert.That(hostA.PeerCount).IsEqualTo(0);
   }

   [Test]
   public async Task NatAndConnectGuards_ValidateNodeIdBounds_CancelPendingOnDispose_AndThrowObjectDisposedAfterDispose()
   {
      var hub = new SimulatedNetworkHub(seed: 9104);
      var rdvEp = new IPEndPoint(IPAddress.Loopback, 11304);
      var targetEp = new IPEndPoint(IPAddress.Loopback, 11305);

      var host = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      host.Start();

      // Empty and 65-byte nodeId throw ArgumentOutOfRangeException
      await Assert.That(async () => { await host.DiscoverPublicEndPointAsync(rdvEp, ReadOnlyMemory<byte>.Empty); })
         .Throws<ArgumentOutOfRangeException>();
      await Assert.That(async () => { await host.DiscoverPublicEndPointAsync(rdvEp, new byte[65]); })
         .Throws<ArgumentOutOfRangeException>();

      // Start pending DiscoverPublicEndPointAsync and PunchAsync, then DisposeAsync -> BOTH must cancel!
      var pendingDisc = host.DiscoverPublicEndPointAsync(rdvEp, "pending-node"u8.ToArray()).AsTask();
      var pendingPunch = host.PunchAsync(targetEp, null, 0x9999UL).AsTask();

      await host.DisposeAsync();

      await Assert.That(async () => { await pendingDisc; }).Throws<OperationCanceledException>();
      await Assert.That(async () => { await pendingPunch; }).Throws<OperationCanceledException>();

      // Post-dispose calls throw ObjectDisposedException
      await Assert.That(async () => { await host.DiscoverPublicEndPointAsync(rdvEp, "node"u8.ToArray()); })
         .Throws<ObjectDisposedException>();
      await Assert.That(async () => { await host.PunchAsync(targetEp, null, 1UL); })
         .Throws<ObjectDisposedException>();
      await Assert.That(async () => { await host.ConnectAsync(targetEp); })
         .Throws<ObjectDisposedException>();
   }

   // =========================================================================
   // 2. RENDEZVOUS SERVER EDGE CASES
   // =========================================================================

   [Test]
   public async Task RendezvousServer_ReRegisterExistingNodeAtCapacityFromNewEndPoint_UpdatesAndRefreshesTtlWithoutEvictingOthers()
   {
      var hub = new SimulatedNetworkHub(seed: 9105);
      var rdvEp = new IPEndPoint(IPAddress.Loopback, 11310);
      var rdvOpts = new DatagramOptions { Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C } };

      await using var rdv = new DatagramRendezvousServer(rdvEp, hub.CreateTransport(), rdvOpts, hub.Time);
      rdv.MaxRegistrations = 3;
      rdv.RegistrationTtl = TimeSpan.FromSeconds(10);
      rdv.Start();

      var transportA = hub.CreateTransport();
      await using var hostA = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 53201), CreateOptions(DatagramSecurityMode.Crc32C), transportA, hub.Time);
      await using var hostB = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 53202), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      await using var hostC = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 53203), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      hostA.Start();
      hostB.Start();
      hostC.Start();

      // Register A at t=0, B at t=2s, C at t=4s -> fills MaxRegistrations=3
      await Assert.That(await DiscoverWithManualTickAsync(hub, hostA, rdvEp, "node-A"u8.ToArray())).IsEqualTo(hostA.LocalEndPoint);
      hub.AdvanceAndDeliver(TimeSpan.FromSeconds(2));
      await Assert.That(await DiscoverWithManualTickAsync(hub, hostB, rdvEp, "node-B"u8.ToArray())).IsEqualTo(hostB.LocalEndPoint);
      hub.AdvanceAndDeliver(TimeSpan.FromSeconds(2));
      await Assert.That(await DiscoverWithManualTickAsync(hub, hostC, rdvEp, "node-C"u8.ToArray())).IsEqualTo(hostC.LocalEndPoint);
      await Assert.That(rdv.RegistrationCount).IsEqualTo(3);

      // Advance to t=8s, migrate A to a new endpoint, and re-register "node-A" -> refreshes TTL & updates endpoint WITHOUT evicting B or C!
      hub.AdvanceAndDeliver(TimeSpan.FromSeconds(4));
      var newEpA = hub.MigrateEndpoint(transportA, new IPEndPoint(IPAddress.Parse("10.10.20.30"), 53299));
      var remappedA = await DiscoverWithManualTickAsync(hub, hostA, rdvEp, "node-A"u8.ToArray());
      await Assert.That(remappedA).IsEqualTo(newEpA);
      await Assert.That(rdv.RegistrationCount).IsEqualTo(3);

      // Advance 3s (t=11s: A would have expired without refresh; B age=9s < 10s; C age=7s < 10s -> ALL 3 alive!)
      hub.AdvanceAndDeliver(TimeSpan.FromSeconds(3));

      var introOnB = new TaskCompletionSource<DatagramPunchIntroduction>(TaskCreationOptions.RunContinuationsAsynchronously);
      var introOnC = new TaskCompletionSource<DatagramPunchIntroduction>(TaskCreationOptions.RunContinuationsAsynchronously);
      hostB.Events.PunchIntroduced = (intro, _) => { introOnB.TrySetResult(intro); return ValueTask.CompletedTask; };
      hostC.Events.PunchIntroduced = (intro, _) => { introOnC.TrySetResult(intro); return ValueTask.CompletedTask; };

      hostA.RequestIntroduction(rdvEp, "node-A"u8, "node-B"u8, 0xA1UL);
      hostA.RequestIntroduction(rdvEp, "node-A"u8, "node-C"u8, 0xA2UL);

      for (var i = 0; i < 40 && (!introOnB.Task.IsCompleted || !introOnC.Task.IsCompleted); i++)
      {
         hostA.Tick();
         hostB.Tick();
         hostC.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(5));
         if (!introOnB.Task.IsCompleted || !introOnC.Task.IsCompleted)
         {
            await Task.Delay(5);
         }
      }

      var gotB = await introOnB.Task.WaitAsync(TimeSpan.FromSeconds(2));
      var gotC = await introOnC.Task.WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(gotB.PeerPublicEndPoint).IsEqualTo(newEpA);
      await Assert.That(gotC.PeerPublicEndPoint).IsEqualTo(newEpA);
      await Assert.That(rdv.RegistrationCount).IsEqualTo(3);
   }

   [Test]
   public async Task RendezvousServer_AutomaticExpiryPurgeOn64thRegisterOp_RemovesExpiredEntries()
   {
      var hub = new SimulatedNetworkHub(seed: 9106);
      var rdvEp = new IPEndPoint(IPAddress.Loopback, 11311);
      var rdvOpts = new DatagramOptions { Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C } };

      await using var rdv = new DatagramRendezvousServer(rdvEp, hub.CreateTransport(), rdvOpts, hub.Time);
      rdv.MaxRegistrations = 1000;
      rdv.RegistrationTtl = TimeSpan.FromSeconds(5);
      rdv.Start();

      await using var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      client.Start();

      // Op #1: register node that will expire
      await Assert.That(await DiscoverWithManualTickAsync(hub, client, rdvEp, "soon-expired"u8.ToArray())).IsEqualTo(client.LocalEndPoint);
      await Assert.That(rdv.RegistrationCount).IsEqualTo(1);

      // Advance past TTL (6s > 5s)
      hub.AdvanceAndDeliver(TimeSpan.FromSeconds(6));

      // Perform 63 register ops (total = 64 -> triggers automatic PurgeExpiredRegistrations via (& 63) == 0!)
      var keepNode = "active-keeper"u8.ToArray();
      for (var op = 0; op < 63; op++)
      {
         var mapped = await DiscoverWithManualTickAsync(hub, client, rdvEp, keepNode);
         await Assert.That(mapped).IsEqualTo(client.LocalEndPoint);
      }

      // Expired entry must have been purged automatically; only "active-keeper" remains!
      await Assert.That(rdv.RegistrationCount).IsEqualTo(1);
   }

   [Test]
   public async Task RendezvousServer_IntroduceWithFreshRequesterAndExpiredOrUnregisteredTarget_EvictsExpiredAndKeepsRequester()
   {
      var hub = new SimulatedNetworkHub(seed: 9107);
      var rdvEp = new IPEndPoint(IPAddress.Loopback, 11312);
      var rdvOpts = new DatagramOptions { Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C } };

      await using var rdv = new DatagramRendezvousServer(rdvEp, hub.CreateTransport(), rdvOpts, hub.Time);
      rdv.RegistrationTtl = TimeSpan.FromSeconds(5);
      rdv.Start();

      await using var requester = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      await using var staleTarget = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      await using var freshTarget = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
      requester.Start();
      staleTarget.Start();
      freshTarget.Start();

      // Register staleTarget at t=0, advance 4s, register requester at t=4s
      await Assert.That(await DiscoverWithManualTickAsync(hub, staleTarget, rdvEp, "stale-tgt"u8.ToArray())).IsEqualTo(staleTarget.LocalEndPoint);
      hub.AdvanceAndDeliver(TimeSpan.FromSeconds(4));
      await Assert.That(await DiscoverWithManualTickAsync(hub, requester, rdvEp, "fresh-req"u8.ToArray())).IsEqualTo(requester.LocalEndPoint);
      await Assert.That(rdv.RegistrationCount).IsEqualTo(2);

      var unexpectedIntroCount = 0;
      requester.Events.PunchIntroduced = (_, _) => { Interlocked.Increment(ref unexpectedIntroCount); return ValueTask.CompletedTask; };
      staleTarget.Events.PunchIntroduced = (_, _) => { Interlocked.Increment(ref unexpectedIntroCount); return ValueTask.CompletedTask; };

      // 1. Unregistered target sends no intro and keeps both existing registrations
      requester.RequestIntroduction(rdvEp, "fresh-req"u8, "ghost-node"u8, 0x11UL);
      for (var i = 0; i < 10; i++)
      {
         requester.Tick();
         await Task.Delay(5);
      }
      await Assert.That(Volatile.Read(ref unexpectedIntroCount)).IsEqualTo(0);
      await Assert.That(rdv.RegistrationCount).IsEqualTo(2);

      // 2. Advance 2s (t=6s -> stale-tgt age=6s expired, fresh-req age=2s still valid!)
      hub.AdvanceAndDeliver(TimeSpan.FromSeconds(2));
      requester.RequestIntroduction(rdvEp, "fresh-req"u8, "stale-tgt"u8, 0x22UL);
      for (var i = 0; i < 20 && rdv.RegistrationCount > 1; i++)
      {
         requester.Tick();
         staleTarget.Tick();
         await Task.Delay(5);
      }

      await Assert.That(Volatile.Read(ref unexpectedIntroCount)).IsEqualTo(0);
      await Assert.That(rdv.RegistrationCount).IsEqualTo(1); // stale-tgt evicted, fresh-req retained!

      // 3. Verify fresh-req was indeed kept by introducing it to a newly registered freshTarget
      var introToFresh = new TaskCompletionSource<DatagramPunchIntroduction>(TaskCreationOptions.RunContinuationsAsynchronously);
      freshTarget.Events.PunchIntroduced = (intro, _) => { introToFresh.TrySetResult(intro); return ValueTask.CompletedTask; };

      await Assert.That(await DiscoverWithManualTickAsync(hub, freshTarget, rdvEp, "fresh-tgt"u8.ToArray())).IsEqualTo(freshTarget.LocalEndPoint);
      freshTarget.RequestIntroduction(rdvEp, "fresh-tgt"u8, "fresh-req"u8, 0x33UL);

      for (var i = 0; i < 30 && !introToFresh.Task.IsCompleted; i++)
      {
         freshTarget.Tick();
         requester.Tick();
         await Task.Delay(5);
      }

      var intro = await introToFresh.Task.WaitAsync(TimeSpan.FromSeconds(2));
      await Assert.That(Encoding.UTF8.GetString(intro.PeerNodeId.Span)).IsEqualTo("fresh-req");
      await Assert.That(intro.PeerPublicEndPoint).IsEqualTo(requester.LocalEndPoint);
   }

   [Test]
   public async Task RendezvousServer_NullLanHint_SecurityModeNone_AndMalformedPacketsIgnoredSafely()
   {
      // Part 1: SecurityMode.None + explicit wire lanHint: null round-trip
      {
         var hub = new SimulatedNetworkHub(seed: 9108);
         var rdvEp = new IPEndPoint(IPAddress.Loopback, 11313);
         var noneOpts = new DatagramOptions { Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.None } };

         await using var rdv = new DatagramRendezvousServer(rdvEp, hub.CreateTransport(), noneOpts, hub.Time);
         rdv.Start();

         await using var hostA = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 53301), CreateOptions(DatagramSecurityMode.None), hub.CreateTransport(), hub.Time);
         await using var hostB = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 53302), CreateOptions(DatagramSecurityMode.None), hub.CreateTransport(), hub.Time);
         hostA.Start();
         hostB.Start();

         // Register hostA with wire-level lanHint: null directly (since DiscoverPublicEndPointAsync defaults null to LocalEndPoint)
         var rawRegBody = new byte[64];
         var regLen = DatagramRendezvousCodec.WriteRegister(rawRegBody, "node-null-lan"u8, lanHint: null);
         var rawRegPkt = BuildRawControlPacket(DatagramPacketKind.RendezvousRegister, rawRegBody.AsSpan(0, regLen), withCrc: false);
         hub.InjectRawPacket(hostA.LocalEndPoint!, rdvEp, rawRegPkt);

         for (var i = 0; i < 30 && rdv.RegistrationCount == 0; i++)
         {
            await Task.Delay(5);
         }
         await Assert.That(rdv.RegistrationCount).IsEqualTo(1);

         // Register hostB normally over SecurityMode.None
         var mappedB = await DiscoverWithManualTickAsync(hub, hostB, rdvEp, "node-b-none"u8.ToArray());
         await Assert.That(mappedB).IsEqualTo(hostB.LocalEndPoint);

         var introOnB = new TaskCompletionSource<DatagramPunchIntroduction>(TaskCreationOptions.RunContinuationsAsynchronously);
         hostB.Events.PunchIntroduced = (intro, _) => { introOnB.TrySetResult(intro); return ValueTask.CompletedTask; };
         hostB.RequestIntroduction(rdvEp, "node-b-none"u8, "node-null-lan"u8, 0x777UL);

         for (var i = 0; i < 40 && !introOnB.Task.IsCompleted; i++)
         {
            hostB.Tick();
            await Task.Delay(5);
         }

         var intro = await introOnB.Task.WaitAsync(TimeSpan.FromSeconds(2));
         await Assert.That(intro.PeerPublicEndPoint).IsEqualTo(hostA.LocalEndPoint);
         await Assert.That(intro.PeerLanEndPoint).IsNull();
      }

      // Part 2: Crc32C rendezvous server silently ignores encrypted, bad-CRC, truncated, invalid-nodeId-len (0 & 65), and Data packets
      {
         var hub = new SimulatedNetworkHub(seed: 9109);
         var rdvEp = new IPEndPoint(IPAddress.Loopback, 11314);
         var crcOpts = new DatagramOptions { Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C } };
         await using var rdv = new DatagramRendezvousServer(rdvEp, hub.CreateTransport(), crcOpts, hub.Time);
         rdv.Start();

         var attacker = new IPEndPoint(IPAddress.Parse("198.51.100.5"), 44444);

         // 1. Encrypted RendezvousRegister (IsEncrypted = true)
         var validBody = new byte[32];
         var validLen = DatagramRendezvousCodec.WriteRegister(validBody, "enc-node"u8, null);
         hub.InjectRawPacket(attacker, rdvEp, BuildRawControlPacket(DatagramPacketKind.RendezvousRegister, validBody.AsSpan(0, validLen), withCrc: true, isEncrypted: true));

         // 2. Bad CRC
         var badCrc = BuildRawControlPacket(DatagramPacketKind.RendezvousRegister, validBody.AsSpan(0, validLen), withCrc: true);
         badCrc[^1] ^= 0xFF;
         hub.InjectRawPacket(attacker, rdvEp, badCrc);

         // 3. Truncated (< WireHeader.Size and header-only without CRC)
         hub.InjectRawPacket(attacker, rdvEp, [0x01, 0x02, 0x03]);
         hub.InjectRawPacket(attacker, rdvEp, new byte[DatagramWireHeader.Size]);

         // 4. Invalid nodeId length 0 and 65 (with valid CRC!)
         hub.InjectRawPacket(attacker, rdvEp, BuildRawControlPacket(DatagramPacketKind.RendezvousRegister, [0x00, 0x00], withCrc: true));
         var len65Body = new byte[1 + 65 + 1];
         len65Body[0] = 65;
         hub.InjectRawPacket(attacker, rdvEp, BuildRawControlPacket(DatagramPacketKind.RendezvousRegister, len65Body, withCrc: true));

         // 5. Data packet with valid CRC
         hub.InjectRawPacket(attacker, rdvEp, BuildRawControlPacket(DatagramPacketKind.Data, "not-rendezvous"u8, withCrc: true));

         // Healthy client must still register cleanly & RegistrationCount must be exactly 1
         await using var healthy = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
         healthy.Start();
         var mapped = await DiscoverWithManualTickAsync(hub, healthy, rdvEp, "healthy-node"u8.ToArray());

         await Assert.That(mapped).IsEqualTo(healthy.LocalEndPoint);
         await Assert.That(rdv.RegistrationCount).IsEqualTo(1);
      }
   }

   // =========================================================================
   // 3. CRYPTO & HANDSHAKE SECURITY EDGE CASES
   // =========================================================================

   [Test]
   [Arguments(DatagramAeadCipher.AesGcm)]
   [Arguments(DatagramAeadCipher.ChaCha20Poly1305)]
   public async Task DatagramCryptoSession_PreventsDirectionalReflection_RejectsWrongSeq_AndGuardsPostDispose(DatagramAeadCipher cipher)
   {
      var sharedSecret = new byte[32];
      var clientSalt = new byte[16];
      var serverSalt = new byte[16];
      new Random(91).NextBytes(sharedSecret);
      new Random(92).NextBytes(clientSalt);
      new Random(93).NextBytes(serverSalt);

      using var clientCrypto = DatagramCryptoSession.DeriveFromHandshake(cipher, sharedSecret, clientSalt, serverSalt, ReadOnlySpan<byte>.Empty, isClient: true, out var cToken);
      using var serverCrypto = DatagramCryptoSession.DeriveFromHandshake(cipher, sharedSecret, clientSalt, serverSalt, ReadOnlySpan<byte>.Empty, isClient: false, out var sToken);
      await Assert.That(cToken).IsEqualTo(sToken);

      var plain = "secret-directional-payload"u8.ToArray();
      var aad = "wire-aad-header"u8.ToArray();
      var cipherText = new byte[plain.Length];
      var tag = new byte[DatagramCryptoSession.TagSize];
      var output = new byte[plain.Length];

      clientCrypto.Encrypt(packetSeq: 5, aad, plain, cipherText, tag);

      // Reflection protection: client cannot decrypt its own ciphertext (tx vs rx key + direction bit 0x01 vs 0x02)
      await Assert.That(clientCrypto.TryDecrypt(packetSeq: 5, aad, cipherText, tag, output)).IsFalse();

      // Wrong packetSeq (nonce mismatch) fails decryption on server
      await Assert.That(serverCrypto.TryDecrypt(packetSeq: 6, aad, cipherText, tag, output)).IsFalse();

      // Matching packetSeq on peer decrypts cleanly
      await Assert.That(serverCrypto.TryDecrypt(packetSeq: 5, aad, cipherText, tag, output)).IsTrue();
      await Assert.That(output).IsEquivalentTo(plain);

      // Post-dispose semantics: Encrypt throws ObjectDisposedException, TryDecrypt returns false, double Dispose is safe
      clientCrypto.Dispose();
      clientCrypto.Dispose();

      await Assert.That(() => clientCrypto.Encrypt(packetSeq: 6, aad, plain, cipherText, tag))
         .Throws<ObjectDisposedException>();
      await Assert.That(clientCrypto.TryDecrypt(packetSeq: 5, aad, cipherText, tag, output)).IsFalse();
   }

   [Test]
   [NotInParallel]
   public async Task DoubleServerEcdhKeyRotation_EvictsKeyId1_RejectsConnectAcceptAndIncrementsSecurityRejections()
   {
      long rejections = 0;
      using var listener = new MeterListener();
      listener.InstrumentPublished = (inst, l) =>
      {
         if (inst.Meter.Name == DatagramMetrics.MeterName && inst.Name == "beskar.datagram.security.rejected")
         {
            l.EnableMeasurementEvents(inst);
         }
      };
      listener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref rejections, value));
      listener.Start();

      var hub = new SimulatedNetworkHub(seed: 9110);
      var serverEp = new IPEndPoint(IPAddress.Loopback, 11320);

      // Long cookie lifetime (300s) so the cookie itself is VALID while keyId 1 is evicted after 2 rotations (>120s)!
      var serverOpts = CreateOptions(DatagramSecurityMode.Aead, challengeCookieLifetime: TimeSpan.FromSeconds(300));
      var clientOpts = CreateOptions(DatagramSecurityMode.Aead, connectTimeout: TimeSpan.FromSeconds(300));

      await using var server = new DatagramHost(serverEp, serverOpts, hub.CreateTransport(), hub.Time);
      await using var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), clientOpts, hub.CreateTransport(), hub.Time);
      server.Start();
      client.Start();

      byte[]? heldAccept = null;
      IPEndPoint? clientEp = null;
      hub.OnPacketSending = (src, _, raw) =>
      {
         if (DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.ConnectAccept)
         {
            heldAccept = (byte[])raw.Clone();
            clientEp = src;
            return false;
         }
         return true;
      };

      using var cts = new CancellationTokenSource();
      var connectTask = client.ConnectAsync(serverEp, ct: cts.Token);
      for (var i = 0; i < 15 && heldAccept is null; i++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      }
      await Assert.That(heldAccept).IsNotNull();

      // Rotation #1 (+65s): keyId 1 -> _previousKey, keyId 2 -> _currentKey
      hub.AdvanceAndDeliver(TimeSpan.FromSeconds(65));
      await using var probe1 = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), clientOpts, hub.CreateTransport(), hub.Time);
      probe1.Start();
      using var probe1Cts = new CancellationTokenSource();
      var p1Task = probe1.ConnectAsync(serverEp, ct: probe1Cts.Token);
      server.Tick();

      // Rotation #2 (+65s, total 130s > 120s): keyId 2 -> _previousKey, keyId 3 -> _currentKey, keyId 1 EVICTED!
      hub.AdvanceAndDeliver(TimeSpan.FromSeconds(65));
      await using var probe2 = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), clientOpts, hub.CreateTransport(), hub.Time);
      probe2.Start();
      using var probe2Cts = new CancellationTokenSource();
      var p2Task = probe2.ConnectAsync(serverEp, ct: probe2Cts.Token);
      server.Tick();

      // Inject original ConnectAccept referencing evicted keyId 1 -> rejected & increments SecurityRejections!
      var rejectionsBefore = Volatile.Read(ref rejections);
      hub.OnPacketSending = null;
      hub.InjectRawPacket(clientEp!, serverEp, heldAccept!);
      server.Tick();

      await Assert.That(server.PeerCount).IsEqualTo(0);
      await Assert.That(Volatile.Read(ref rejections) - rejectionsBefore).IsGreaterThanOrEqualTo(1L);

      await cts.CancelAsync();
      await probe1Cts.CancelAsync();
      await probe2Cts.CancelAsync();
      try { await connectTask; } catch (OperationCanceledException) { }
      try { await p1Task; } catch (OperationCanceledException) { }
      try { await p2Task; } catch (OperationCanceledException) { }
   }

   [Test]
   [Arguments(DatagramSecurityMode.None, DatagramAeadCipher.Auto, DatagramSecurityMode.Aead, DatagramAeadCipher.Auto)]
   [Arguments(DatagramSecurityMode.Crc32C, DatagramAeadCipher.Auto, DatagramSecurityMode.Aead, DatagramAeadCipher.Auto)]
   [Arguments(DatagramSecurityMode.Aead, DatagramAeadCipher.AesGcm, DatagramSecurityMode.Aead, DatagramAeadCipher.ChaCha20Poly1305)]
   public async Task SecurityModeAndCipherMismatches_FailCleanlyWithZeroPeers(
      DatagramSecurityMode clientMode,
      DatagramAeadCipher clientCipher,
      DatagramSecurityMode serverMode,
      DatagramAeadCipher serverCipher)
   {
      var hub = new SimulatedNetworkHub(seed: 9120 + (int)clientMode * 10 + (int)serverCipher);
      var serverEp = new IPEndPoint(IPAddress.Loopback, 11330);

      var serverOpts = CreateOptions(serverMode, serverCipher, connectTimeout: TimeSpan.FromMilliseconds(350));
      var clientOpts = CreateOptions(clientMode, clientCipher, connectTimeout: TimeSpan.FromMilliseconds(350));

      await using var server = new DatagramHost(serverEp, serverOpts, hub.CreateTransport(), hub.Time);
      await using var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), clientOpts, hub.CreateTransport(), hub.Time);
      server.Start();
      client.Start();

      var connectTask = client.ConnectAsync(serverEp);
      for (var i = 0; i < 30 && !connectTask.IsCompleted; i++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      }

      await Assert.That(async () => { await connectTask; }).Throws<TimeoutException>();
      await Assert.That(server.PeerCount).IsEqualTo(0);
      await Assert.That(client.PeerCount).IsEqualTo(0);
   }

   [Test]
   public async Task PadConnectRequestsFalse_SendsSmallUnpaddedConnectRequestAndConnectsCleanly()
   {
      var hub = new SimulatedNetworkHub(seed: 9125);
      var serverEp = new IPEndPoint(IPAddress.Loopback, 11335);

      var serverOpts = CreateOptions(DatagramSecurityMode.Aead, padConnectRequests: false);
      var clientOpts = CreateOptions(DatagramSecurityMode.Aead, padConnectRequests: false);

      await using var server = new DatagramHost(serverEp, serverOpts, hub.CreateTransport(), hub.Time);
      await using var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), clientOpts, hub.CreateTransport(), hub.Time);
      server.Start();
      client.Start();

      var reqSize = 0;
      hub.OnPacketSending = (_, _, raw) =>
      {
         if (DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.ConnectRequest)
         {
            reqSize = raw.Length;
         }
         return true;
      };

      var connectTask = client.ConnectAsync(serverEp);
      for (var i = 0; i < 20 && !connectTask.IsCompleted; i++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      }

      var peer = await connectTask;
      // Unpadded AEAD ConnectRequest = 21 (header) + 16 (salt) + 8 (hash) + 1 (mode) + 64 (pubkey) + 4 (CRC) = 114 bytes!
      await Assert.That(reqSize).IsEqualTo(114);
      await Assert.That(peer.State).IsEqualTo(DatagramPeerState.Connected);

      peer.TrySend(0, "unpadded-ok"u8);
      string? received = null;
      for (var i = 0; i < 10 && received is null; i++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
         server.Tick();
         server.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.MessageReceived)
            {
               received = Encoding.UTF8.GetString(evt.Payload.Span);
            }
         });
      }
      await Assert.That(received).IsEqualTo("unpadded-ok");
   }

   [Test]
   [NotInParallel]
   public async Task ForgedConnectChallengeAndConnectAck_AreIgnoredAndIncrementSecurityRejections_WhileRealHandshakeCompletes()
   {
      long rejections = 0;
      using var listener = new MeterListener();
      listener.InstrumentPublished = (inst, l) =>
      {
         if (inst.Meter.Name == DatagramMetrics.MeterName && inst.Name == "beskar.datagram.security.rejected")
         {
            l.EnableMeasurementEvents(inst);
         }
      };
      listener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref rejections, value));
      listener.Start();

      // 1. AEAD mode: forged ConnectChallenge (wrong mode + invalid EC pubkey) & forged ConnectAck (bad tag)
      {
         var hub = new SimulatedNetworkHub(seed: 9130);
         var serverEp = new IPEndPoint(IPAddress.Loopback, 11340);
         await using var server = new DatagramHost(serverEp, CreateOptions(DatagramSecurityMode.Aead), hub.CreateTransport(), hub.Time);
         await using var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Aead), hub.CreateTransport(), hub.Time);
         server.Start();
         client.Start();

         byte[]? realChallenge = null;
         byte[]? realAck = null;
         hub.OnPacketSending = (src, _, raw) =>
         {
            if (src.Equals(serverEp) && DatagramWireHeader.TryRead(raw, out var hdr))
            {
               if (hdr.Kind == DatagramPacketKind.ConnectChallenge && realChallenge is null)
               {
                  realChallenge = (byte[])raw.Clone();
                  return false;
               }
               if (hdr.Kind == DatagramPacketKind.ConnectAck && realAck is null)
               {
                  realAck = (byte[])raw.Clone();
                  return false;
               }
            }
            return true;
         };

         var connectTask = client.ConnectAsync(serverEp);
         server.Tick(); // produces realChallenge (held)
         await Assert.That(realChallenge).IsNotNull();

         // Inject forged ConnectChallenge with wrong mode (Crc32C) -> silently ignored
         var wrongModeBody = new byte[128];
         var wrongModeLen = DatagramHandshakeCodec.WriteConnectChallenge(wrongModeBody, new byte[80], new byte[16], DatagramSecurityMode.Crc32C, 0, ReadOnlySpan<byte>.Empty);
         hub.InjectRawPacket(serverEp, client.LocalEndPoint!, BuildRawControlPacket(DatagramPacketKind.ConnectChallenge, wrongModeBody.AsSpan(0, wrongModeLen), withCrc: true));
         client.Tick();
         await Assert.That(connectTask.IsCompleted).IsFalse();

         // Inject forged ConnectChallenge with truncated AEAD body (missing server EC pubkey) -> silently ignored
         var truncatedBody = new byte[DatagramHandshakeCodec.CookieSize + DatagramHandshakeCodec.SaltSize + 1];
         truncatedBody[^1] = (byte)DatagramSecurityMode.Aead;
         hub.InjectRawPacket(serverEp, client.LocalEndPoint!, BuildRawControlPacket(DatagramPacketKind.ConnectChallenge, truncatedBody, withCrc: true));
         client.Tick();
         await Assert.That(connectTask.IsCompleted).IsFalse();

         // Inject forged ConnectChallenge with bad CRC32C -> rejected + SecurityRejections++
         var badCrcChallenge = (byte[])realChallenge!.Clone();
         badCrcChallenge[^1] ^= 0xFF;
         var rejBeforeBadChal = Volatile.Read(ref rejections);
         hub.InjectRawPacket(serverEp, client.LocalEndPoint!, badCrcChallenge);
         client.Tick();
         await Assert.That(Volatile.Read(ref rejections) - rejBeforeBadChal).IsEqualTo(1L);
         await Assert.That(connectTask.IsCompleted).IsFalse();

         // Release real challenge -> client sends ConnectAccept -> server produces realAck (held)
         hub.InjectRawPacket(serverEp, client.LocalEndPoint!, realChallenge!);
         client.Tick();
         server.Tick();
         await Assert.That(realAck).IsNotNull();

         // Inject forged AEAD ConnectAck (corrupted tag) -> rejected + SecurityRejections++
         var forgedAeadAck = (byte[])realAck!.Clone();
         forgedAeadAck[^1] ^= 0xFF;
         var rejBeforeAck = Volatile.Read(ref rejections);
         hub.InjectRawPacket(serverEp, client.LocalEndPoint!, forgedAeadAck);
         client.Tick();
         await Assert.That(Volatile.Read(ref rejections) - rejBeforeAck).IsEqualTo(1L);
         await Assert.That(connectTask.IsCompleted).IsFalse();

         // Release real ConnectAck -> handshake completes cleanly!
         hub.OnPacketSending = null;
         hub.InjectRawPacket(serverEp, client.LocalEndPoint!, realAck);
         client.Tick();
         var peer = await connectTask;
         await Assert.That(peer.State).IsEqualTo(DatagramPeerState.Connected);
      }

      // 2. Crc32C mode: forged ConnectAck with valid CRC and sessionToken == 0 -> rejected + SecurityRejections++, real Ack succeeds!
      {
         var hub = new SimulatedNetworkHub(seed: 9131);
         var serverEp = new IPEndPoint(IPAddress.Loopback, 11341);
         await using var server = new DatagramHost(serverEp, CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
         await using var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
         server.Start();
         client.Start();

         byte[]? realAck = null;
         hub.OnPacketSending = (src, _, raw) =>
         {
            if (src.Equals(serverEp) && DatagramWireHeader.TryRead(raw, out var hdr)
                && hdr.Kind == DatagramPacketKind.ConnectAck && realAck is null)
            {
               realAck = (byte[])raw.Clone();
               return false;
            }
            return true;
         };

         var connectTask = client.ConnectAsync(serverEp);
         for (var i = 0; i < 10 && realAck is null; i++)
         {
            server.Tick();
            client.Tick();
         }
         await Assert.That(realAck).IsNotNull();

         // Inject validly CRC-protected ConnectAck with sessionToken == 0
         var zeroTokBody = new byte[11];
         DatagramHandshakeCodec.WriteConnectAck(zeroTokBody, accepted: true, assignedPeerId: 1, assignedSessionToken: 0, ReadOnlySpan<byte>.Empty);
         var rejBeforeZeroTok = Volatile.Read(ref rejections);
         hub.InjectRawPacket(serverEp, client.LocalEndPoint!, BuildRawControlPacket(DatagramPacketKind.ConnectAck, zeroTokBody, withCrc: true, sessionToken: 0, packetSeq: 1));
         client.Tick();
         await Assert.That(Volatile.Read(ref rejections) - rejBeforeZeroTok).IsEqualTo(1L);
         await Assert.That(connectTask.IsCompleted).IsFalse();

         // Release real ConnectAck -> completes cleanly!
         hub.OnPacketSending = null;
         hub.InjectRawPacket(serverEp, client.LocalEndPoint!, realAck!);
         client.Tick();
         var peer = await connectTask;
         await Assert.That(peer.State).IsEqualTo(DatagramPeerState.Connected);
      }

      // 3. AEAD mode: validly AEAD-encrypted ConnectAck with MISMATCHED assignedSessionToken -> rejected + SecurityRejections++!
      {
         var hub = new SimulatedNetworkHub(seed: 9132);
         var rogueServerEp = new IPEndPoint(IPAddress.Loopback, 11342);
         await using var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Aead), hub.CreateTransport(), hub.Time);
         client.Start();

         using var rogueCrypto = new DatagramServerHandshakeCrypto(DatagramAeadCipher.Auto, hub.Time);
         byte[]? clientReq = null;
         byte[]? clientAccept = null;
         hub.OnPacketSending = (_, _, raw) =>
         {
            if (DatagramWireHeader.TryRead(raw, out var hdr))
            {
               if (hdr.Kind == DatagramPacketKind.ConnectRequest) clientReq = (byte[])raw.Clone();
               if (hdr.Kind == DatagramPacketKind.ConnectAccept) clientAccept = (byte[])raw.Clone();
            }
            return false;
         };

         using var cts = new CancellationTokenSource();
         var connectTask = client.ConnectAsync(rogueServerEp, ct: cts.Token);
         await Assert.That(clientReq).IsNotNull();

         // Parse ConnectRequest and send real ConnectChallenge
         var reqOk = DatagramHandshakeCodec.TryReadConnectRequest(
            clientReq!.AsSpan(DatagramWireHeader.Size, clientReq.Length - DatagramWireHeader.Size - Crc32C.Size),
            out var cSaltSpan,
            out _,
            out _,
            out var cPubSpan);
         var cSalt = reqOk ? cSaltSpan.ToArray() : [];
         var cPub = reqOk ? cPubSpan.ToArray() : [];
         await Assert.That(reqOk).IsTrue();

         var serverSalt = new byte[16];
         RandomNumberGenerator.Fill(serverSalt);
         var serverPub = new byte[64];
         rogueCrypto.GetCurrentEphemeralPublicKey(out var keyId, serverPub);
         var cookie = rogueCrypto.IssueCookie(client.LocalEndPoint!, cSalt, serverSalt, keyId, hub.Time.GetTimestamp());

         var chalBody = new byte[200];
         var chalLen = DatagramHandshakeCodec.WriteConnectChallenge(chalBody, cookie, serverSalt, DatagramSecurityMode.Aead, keyId, serverPub);
         hub.InjectRawPacket(rogueServerEp, client.LocalEndPoint!, BuildRawControlPacket(DatagramPacketKind.ConnectChallenge, chalBody.AsSpan(0, chalLen), withCrc: true));
         client.Tick();
         await Assert.That(clientAccept).IsNotNull();

         // Derive real AEAD session, then encrypt a ConnectAck whose assignedSessionToken != derivedToken!
         await Assert.That(rogueCrypto.TryDeriveSharedSecret(keyId, cPub, out var shared)).IsTrue();
         using var session = DatagramCryptoSession.DeriveFromHandshake(DatagramAeadCipher.Auto, shared, cSalt, serverSalt, ReadOnlySpan<byte>.Empty, isClient: false, out var derivedToken);

         var mismatchedToken = derivedToken ^ 0x1234u;
         if (mismatchedToken == 0) mismatchedToken = 2u;
         var plainAck = new byte[11];
         DatagramHandshakeCodec.WriteConnectAck(plainAck, accepted: true, assignedPeerId: 1, assignedSessionToken: mismatchedToken, ReadOnlySpan<byte>.Empty);

         var wireAck = new byte[DatagramWireHeader.Size + 11 + DatagramCryptoSession.TagSize];
         var ackHdr = new DatagramWireHeader(DatagramPacketKind.ConnectAck, DatagramWireHeader.CurrentVersion, IsEncrypted: true, derivedToken, PacketSeq: 1, 0, 0);
         ackHdr.Write(wireAck.AsSpan(0, DatagramWireHeader.Size));
         session.Encrypt(1, wireAck.AsSpan(0, DatagramWireHeader.Size), plainAck, wireAck.AsSpan(DatagramWireHeader.Size, 11), wireAck.AsSpan(DatagramWireHeader.Size + 11, DatagramCryptoSession.TagSize));

         var rejBeforeMismatch = Volatile.Read(ref rejections);
         hub.InjectRawPacket(rogueServerEp, client.LocalEndPoint!, wireAck);
         client.Tick();
         await Assert.That(Volatile.Read(ref rejections) - rejBeforeMismatch).IsEqualTo(1L);
         await Assert.That(connectTask.IsCompleted).IsFalse();

         await cts.CancelAsync();
         try { await connectTask; } catch (OperationCanceledException) { }
      }
   }

   [Test]
   public async Task ValidateConnection_RejectWithEmptyReason_ThrowsWithDefaultMessageAndEmptyRejectReason()
   {
      var hub = new SimulatedNetworkHub(seed: 9135);
      var serverEp = new IPEndPoint(IPAddress.Loopback, 11345);

      await using var server = new DatagramHost(serverEp, CreateOptions(), hub.CreateTransport(), hub.Time);
      server.Events.ValidateConnection = ctx =>
      {
         ctx.Reject();
         return ValueTask.CompletedTask;
      };
      await using var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(), hub.CreateTransport(), hub.Time);
      server.Start();
      client.Start();

      var connectTask = client.ConnectAsync(serverEp);
      for (var i = 0; i < 20 && !connectTask.IsCompleted; i++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      }

      DatagramConnectionRejectedException? caught = null;
      try
      {
         await connectTask;
      }
      catch (DatagramConnectionRejectedException ex)
      {
         caught = ex;
      }

      await Assert.That(caught).IsNotNull();
      await Assert.That(caught!.Message).IsEqualTo("Connection rejected by remote host.");
      await Assert.That(caught.RejectReason.IsEmpty).IsTrue();
   }

   [Test]
   [NotInParallel]
   [Arguments(DatagramSecurityMode.Crc32C)]
   [Arguments(DatagramSecurityMode.None)]
   public async Task EncryptedFlaggedPacket_RejectedOnNonAeadPeer_AndIncrementsSecurityRejections(DatagramSecurityMode mode)
   {
      long rejections = 0;
      using var listener = new MeterListener();
      listener.InstrumentPublished = (inst, l) =>
      {
         if (inst.Meter.Name == DatagramMetrics.MeterName && inst.Name == "beskar.datagram.security.rejected")
         {
            l.EnableMeasurementEvents(inst);
         }
      };
      listener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref rejections, value));
      listener.Start();

      var hub = new SimulatedNetworkHub(seed: 9140 + (int)mode);
      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, CreateOptions(mode), CreateOptions(mode), port: 11350 + (int)mode);

      // Build a Data packet carrying IsEncrypted = true for an active non-AEAD peer
      var body = new byte[32];
      var msgLen = DatagramMessageCodec.Write(body, 1, DatagramDeliveryMode.UnreliableUnordered, 0, false, 0, 0, 0, "sneaky"u8);
      var evilPacket = BuildRawControlPacket(
         DatagramPacketKind.Data,
         body.AsSpan(0, msgLen),
         withCrc: mode == DatagramSecurityMode.Crc32C,
         isEncrypted: true,
         sessionToken: clientPeer.SessionToken,
         packetSeq: 50);

      var rejBefore = Volatile.Read(ref rejections);
      hub.InjectRawPacket(client.LocalEndPoint!, server.LocalEndPoint!, evilPacket);
      server.Tick();

      var delivered = 0;
      server.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.MessageReceived)
         {
            delivered++;
         }
      });

      await Assert.That(delivered).IsEqualTo(0);
      await Assert.That(Volatile.Read(ref rejections) - rejBefore).IsEqualTo(1L);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task PacketSeqExhaustionGuard_DisconnectsWithGracefulLocalBeforeNonceWrap()
   {
      var hub = new SimulatedNetworkHub(seed: 9145);
      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, port: 11355);

      // Position _nextPacketSeq at uint.MaxValue - 1025 (1 packet before the protective ceiling uint.MaxValue - 1024)
      clientPeer.InitializeHandshakeSeqs(lastRemotePacketSeq: 1, nextLocalPacketSeq: uint.MaxValue - 1025);

      // Sending 1 message consumes seq = uint.MaxValue - 1025 and advances _nextPacketSeq to uint.MaxValue - 1024
      await Assert.That(clientPeer.TrySend(0, "final-safe-packet"u8)).IsEqualTo(DatagramSendResult.Queued);
      client.Tick();
      await Assert.That(clientPeer.State).IsEqualTo(DatagramPeerState.Connected);

      // Next Tick() hits _nextPacketSeq >= uint.MaxValue - 1024 -> triggers protective GracefulLocal disconnect before wrap!
      client.Tick();

      DatagramDisconnectReason? disconnectReason = null;
      client.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.PeerDisconnected)
         {
            disconnectReason = evt.DisconnectReason;
         }
      });

      await Assert.That(disconnectReason).IsEqualTo(DatagramDisconnectReason.GracefulLocal);
      await Assert.That(clientPeer.State).IsEqualTo(DatagramPeerState.Disconnected);
      await Assert.That(client.PeerCount).IsEqualTo(0);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }
}
