using System.Buffers.Binary;
using System.Net;
using Beskar.Networking.Datagram.Enums;
using Beskar.Networking.Datagram.Options;
using Beskar.Networking.Datagram.Protocol;
using Beskar.Networking.Datagram.Transport;

namespace Beskar.Networking.Datagram.Tests;

public class DeliveryAndReliabilityDeepEdgeTests
{
   private static DatagramOptions CreateOptions(
      DatagramSecurityMode security = DatagramSecurityMode.Crc32C,
      int maxDatagramSize = 1200,
      int windowSize = 128,
      int maxSendQueueDepth = 512,
      bool allowUnreliableFrag = true,
      int maxFragmentCount = 128)
   {
      return new DatagramOptions
      {
         ManualTick = true,
         DispatchMode = DatagramEventDispatchMode.Poll,
         MaxDatagramSize = maxDatagramSize,
         MaxBytesPerSecondPerPeer = null,
         MaxDatagramsPerTick = 64,
         TimeSyncInterval = TimeSpan.Zero,
         ConnectTimeout = TimeSpan.FromSeconds(5),
         HandshakeRetryInterval = TimeSpan.FromMilliseconds(100),
         PeerTimeout = TimeSpan.FromSeconds(20),
         MaxReliableRetryDuration = TimeSpan.FromSeconds(20),
         Security = new DatagramSecurityOptions { Mode = security }
      }
      .AddChannel(0, DatagramDeliveryMode.ReliableOrdered, priority: 255, windowSize: windowSize, maxSendQueueDepth: maxSendQueueDepth, allowFragmentation: true, maxFragmentCount: maxFragmentCount)
      .AddChannel(1, DatagramDeliveryMode.ReliableUnordered, priority: 220, windowSize: windowSize, maxSendQueueDepth: maxSendQueueDepth, allowFragmentation: true, maxFragmentCount: maxFragmentCount)
      .AddChannel(2, DatagramDeliveryMode.ReliableSequenced, priority: 200, windowSize: windowSize, maxSendQueueDepth: maxSendQueueDepth, allowFragmentation: true, maxFragmentCount: maxFragmentCount)
      .AddChannel(3, DatagramDeliveryMode.UnreliableSequenced, priority: 150, maxSendQueueDepth: maxSendQueueDepth, allowFragmentation: allowUnreliableFrag, maxFragmentCount: maxFragmentCount)
      .AddChannel(4, DatagramDeliveryMode.UnreliableUnordered, priority: 100, maxSendQueueDepth: maxSendQueueDepth, allowFragmentation: allowUnreliableFrag, maxFragmentCount: maxFragmentCount);
   }

   private static async Task<(DatagramHost Server, DatagramHost Client, DatagramPeer ClientPeer, DatagramPeer ServerPeer)>
      ConnectPairAsync(SimulatedNetworkHub hub, DatagramOptions? serverOpts = null, DatagramOptions? clientOpts = null, int port = 11100)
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

      var clientPeer = await ct;
      DatagramPeer? serverPeer = null;
      server.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.PeerConnected)
         {
            serverPeer = evt.Peer;
         }
      });
      client.PollEvents(_ => { });
      await Assert.That(serverPeer).IsNotNull();
      return (server, client, clientPeer, serverPeer!);
   }

   [Test]
   public async Task LateAckAfterUnreliableLost_ViaFastGapAndTimeout_EmitsNoContradictoryAcknowledged()
   {
      // 1. Fast-gap path: delay tracked packet until 3 newer packets ACK -> Lost, then deliver delayed packet & ACK -> no Acknowledged
      {
         var hub = new SimulatedNetworkHub(seed: 7101);
         var (server, client, clientPeer, _) = await ConnectPairAsync(hub, port: 11101);

         byte[]? delayedPkt = null;
         IPEndPoint? clientEp = null;
         var capturedFirst = false;

         hub.OnPacketSending = (src, _, raw) =>
         {
            if (!capturedFirst && src.Equals(client.LocalEndPoint)
                && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
            {
               capturedFirst = true;
               delayedPkt = (byte[])raw.Clone();
               clientEp = src;
               return false;
            }
            return true;
         };

         await Assert.That(clientPeer.TrySend(4, "delayed-snap"u8, deliveryToken: 4001UL)).IsEqualTo(DatagramSendResult.Queued);
         client.Tick();
         hub.OnPacketSending = null;
         await Assert.That(delayedPkt).IsNotNull();

         var notifications = new List<(ulong Token, DatagramDeliveryStatus Status)>();

         // Send 3 newer untokened datagrams so _highestAckedSeq - delayedSeq >= 3 (fast-gap loss detection)
         for (var i = 0; i < 3; i++)
         {
            await Assert.That(clientPeer.TrySend(4, BitConverter.GetBytes(i))).IsEqualTo(DatagramSendResult.Queued);
            client.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(5));
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(5));
         }

         // Ensure server flushes ACK for the 3 newer packets and client detects fast-gap loss
         for (var t = 0; t < 10 && notifications.Count == 0; t++)
         {
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(10));
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(10));
            client.Tick();
            server.PollEvents(_ => { });
            client.PollEvents(evt =>
            {
               if (evt.Type == DatagramEventType.DeliveryNotification)
               {
                  notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
               }
            });
         }

         await Assert.That(notifications).IsEquivalentTo([(4001UL, DatagramDeliveryStatus.Lost)]);

         // Now deliver the delayed packet late to server, let server ACK it (bitfield includes it), and let client process ACK
         hub.InjectRawPacket(clientEp!, server.LocalEndPoint!, delayedPkt!);
         var lateDelivered = false;
         for (var t = 0; t < 10; t++)
         {
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
            client.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
            server.PollEvents(evt =>
            {
               if (evt.Type == DatagramEventType.MessageReceived)
               {
                  lateDelivered = true;
               }
            });
            client.PollEvents(evt =>
            {
               if (evt.Type == DatagramEventType.DeliveryNotification)
               {
                  notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
               }
            });
         }

         await Assert.That(lateDelivered).IsTrue();
         await Assert.That(notifications).IsEquivalentTo([(4001UL, DatagramDeliveryStatus.Lost)]);

         await client.DisposeAsync();
         await server.DisposeAsync();
      }

      // 2. Timeout (lossCutoffTicks) path: hold packet until timeout emits Lost, then deliver & ACK -> still no Acknowledged
      {
         var hub = new SimulatedNetworkHub(seed: 7102);
         var (server, client, clientPeer, _) = await ConnectPairAsync(hub, port: 11102);

         byte[]? delayedPkt = null;
         IPEndPoint? clientEp = null;
         hub.OnPacketSending = (src, _, raw) =>
         {
            if (delayedPkt is null && src.Equals(client.LocalEndPoint)
                && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
            {
               delayedPkt = (byte[])raw.Clone();
               clientEp = src;
               return false;
            }
            return true;
         };

         await Assert.That(clientPeer.TrySend(4, "timeout-snap"u8, deliveryToken: 4002UL)).IsEqualTo(DatagramSendResult.Queued);
         client.Tick();
         hub.OnPacketSending = null;
         await Assert.That(delayedPkt).IsNotNull();

         var notifications = new List<(ulong Token, DatagramDeliveryStatus Status)>();
         for (var t = 0; t < 25 && notifications.Count == 0; t++)
         {
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(30));
            client.Tick();
            server.Tick();
            server.PollEvents(_ => { });
            client.PollEvents(evt =>
            {
               if (evt.Type == DatagramEventType.DeliveryNotification)
               {
                  notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
               }
            });
         }

         await Assert.That(notifications).IsEquivalentTo([(4002UL, DatagramDeliveryStatus.Lost)]);

         // Deliver delayed packet after timeout Lost and let server ACK return
         hub.InjectRawPacket(clientEp!, server.LocalEndPoint!, delayedPkt!);
         for (var t = 0; t < 10; t++)
         {
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
            client.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
            server.PollEvents(_ => { });
            client.PollEvents(evt =>
            {
               if (evt.Type == DatagramEventType.DeliveryNotification)
               {
                  notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
               }
            });
         }

         await Assert.That(notifications).IsEquivalentTo([(4002UL, DatagramDeliveryStatus.Lost)]);

         await client.DisposeAsync();
         await server.DisposeAsync();
      }
   }

   [Test]
   public async Task UnreliableThreeFragmentTrackedMessage_AckFrag0DropFrag1ThenAckFrag2AndLateFrag1_EmitsSingleLostZeroAcked()
   {
      var hub = new SimulatedNetworkHub(seed: 7103);
      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, port: 11103);

      var payload = new byte[3000]; // 3 fragments on 1200B Crc32C MTU
      new Random(13).NextBytes(payload);

      var capturedFrags = new List<(IPEndPoint Src, IPEndPoint Dst, byte[] Data)>();
      hub.OnPacketSending = (src, dst, raw) =>
      {
         if (src.Equals(client.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
         {
            capturedFrags.Add((src, dst, (byte[])raw.Clone()));
            return false;
         }
         return true;
      };

      await Assert.That(clientPeer.TrySend(4, payload, deliveryToken: 5050UL)).IsEqualTo(DatagramSendResult.Queued);
      client.Tick();
      hub.OnPacketSending = null;
      await Assert.That(capturedFrags.Count).IsEqualTo(3);

      var notifications = new List<(ulong Token, DatagramDeliveryStatus Status)>();
      void DrainClient()
      {
         server.PollEvents(_ => { });
         client.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.DeliveryNotification)
            {
               notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
            }
         });
      }

      // Step 1: Deliver and ACK frag 0 only -> 0 notifications so far
      hub.InjectRawPacket(capturedFrags[0].Src, capturedFrags[0].Dst, capturedFrags[0].Data);
      server.Tick();
      hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      server.Tick(); // flush delayed ACK for frag 0
      client.Tick();
      DrainClient();
      await Assert.That(notifications.Count).IsEqualTo(0);

      // Step 2: Send 2 untokened packets (seq = frag2 + 1, frag2 + 2) so gap for frag 1 == 3 (fast-gap Lost!) while gap for frag 2 == 2 (not yet lost!)
      await Assert.That(clientPeer.TrySend(4, "gap-a"u8)).IsEqualTo(DatagramSendResult.Queued);
      client.Tick();
      await Assert.That(clientPeer.TrySend(4, "gap-b"u8)).IsEqualTo(DatagramSendResult.Queued);
      client.Tick();

      server.Tick(); // 2 Data packets -> immediate RFC-1122 ACK
      client.Tick(); // Processes ACK for gap-a & gap-b, triggers fast-gap Lost on frag 1 ONLY
      DrainClient();
      await Assert.That(notifications).IsEquivalentTo([(5050UL, DatagramDeliveryStatus.Lost)]);

      // Step 3: Now deliver and ACK frag 2, then late frag 1 -> tracker is already resolved, so NO Acknowledged and NO duplicate Lost
      hub.InjectRawPacket(capturedFrags[2].Src, capturedFrags[2].Dst, capturedFrags[2].Data);
      server.Tick();
      hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      server.Tick();
      client.Tick();
      DrainClient();

      hub.InjectRawPacket(capturedFrags[1].Src, capturedFrags[1].Dst, capturedFrags[1].Data);
      server.Tick();
      hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      server.Tick();
      client.Tick();
      DrainClient();

      await Assert.That(notifications).IsEquivalentTo([(5050UL, DatagramDeliveryStatus.Lost)]);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task CoalescedUnreliableDatagram_WithTrackedAndUntokenedMessages_EmitsExactNotificationsOnAckAndLoss()
   {
      var hub = new SimulatedNetworkHub(seed: 7104);
      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, port: 11104);

      var notifications = new List<(ulong Token, DatagramDeliveryStatus Status)>();
      void Drain()
      {
         server.PollEvents(_ => { });
         client.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.DeliveryNotification)
            {
               notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
            }
         });
      }

      // Case 1: Coalesce 3 tracked + 2 untokened unreliable messages into ONE physical datagram -> all ACKed
      var sentBefore = clientPeer.Stats.DatagramsSent;
      await Assert.That(clientPeer.TrySend(4, "t1"u8, deliveryToken: 1001UL)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(4, "u1"u8)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(3, "t2"u8, deliveryToken: 1002UL)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(3, "u2"u8)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(4, "t3"u8, deliveryToken: 1003UL)).IsEqualTo(DatagramSendResult.Queued);

      client.Tick();
      await Assert.That(clientPeer.Stats.DatagramsSent - sentBefore).IsEqualTo(1L);

      for (var t = 0; t < 10 && notifications.Count < 3; t++)
      {
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         Drain();
      }

      await Assert.That(notifications.Count).IsEqualTo(3);
      await Assert.That(notifications).Contains((1001UL, DatagramDeliveryStatus.Acknowledged));
      await Assert.That(notifications).Contains((1002UL, DatagramDeliveryStatus.Acknowledged));
      await Assert.That(notifications).Contains((1003UL, DatagramDeliveryStatus.Acknowledged));
      notifications.Clear();

      // Case 2: Coalesce 3 tracked + 2 untokened messages into ONE physical datagram and drop it -> all Lost
      hub.OnPacketSending = (src, _, raw) =>
      {
         if (src.Equals(client.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
         {
            return false;
         }
         return true;
      };

      sentBefore = clientPeer.Stats.DatagramsSent;
      await Assert.That(clientPeer.TrySend(4, "t4"u8, deliveryToken: 2001UL)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(4, "u3"u8)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(3, "t5"u8, deliveryToken: 2002UL)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(3, "u4"u8)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(4, "t6"u8, deliveryToken: 2003UL)).IsEqualTo(DatagramSendResult.Queued);

      client.Tick();
      await Assert.That(clientPeer.Stats.DatagramsSent - sentBefore).IsEqualTo(1L);
      hub.OnPacketSending = null;

      for (var t = 0; t < 25 && notifications.Count < 3; t++)
      {
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(30));
         client.Tick();
         server.Tick();
         Drain();
      }

      await Assert.That(notifications.Count).IsEqualTo(3);
      await Assert.That(notifications).Contains((2001UL, DatagramDeliveryStatus.Lost));
      await Assert.That(notifications).Contains((2002UL, DatagramDeliveryStatus.Lost));
      await Assert.That(notifications).Contains((2003UL, DatagramDeliveryStatus.Lost));

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task FailedTrySendWithDeliveryToken_EmitsZeroDeliveryNotificationsAcrossAllErrorCodes()
   {
      var hub = new SimulatedNetworkHub(seed: 7105);
      var opts = new DatagramOptions
      {
         ManualTick = true,
         DispatchMode = DatagramEventDispatchMode.Poll,
         MaxBytesPerSecondPerPeer = null,
         TimeSyncInterval = TimeSpan.Zero,
         Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C }
      }
      .AddChannel(0, DatagramDeliveryMode.ReliableOrdered, windowSize: 4, maxSendQueueDepth: 2, allowFragmentation: true, maxFragmentCount: 2)
      .AddChannel(1, DatagramDeliveryMode.UnreliableUnordered, maxSendQueueDepth: 2, allowFragmentation: false);

      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, opts, new DatagramOptions
      {
         ManualTick = true,
         DispatchMode = DatagramEventDispatchMode.Poll,
         MaxBytesPerSecondPerPeer = null,
         TimeSyncInterval = TimeSpan.Zero,
         Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C }
      }
      .AddChannel(0, DatagramDeliveryMode.ReliableOrdered, windowSize: 4, maxSendQueueDepth: 2, allowFragmentation: true, maxFragmentCount: 2)
      .AddChannel(1, DatagramDeliveryMode.UnreliableUnordered, maxSendQueueDepth: 2, allowFragmentation: false), port: 11105);

      // 1. InvalidChannel (>= 64 and unregistered)
      await Assert.That(clientPeer.TrySend(99, "bad"u8, deliveryToken: 10UL)).IsEqualTo(DatagramSendResult.InvalidChannel);
      await Assert.That(clientPeer.TrySend(7, "bad"u8, deliveryToken: 11UL)).IsEqualTo(DatagramSendResult.InvalidChannel);

      // 2. PayloadTooLarge (fragmentation disabled & exceeding MaxFragmentCount)
      await Assert.That(clientPeer.TrySend(1, new byte[2000], deliveryToken: 12UL)).IsEqualTo(DatagramSendResult.PayloadTooLarge);
      await Assert.That(clientPeer.TrySend(0, new byte[5000], deliveryToken: 13UL)).IsEqualTo(DatagramSendResult.PayloadTooLarge);

      // 3. QueueFull (fill depth=2 on ch 0 with untokened messages, then attempt tracked message)
      await Assert.That(clientPeer.TrySend(0, "fill-1"u8)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(0, "fill-2"u8)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(0, "overflow"u8, deliveryToken: 14UL)).IsEqualTo(DatagramSendResult.QueueFull);

      // Pump to drain the 2 valid messages
      var notifications = new List<(ulong Token, DatagramDeliveryStatus Status)>();
      for (var t = 0; t < 15; t++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.PollEvents(_ => { });
         client.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.DeliveryNotification)
            {
               notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
            }
         });
      }

      // 4. PeerNotConnected (after disconnect)
      clientPeer.Disconnect("done"u8);
      client.Tick();
      await Assert.That(clientPeer.TrySend(0, "closed"u8, deliveryToken: 15UL)).IsEqualTo(DatagramSendResult.PeerNotConnected);

      for (var t = 0; t < 10; t++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(25));
         server.Tick();
         server.PollEvents(_ => { });
         client.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.DeliveryNotification)
            {
               notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
            }
         });
      }

      await Assert.That(notifications.Count).IsEqualTo(0);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task ReliableSequenced_PartialAckInFlightSupersede_EmitsExactOneLostAndIgnoresLateAck()
   {
      var hub = new SimulatedNetworkHub(seed: 7106);
      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, port: 11106);

      var payloadA = new byte[3000]; // 3 fragments
      var payloadB = new byte[3000]; // 3 fragments
      new Random(21).NextBytes(payloadA);
      new Random(22).NextBytes(payloadB);

      var capturedA = new List<(IPEndPoint Src, IPEndPoint Dst, byte[] Data)>();
      hub.OnPacketSending = (src, dst, raw) =>
      {
         if (src.Equals(client.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
         {
            capturedA.Add((src, dst, (byte[])raw.Clone()));
            return false;
         }
         return true;
      };

      await Assert.That(clientPeer.TrySend(2, payloadA, deliveryToken: 700UL)).IsEqualTo(DatagramSendResult.Queued);
      client.Tick(); // All 3 fragments of A are now in-flight
      hub.OnPacketSending = null;
      await Assert.That(capturedA.Count).IsEqualTo(3);

      var notifications = new List<(ulong Token, DatagramDeliveryStatus Status)>();
      var receivedPayloads = new List<byte[]>();

      void Drain()
      {
         server.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.MessageReceived && evt.ChannelId == 2)
            {
               receivedPayloads.Add(evt.Payload.ToArray());
            }
         });
         client.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.DeliveryNotification)
            {
               notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
            }
         });
      }

      // Deliver and ACK ONLY fragment 0 of A -> 0 notifications for token 700
      hub.InjectRawPacket(capturedA[0].Src, capturedA[0].Dst, capturedA[0].Data);
      server.Tick();
      hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
      server.Tick(); // send delayed ACK for frag 0
      client.Tick();
      Drain();
      await Assert.That(notifications.Count).IsEqualTo(0);

      // Supersede A with newer message B while frags 1 & 2 of A are still in-flight unacked!
      await Assert.That(clientPeer.TrySend(2, payloadB, deliveryToken: 800UL)).IsEqualTo(DatagramSendResult.Queued);
      Drain();

      // Token 700 must have received EXACTLY ONE Lost immediately on supersede
      await Assert.That(notifications).IsEquivalentTo([(700UL, DatagramDeliveryStatus.Lost)]);

      // Inject late frag 1 of A so server ACKs its old physical packet, AND pump B through cleanly
      hub.InjectRawPacket(capturedA[1].Src, capturedA[1].Dst, capturedA[1].Data);
      for (var t = 0; t < 20; t++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         Drain();
      }

      await Assert.That(notifications).IsEquivalentTo([
         (700UL, DatagramDeliveryStatus.Lost),
         (800UL, DatagramDeliveryStatus.Acknowledged)
      ]);
      await Assert.That(receivedPayloads.Count).IsEqualTo(1);
      await Assert.That(receivedPayloads[0]).IsEquivalentTo(payloadB);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   [Arguments(2, 10, 10, true)]  // exceeds MaxSendQueueDepth
   [Arguments(10, 2, 10, true)]  // exceeds MaxFragmentCount
   [Arguments(10, 10, 2, true)]  // exceeds WindowSize
   [Arguments(10, 10, 10, false)] // fragmentation disabled
   public async Task ReliableSequenced_OversizedTrySend_ReturnsPayloadTooLargeWithoutSupersedingExistingMessage(
      int maxQueueDepth,
      int maxFragCount,
      int windowSize,
      bool allowFrag)
   {
      var hub = new SimulatedNetworkHub(seed: 7110 + maxQueueDepth + maxFragCount + windowSize);
      DatagramOptions MakeOpts() => new DatagramOptions
      {
         ManualTick = true,
         DispatchMode = DatagramEventDispatchMode.Poll,
         MaxBytesPerSecondPerPeer = null,
         TimeSyncInterval = TimeSpan.Zero,
         Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C }
      }.AddChannel(
         2,
         DatagramDeliveryMode.ReliableSequenced,
         windowSize: windowSize,
         maxSendQueueDepth: maxQueueDepth,
         allowFragmentation: allowFrag,
         maxFragmentCount: maxFragCount);

      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, MakeOpts(), MakeOpts(), port: 11110);

      var validPayload = "valid-state-A"u8.ToArray();
      await Assert.That(clientPeer.TrySend(2, validPayload, deliveryToken: 1UL)).IsEqualTo(DatagramSendResult.Queued);

      // 3-fragment payload (3000B) violates whichever bound is set to 2 (or allowFrag == false)
      var oversizedPayload = new byte[3000];
      await Assert.That(clientPeer.TrySend(2, oversizedPayload, deliveryToken: 2UL)).IsEqualTo(DatagramSendResult.PayloadTooLarge);

      var notifications = new List<(ulong Token, DatagramDeliveryStatus Status)>();
      var delivered = new List<byte[]>();

      // Confirm no immediate Lost notification was emitted for token 1
      client.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.DeliveryNotification)
         {
            notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
         }
      });
      await Assert.That(notifications.Count).IsEqualTo(0);

      // Pump -> validPayload delivers cleanly and token 1 ACKs!
      for (var t = 0; t < 15; t++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.MessageReceived && evt.ChannelId == 2)
            {
               delivered.Add(evt.Payload.ToArray());
            }
         });
         client.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.DeliveryNotification)
            {
               notifications.Add((evt.DeliveryToken, evt.DeliveryStatus));
            }
         });
      }

      await Assert.That(delivered.Count).IsEqualTo(1);
      await Assert.That(delivered[0]).IsEquivalentTo(validPayload);
      await Assert.That(notifications).IsEquivalentTo([(1UL, DatagramDeliveryStatus.Acknowledged)]);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   [Arguments(DatagramDeliveryMode.UnreliableSequenced, false)]
   [Arguments(DatagramDeliveryMode.UnreliableSequenced, true)]
   [Arguments(DatagramDeliveryMode.ReliableSequenced, false)]
   [Arguments(DatagramDeliveryMode.ReliableSequenced, true)]
   public async Task SequencedChannels_NewerMessageClearsOlderIncompleteFragmentGroup_AndIgnoresLateMissingFragment(
      DatagramDeliveryMode mode,
      bool newerIsFragmented)
   {
      var hub = new SimulatedNetworkHub(seed: 7120 + (int)mode + (newerIsFragmented ? 10 : 0));
      DatagramOptions MakeOpts() => new DatagramOptions
      {
         ManualTick = true,
         DispatchMode = DatagramEventDispatchMode.Poll,
         MaxBytesPerSecondPerPeer = null,
         TimeSyncInterval = TimeSpan.Zero,
         Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C }
      }.AddChannel(0, mode, windowSize: 64, maxSendQueueDepth: 128, allowFragmentation: true);

      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, MakeOpts(), MakeOpts(), port: 11120);

      var msg1 = new byte[3000]; // 3 fragments
      var msg2 = newerIsFragmented ? new byte[3000] : "newer-single-msg"u8.ToArray();
      new Random(31).NextBytes(msg1);
      if (newerIsFragmented)
      {
         new Random(32).NextBytes(msg2);
      }

      var msg1Pkts = new List<(IPEndPoint Src, IPEndPoint Dst, byte[] Data)>();
      var msg2Pkts = new List<(IPEndPoint Src, IPEndPoint Dst, byte[] Data)>();
      var capturingMsg1 = true;

      hub.OnPacketSending = (src, dst, raw) =>
      {
         if (src.Equals(client.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
         {
            if (capturingMsg1)
            {
               msg1Pkts.Add((src, dst, (byte[])raw.Clone()));
            }
            else
            {
               msg2Pkts.Add((src, dst, (byte[])raw.Clone()));
            }
            return false;
         }
         return true;
      };

      await Assert.That(clientPeer.TrySend(0, msg1)).IsEqualTo(DatagramSendResult.Queued);
      client.Tick();
      await Assert.That(msg1Pkts.Count).IsEqualTo(3);

      capturingMsg1 = false;
      await Assert.That(clientPeer.TrySend(0, msg2)).IsEqualTo(DatagramSendResult.Queued);
      client.Tick();
      hub.OnPacketSending = null;
      await Assert.That(msg2Pkts.Count).IsEqualTo(newerIsFragmented ? 3 : 1);

      var delivered = new List<byte[]>();
      void DrainServer()
      {
         server.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.MessageReceived && evt.ChannelId == 0)
            {
               delivered.Add(evt.Payload.ToArray());
            }
         });
      }

      // 1. Deliver frags 0 & 1 of msg1 (missing frag 2) -> incomplete, nothing delivered
      hub.InjectRawPacket(msg1Pkts[0].Src, msg1Pkts[0].Dst, msg1Pkts[0].Data);
      hub.InjectRawPacket(msg1Pkts[1].Src, msg1Pkts[1].Dst, msg1Pkts[1].Data);
      server.Tick();
      DrainServer();
      await Assert.That(delivered.Count).IsEqualTo(0);

      // 2. Deliver all packets of newer msg2 -> clears incomplete msg1 group and delivers msg2 cleanly
      foreach (var p in msg2Pkts)
      {
         hub.InjectRawPacket(p.Src, p.Dst, p.Data);
      }
      server.Tick();
      DrainServer();
      await Assert.That(delivered.Count).IsEqualTo(1);
      await Assert.That(delivered[0]).IsEquivalentTo(msg2);

      // 3. Inject late frag 2 of msg1 -> MUST be dropped; msg1 never delivers!
      hub.InjectRawPacket(msg1Pkts[2].Src, msg1Pkts[2].Dst, msg1Pkts[2].Data);
      server.Tick();
      DrainServer();
      await Assert.That(delivered.Count).IsEqualTo(1);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   [Arguments(DatagramDeliveryMode.ReliableSequenced)]
   [Arguments(DatagramDeliveryMode.UnreliableSequenced)]
   public async Task SequencedChannels_FragmentedStraddling65535WrapDeliveredOutOfOrder_ReassemblesCleanly(
      DatagramDeliveryMode mode)
   {
      var hub = new SimulatedNetworkHub(seed: 7130 + (int)mode);
      DatagramOptions MakeOpts() => new DatagramOptions
      {
         ManualTick = true,
         DispatchMode = DatagramEventDispatchMode.Poll,
         MaxBytesPerSecondPerPeer = null,
         MaxDatagramsPerTick = 64,
         TimeSyncInterval = TimeSpan.Zero,
         Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C }
      }.AddChannel(0, mode, windowSize: 64, maxSendQueueDepth: 1024, allowFragmentation: true);

      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, MakeOpts(), MakeOpts(), port: 11130);

      // Advance ChannelSeq so that seq 65534 is delivered to server and _nextChannelSeq == 65535!
      byte[] tiny = [0x42];
      var allQueued = true;
      if (mode == DatagramDeliveryMode.ReliableSequenced)
      {
         // Superseding 65535 times before Tick() advances _nextChannelSeq to 65535 and leaves seq 65534 queued
         for (var i = 0; i < 65_535; i++)
         {
            if (clientPeer.TrySend(0, tiny) != DatagramSendResult.Queued)
            {
               allQueued = false;
               break;
            }
         }

         for (var t = 0; t < 10; t++)
         {
            client.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
            server.PollEvents(_ => { });
            client.PollEvents(_ => { });
         }
      }
      else
      {
         for (var i = 0; i < 65_535; i++)
         {
            if (clientPeer.TrySend(0, tiny) != DatagramSendResult.Queued)
            {
               allQueued = false;
               break;
            }
            if (i % 512 == 511)
            {
               client.Tick();
               server.Tick();
               server.PollEvents(_ => { });
               client.PollEvents(_ => { });
            }
         }
         client.Tick();
         server.Tick();
         server.PollEvents(_ => { });
         client.PollEvents(_ => { });
      }
      await Assert.That(allQueued).IsTrue();

      // Now send a 3-fragment message straddling wrap: ChannelSeqs = 65535 (frag 0), 0 (frag 1), 1 (frag 2)
      var wrapPayload = new byte[3000];
      new Random(65535).NextBytes(wrapPayload);

      var captured = new List<(IPEndPoint Src, IPEndPoint Dst, byte[] Data)>();
      hub.OnPacketSending = (src, dst, raw) =>
      {
         if (src.Equals(client.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
         {
            captured.Add((src, dst, (byte[])raw.Clone()));
            return false;
         }
         return true;
      };

      await Assert.That(clientPeer.TrySend(0, wrapPayload)).IsEqualTo(DatagramSendResult.Queued);
      client.Tick();
      hub.OnPacketSending = null;
      await Assert.That(captured.Count).IsEqualTo(3);

      // Deliver in exact reverse/out-of-order sequence: frag 2 (seq 1), frag 1 (seq 0), frag 0 (seq 65535)!
      hub.InjectRawPacket(captured[2].Src, captured[2].Dst, captured[2].Data);
      hub.InjectRawPacket(captured[1].Src, captured[1].Dst, captured[1].Data);
      hub.InjectRawPacket(captured[0].Src, captured[0].Dst, captured[0].Data);

      var delivered = new List<byte[]>();
      server.Tick();
      server.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.MessageReceived && evt.ChannelId == 0)
         {
            delivered.Add(evt.Payload.ToArray());
         }
      });

      await Assert.That(delivered.Count).IsEqualTo(1);
      await Assert.That(delivered[0]).IsEquivalentTo(wrapPayload);

      // Post-wrap message (ChannelSeq = 2) also delivers cleanly after logicalSeq = 65535
      var postWrap = "post-wrap-ok"u8.ToArray();
      await Assert.That(clientPeer.TrySend(0, postWrap)).IsEqualTo(DatagramSendResult.Queued);
      for (var t = 0; t < 10 && delivered.Count < 2; t++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
         server.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.MessageReceived && evt.ChannelId == 0)
            {
               delivered.Add(evt.Payload.ToArray());
            }
         });
         client.PollEvents(_ => { });
      }

      await Assert.That(delivered.Count).IsEqualTo(2);
      await Assert.That(delivered[1]).IsEquivalentTo(postWrap);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   [Arguments(DatagramSecurityMode.None)]
   [Arguments(DatagramSecurityMode.Crc32C)]
   [Arguments(DatagramSecurityMode.Aead)]
   public async Task ExactMtuBoundary_SinglePayloadVsPlusOne_AcrossAllSecurityModes(DatagramSecurityMode mode)
   {
      const int mtu = 1200;
      var trailerSize = mode switch
      {
         DatagramSecurityMode.Aead => 16,
         DatagramSecurityMode.Crc32C => 4,
         _ => 0
      };
      var maxBodySize = mtu - DatagramWireHeader.Size - trailerSize;
      // Channel 0 & 1 have ChannelSeq (2 bytes) + header (1 byte) + 2-byte VarInt (len in 128..16383) = 5 bytes overhead
      var maxSinglePayload = maxBodySize - 5;

      var hub = new SimulatedNetworkHub(seed: 7140 + (int)mode);
      DatagramOptions MakeOpts() => new DatagramOptions
      {
         ManualTick = true,
         DispatchMode = DatagramEventDispatchMode.Poll,
         MaxDatagramSize = mtu,
         MaxBytesPerSecondPerPeer = null,
         TimeSyncInterval = TimeSpan.Zero,
         Security = new DatagramSecurityOptions { Mode = mode }
      }
      .AddChannel(0, DatagramDeliveryMode.ReliableOrdered, allowFragmentation: false)
      .AddChannel(1, DatagramDeliveryMode.ReliableOrdered, allowFragmentation: true);

      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, MakeOpts(), MakeOpts(), port: 11140 + (int)mode);

      var exactPayload = new byte[maxSinglePayload];
      var plusOnePayload = new byte[maxSinglePayload + 1];
      new Random(41).NextBytes(exactPayload);
      new Random(42).NextBytes(plusOnePayload);

      // AllowFragmentation = false: exact boundary succeeds in 1 datagram; +1 returns PayloadTooLarge
      var sentBefore = clientPeer.Stats.DatagramsSent;
      await Assert.That(clientPeer.TrySend(0, exactPayload)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(0, plusOnePayload)).IsEqualTo(DatagramSendResult.PayloadTooLarge);
      client.Tick();
      await Assert.That(clientPeer.Stats.DatagramsSent - sentBefore).IsEqualTo(1L);

      // AllowFragmentation = true: exact boundary sends 1 datagram; +1 splits into exactly 2 fragments (2 datagrams)
      sentBefore = clientPeer.Stats.DatagramsSent;
      await Assert.That(clientPeer.TrySend(1, exactPayload)).IsEqualTo(DatagramSendResult.Queued);
      client.Tick();
      await Assert.That(clientPeer.Stats.DatagramsSent - sentBefore).IsEqualTo(1L);

      sentBefore = clientPeer.Stats.DatagramsSent;
      await Assert.That(clientPeer.TrySend(1, plusOnePayload)).IsEqualTo(DatagramSendResult.Queued);
      client.Tick();
      await Assert.That(clientPeer.Stats.DatagramsSent - sentBefore).IsEqualTo(2L);

      var ch0Deliveries = new List<byte[]>();
      var ch1Deliveries = new List<byte[]>();
      for (var t = 0; t < 15; t++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.PollEvents(evt =>
         {
            if (evt.Type != DatagramEventType.MessageReceived) return;
            if (evt.ChannelId == 0) ch0Deliveries.Add(evt.Payload.ToArray());
            if (evt.ChannelId == 1) ch1Deliveries.Add(evt.Payload.ToArray());
         });
         client.PollEvents(_ => { });
      }

      await Assert.That(ch0Deliveries.Count).IsEqualTo(1);
      await Assert.That(ch0Deliveries[0]).IsEquivalentTo(exactPayload);
      await Assert.That(ch1Deliveries.Count).IsEqualTo(2);
      await Assert.That(ch1Deliveries[0]).IsEquivalentTo(exactPayload);
      await Assert.That(ch1Deliveries[1]).IsEquivalentTo(plusOnePayload);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task ReliableChannel_FragmentCountExceedingWindowSize_ReturnsPayloadTooLarge_AndAtomicQueueFullLeavesQueueIntact()
   {
      var hub = new SimulatedNetworkHub(seed: 7150);
      DatagramOptions MakeOpts() => new DatagramOptions
      {
         ManualTick = true,
         DispatchMode = DatagramEventDispatchMode.Poll,
         MaxBytesPerSecondPerPeer = null,
         TimeSyncInterval = TimeSpan.Zero,
         Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Crc32C }
      }
      .AddChannel(0, DatagramDeliveryMode.ReliableOrdered, windowSize: 2, maxSendQueueDepth: 10, allowFragmentation: true, maxFragmentCount: 10)
      .AddChannel(1, DatagramDeliveryMode.ReliableOrdered, windowSize: 10, maxSendQueueDepth: 5, allowFragmentation: true, maxFragmentCount: 10);

      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, MakeOpts(), MakeOpts(), port: 11150);

      // 1. Ch 0: WindowSize=2, MaxFragmentCount=10 -> 3-fragment payload MUST fail with PayloadTooLarge, while 2-frag succeeds
      var threeFragPayload = new byte[3000];
      var twoFragPayload = new byte[2000];
      new Random(51).NextBytes(twoFragPayload);

      await Assert.That(clientPeer.TrySend(0, threeFragPayload)).IsEqualTo(DatagramSendResult.PayloadTooLarge);
      await Assert.That(clientPeer.Stats.UnackedReliableMessages).IsEqualTo(0L);
      await Assert.That(clientPeer.TrySend(0, twoFragPayload)).IsEqualTo(DatagramSendResult.Queued);

      // 2. Ch 1: MaxSendQueueDepth=5 with 3 queued -> 3-fragment payload fails atomically with QueueFull (0 fragments enqueued!)
      await Assert.That(clientPeer.TrySend(1, BitConverter.GetBytes(10))).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(1, BitConverter.GetBytes(20))).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(1, BitConverter.GetBytes(30))).IsEqualTo(DatagramSendResult.Queued);

      // Only 2 slots remain -> 3-fragment payload MUST fail atomically with QueueFull
      await Assert.That(clientPeer.TrySend(1, threeFragPayload)).IsEqualTo(DatagramSendResult.QueueFull);

      // Next 2 single messages MUST still fit (proving 0 partial fragments were enqueued!)
      await Assert.That(clientPeer.TrySend(1, BitConverter.GetBytes(40))).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(1, BitConverter.GetBytes(50))).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(1, BitConverter.GetBytes(60))).IsEqualTo(DatagramSendResult.QueueFull);

      byte[]? ch0Got = null;
      var ch1Got = new List<int>();
      for (var t = 0; t < 25; t++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.PollEvents(evt =>
         {
            if (evt.Type != DatagramEventType.MessageReceived) return;
            if (evt.ChannelId == 0) ch0Got = evt.Payload.ToArray();
            if (evt.ChannelId == 1) ch1Got.Add(BinaryPrimitives.ReadInt32LittleEndian(evt.Payload.Span));
         });
         client.PollEvents(_ => { });
      }

      await Assert.That(ch0Got).IsEquivalentTo(twoFragPayload);
      await Assert.That(ch1Got).IsEquivalentTo([10, 20, 30, 40, 50]);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task ReliableOrdered_BackToBackFragmentedMessages_DropFrag0OfMsg1_DrainsInStrictFifoOrderViaDrainContiguousOrdered()
   {
      var hub = new SimulatedNetworkHub(seed: 7160);
      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, port: 11160);

      var msg1 = new byte[3000]; // 3 fragments: ChannelSeq 0, 1, 2
      var msg2 = new byte[3000]; // 3 fragments: ChannelSeq 3, 4, 5
      new Random(61).NextBytes(msg1);
      new Random(62).NextBytes(msg2);

      // Drop ONLY the very first physical Data datagram (frag 0 of msg1); let frags 1..2 of msg1 & all frags of msg2 arrive first!
      var dataCount = 0;
      hub.OnPacketSending = (src, _, raw) =>
      {
         if (src.Equals(client.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
         {
            dataCount++;
            return dataCount != 1;
         }
         return true;
      };

      await Assert.That(clientPeer.TrySend(0, msg1)).IsEqualTo(DatagramSendResult.Queued);
      await Assert.That(clientPeer.TrySend(0, msg2)).IsEqualTo(DatagramSendResult.Queued);

      client.Tick(); // Sends 6 datagrams; #1 (msg1 frag 0) dropped, #2..#6 delivered to server!
      await Assert.That(dataCount).IsEqualTo(6);
      hub.OnPacketSending = null;

      var delivered = new List<byte[]>();
      server.Tick(); // Processes msg1 frags 1..2 and msg2 frags 0..2 into _orderedSlots!
      server.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.MessageReceived && evt.ChannelId == 0)
         {
            delivered.Add(evt.Payload.ToArray());
         }
      });

      // Neither msg1 nor msg2 can deliver yet because ChannelSeq 0 is missing!
      await Assert.That(delivered.Count).IsEqualTo(0);

      // Now let server ACK packets #2..#6 -> triggers fast-retransmit of frag 0 -> DrainContiguousOrdered drains msg1 then msg2!
      for (var t = 0; t < 20 && delivered.Count < 2; t++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.MessageReceived && evt.ChannelId == 0)
            {
               delivered.Add(evt.Payload.ToArray());
            }
         });
         client.PollEvents(_ => { });
      }

      await Assert.That(delivered.Count).IsEqualTo(2);
      await Assert.That(delivered[0]).IsEquivalentTo(msg1);
      await Assert.That(delivered[1]).IsEquivalentTo(msg2);
      await Assert.That(clientPeer.Stats.MessagesRetransmitted).IsGreaterThanOrEqualTo(1L);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }
}
