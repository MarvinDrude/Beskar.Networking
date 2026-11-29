using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Beskar.Networking.Datagram.Enums;
using Beskar.Networking.Datagram.Options;
using Beskar.Networking.Datagram.Protocol;
using Beskar.Networking.Datagram.Telemetry;
using Beskar.Networking.Datagram.Transport;

namespace Beskar.Networking.Datagram.Tests;

[NotInParallel]
public class HostLifecycleMetricsAndTransportGuardTests
{
   private static DatagramOptions CreateOptions(
      DatagramSecurityMode mode = DatagramSecurityMode.Aead,
      DatagramEventDispatchMode dispatchMode = DatagramEventDispatchMode.Poll,
      bool manualTick = true,
      int maxQueuedEvents = 8192)
   {
      return new DatagramOptions
      {
         ManualTick = manualTick,
         DispatchMode = dispatchMode,
         MaxQueuedEvents = maxQueuedEvents,
         MaxBytesPerSecondPerPeer = null,
         TimeSyncInterval = TimeSpan.Zero,
         ConnectTimeout = TimeSpan.FromSeconds(5),
         HandshakeRetryInterval = TimeSpan.FromMilliseconds(100),
         PeerTimeout = TimeSpan.FromSeconds(15),
         Security = new DatagramSecurityOptions
         {
            Mode = mode,
            AllowEndpointMigration = true
         }
      }
      .AddChannel(0, DatagramDeliveryMode.ReliableOrdered)
      .AddChannel(1, DatagramDeliveryMode.UnreliableUnordered);
   }

   private static async Task<(DatagramHost Server, DatagramHost Client, DatagramPeer ClientPeer, DatagramPeer ServerPeer)>
      ConnectPairAsync(
         SimulatedNetworkHub hub,
         DatagramOptions? serverOpts = null,
         DatagramOptions? clientOpts = null,
         int port = 11400,
         SimulatedDatagramTransport? clientTransport = null,
         IPEndPoint? clientBindEp = null)
   {
      var serverEp = new IPEndPoint(IPAddress.Loopback, port);
      var server = new DatagramHost(serverEp, serverOpts ?? CreateOptions(), hub.CreateTransport(), hub.Time);
      var client = new DatagramHost(clientBindEp ?? new IPEndPoint(IPAddress.Loopback, 0), clientOpts ?? CreateOptions(), clientTransport ?? hub.CreateTransport(), hub.Time);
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
      if ((serverOpts?.DispatchMode ?? DatagramEventDispatchMode.Poll) == DatagramEventDispatchMode.Poll)
      {
         server.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.PeerConnected)
            {
               sp = evt.Peer;
            }
         });
      }
      else
      {
         server.TryGetPeer(1u, out sp);
      }

      if ((clientOpts?.DispatchMode ?? DatagramEventDispatchMode.Poll) == DatagramEventDispatchMode.Poll)
      {
         client.PollEvents(_ => { });
      }

      await Assert.That(sp).IsNotNull();
      return (server, client, cp, sp!);
   }

   [Test]
   public async Task LocalDisconnect_EmitsGracefulLocalLocally_IsIdempotent_AndThirdRedundantBurstDisconnectsRemote()
   {
      var hub = new SimulatedNetworkHub(seed: 9501);
      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, port: 11401);

      var disconnectPktsSeen = 0;
      hub.OnPacketSending = (src, _, raw) =>
      {
         if (src.Equals(client.LocalEndPoint) && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Disconnect)
         {
            disconnectPktsSeen++;
            return disconnectPktsSeen == 3; // Drop first 2 Disconnect packets, let only 3rd through!
         }
         return true;
      };

      // Local Disconnect transitions to Disconnecting; second call is idempotent and must not overwrite reason
      clientPeer.Disconnect("maintenance"u8);
      await Assert.That(clientPeer.State).IsEqualTo(DatagramPeerState.Disconnecting);
      clientPeer.Disconnect("should-be-ignored"u8);

      client.Tick();

      var localDisconnects = new List<(DatagramDisconnectReason Reason, string Text)>();
      client.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.PeerDisconnected)
         {
            localDisconnects.Add((evt.DisconnectReason, Encoding.UTF8.GetString(evt.Payload.Span)));
         }
      });

      await Assert.That(disconnectPktsSeen).IsEqualTo(3);
      await Assert.That(client.PeerCount).IsEqualTo(0);
      await Assert.That(clientPeer.State).IsEqualTo(DatagramPeerState.Disconnected);
      await Assert.That(localDisconnects).IsEquivalentTo([(DatagramDisconnectReason.GracefulLocal, "maintenance")]);

      // Repeat Disconnect after already Disconnected is a safe no-op with 0 additional events
      clientPeer.Disconnect("after-closed"u8);
      client.Tick();
      client.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.PeerDisconnected)
         {
            localDisconnects.Add((evt.DisconnectReason, Encoding.UTF8.GetString(evt.Payload.Span)));
         }
      });
      await Assert.That(localDisconnects.Count).IsEqualTo(1);

      // Server receives the 3rd redundant Disconnect packet -> disconnects with GracefulRemote & exact reason!
      server.Tick();
      var remoteDisconnects = new List<(DatagramDisconnectReason Reason, string Text)>();
      server.PollEvents(evt =>
      {
         if (evt.Type == DatagramEventType.PeerDisconnected)
         {
            remoteDisconnects.Add((evt.DisconnectReason, Encoding.UTF8.GetString(evt.Payload.Span)));
         }
      });

      await Assert.That(remoteDisconnects).IsEquivalentTo([(DatagramDisconnectReason.GracefulRemote, "maintenance")]);
      await Assert.That(server.PeerCount).IsEqualTo(0);

      await client.DisposeAsync();
      await server.DisposeAsync();
   }

   [Test]
   public async Task AsyncDispatchCallbacks_ExceptionsInAllFiveCallbacks_DoNotKillDispatchLoop()
   {
      var hub = new SimulatedNetworkHub(seed: 9502);
      var serverEp = new IPEndPoint(IPAddress.Loopback, 11402);

      var serverOpts = CreateOptions(DatagramSecurityMode.Crc32C, DatagramEventDispatchMode.Async, manualTick: true);
      await using var server = new DatagramHost(serverEp, serverOpts, hub.CreateTransport(), hub.Time);

      var connectedCalls = 0;
      var messageCalls = 0;
      var migratedCalls = 0;
      var deliveryCalls = 0;
      var disconnectedCalls = 0;

      var connected2Tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var message2Tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var migrated2Tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var delivery2Tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var disconnected2Tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      server.Events.PeerConnected = (_, _) =>
      {
         if (Interlocked.Increment(ref connectedCalls) == 1)
         {
            throw new InvalidOperationException("Boom in PeerConnected");
         }
         connected2Tcs.TrySetResult();
         return ValueTask.CompletedTask;
      };
      server.Events.MessageReceived = (_, _, _, _, _) =>
      {
         if (Interlocked.Increment(ref messageCalls) == 1)
         {
            throw new InvalidOperationException("Boom in MessageReceived");
         }
         message2Tcs.TrySetResult();
         return ValueTask.CompletedTask;
      };
      server.Events.PeerMigrated = (_, _, _, _) =>
      {
         if (Interlocked.Increment(ref migratedCalls) == 1)
         {
            throw new InvalidOperationException("Boom in PeerMigrated");
         }
         migrated2Tcs.TrySetResult();
         return ValueTask.CompletedTask;
      };
      server.Events.MessageDeliveryUpdated = (_, _, _, _, _) =>
      {
         if (Interlocked.Increment(ref deliveryCalls) == 1)
         {
            throw new InvalidOperationException("Boom in MessageDeliveryUpdated");
         }
         delivery2Tcs.TrySetResult();
         return ValueTask.CompletedTask;
      };
      server.Events.PeerDisconnected = (_, _, _, _) =>
      {
         if (Interlocked.Increment(ref disconnectedCalls) == 1)
         {
            throw new InvalidOperationException("Boom in PeerDisconnected");
         }
         disconnected2Tcs.TrySetResult();
         return ValueTask.CompletedTask;
      };
      server.Start();

      // Run 2 sequential client lifecycles triggering every single one of the 5 callbacks twice!
      for (var round = 1; round <= 2; round++)
      {
         var ct = hub.CreateTransport();
         await using var client = new DatagramHost(
            new IPEndPoint(IPAddress.Loopback, 54100 + round * 10),
            CreateOptions(DatagramSecurityMode.Crc32C, DatagramEventDispatchMode.Poll, manualTick: true),
            ct,
            hub.Time);
         client.Start();

         var connectTask = client.ConnectAsync(serverEp);
         for (var i = 0; i < 20 && !connectTask.IsCompleted; i++)
         {
            client.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
         }
         var clientPeer = await connectTask;
         await Assert.That(server.TryGetPeer((uint)round, out var serverPeer)).IsTrue();

         // MessageReceived + PeerMigrated
         hub.MigrateEndpoint(ct, new IPEndPoint(IPAddress.Parse($"10.0.{round}.99"), 54101 + round * 10));
         clientPeer.TrySend(0, "hello"u8);
         client.Tick();
         server.Tick();

         // MessageDeliveryUpdated (server sends tracked message -> client ACKs -> server receives ACK)
         serverPeer!.TrySend(0, "tracked-from-server"u8, deliveryToken: (ulong)(round * 100));
         for (var i = 0; i < 10; i++)
         {
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
            client.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
            client.PollEvents(_ => { });
         }

         // PeerDisconnected
         clientPeer.Disconnect("bye"u8);
         client.Tick();
         server.Tick();
      }

      await Task.WhenAll(
         connected2Tcs.Task,
         message2Tcs.Task,
         migrated2Tcs.Task,
         delivery2Tcs.Task,
         disconnected2Tcs.Task).WaitAsync(TimeSpan.FromSeconds(3));

      await Assert.That(Volatile.Read(ref connectedCalls)).IsEqualTo(2);
      await Assert.That(Volatile.Read(ref messageCalls)).IsEqualTo(2);
      await Assert.That(Volatile.Read(ref migratedCalls)).IsEqualTo(2);
      await Assert.That(Volatile.Read(ref deliveryCalls)).IsEqualTo(2);
      await Assert.That(Volatile.Read(ref disconnectedCalls)).IsEqualTo(2);
   }

   [Test]
   public async Task TryPollEventOverflowRecovery_DoubleDispose_AsyncDropWriteOverflow_AndReadEventsAsyncAllEventTypes()
   {
      // 1. Direct TryPollEvent + poll overflow recovery + safe double-dispose of DatagramEvent
      {
         var hub = new SimulatedNetworkHub(seed: 9503);
         var (server, client, clientPeer, _) = await ConnectPairAsync(
            hub,
            CreateOptions(DatagramSecurityMode.Crc32C, DatagramEventDispatchMode.Poll, maxQueuedEvents: 5),
            CreateOptions(DatagramSecurityMode.Crc32C, DatagramEventDispatchMode.Poll),
            port: 11403);

         // Overflow poll queue (send 12 messages into MaxQueuedEvents=5)
         for (var i = 0; i < 12; i++)
         {
            clientPeer.TrySend(1, BitConverter.GetBytes(i));
         }
         client.Tick();
         server.Tick();

         var batch1 = new List<int>();
         while (server.TryPollEvent(out var evt))
         {
            if (evt.Type == DatagramEventType.MessageReceived)
            {
               batch1.Add(BinaryPrimitives.ReadInt32LittleEndian(evt.Payload.Span));
            }
            // Double-dispose DatagramEvent safely!
            evt.Dispose();
            evt.Dispose();
         }

         await Assert.That(batch1).IsEquivalentTo([0, 1, 2, 3, 4]);
         await Assert.That(server.TryPollEvent(out _)).IsFalse();

         // Send 5 more -> confirm _queuedPollCount recovered completely and all 5 are accepted!
         for (var i = 100; i < 105; i++)
         {
            clientPeer.TrySend(1, BitConverter.GetBytes(i));
         }
         client.Tick();
         server.Tick();

         var batch2 = new List<int>();
         while (server.TryPollEvent(out var evt))
         {
            using (evt)
            {
               if (evt.Type == DatagramEventType.MessageReceived)
               {
                  batch2.Add(BinaryPrimitives.ReadInt32LittleEndian(evt.Payload.Span));
               }
            }
         }
         await Assert.That(batch2).IsEquivalentTo([100, 101, 102, 103, 104]);

         await client.DisposeAsync();
         await server.DisposeAsync();
      }

      // 2. Async queue overflow (DropWrite) + ReadEventsAsync delivering DeliveryNotification, PeerMigrated, PeerDisconnected
      {
         var hub = new SimulatedNetworkHub(seed: 9504);
         var oldClientEp = new IPEndPoint(IPAddress.Loopback, 54201);
         var newClientEp = new IPEndPoint(IPAddress.Parse("10.44.55.66"), 54202);
         var clientTransport = hub.CreateTransport();

         // Server runs in Async mode with NO callbacks (user reads via ReadEventsAsync) and MaxQueuedEvents = 4!
         var (server, client, clientPeer, serverPeer) = await ConnectPairAsync(
            hub,
            CreateOptions(DatagramSecurityMode.Crc32C, DatagramEventDispatchMode.Async, manualTick: true, maxQueuedEvents: 4),
            CreateOptions(DatagramSecurityMode.Crc32C, DatagramEventDispatchMode.Poll, manualTick: true),
            port: 11404,
            clientTransport: clientTransport,
            clientBindEp: oldClientEp);

         using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
         await using var enumerator = server.ReadEventsAsync(cts.Token).GetAsyncEnumerator(cts.Token);

         // Drain initial PeerConnected event
         await Assert.That(await enumerator.MoveNextAsync()).IsTrue();
         using (enumerator.Current)
         {
            await Assert.That(enumerator.Current.Type).IsEqualTo(DatagramEventType.PeerConnected);
         }

         // Burst 10 messages into bounded channel of capacity 4 -> DropWrite retains first 4 (0..3) and drops 4..9 safely!
         for (var i = 0; i < 10; i++)
         {
            clientPeer.TrySend(1, BitConverter.GetBytes(i));
         }
         client.Tick();
         server.Tick();

         var kept = new List<int>();
         for (var i = 0; i < 4; i++)
         {
            await Assert.That(await enumerator.MoveNextAsync()).IsTrue();
            using (enumerator.Current)
            {
               await Assert.That(enumerator.Current.Type).IsEqualTo(DatagramEventType.MessageReceived);
               kept.Add(BinaryPrimitives.ReadInt32LittleEndian(enumerator.Current.Payload.Span));
            }
         }
         await Assert.That(kept).IsEquivalentTo([0, 1, 2, 3]);

         // Now trigger DeliveryNotification, PeerMigrated, and PeerDisconnected and read all 3 via ReadEventsAsync!
         serverPeer.TrySend(0, "tracked-async"u8, deliveryToken: 777UL);
         for (var i = 0; i < 8; i++)
         {
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
            client.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
            client.PollEvents(_ => { });
         }

         hub.MigrateEndpoint(clientTransport, newClientEp);
         clientPeer.TrySend(1, "after-mig"u8);
         client.Tick();
         server.Tick();

         clientPeer.Disconnect("eof"u8);
         client.Tick();
         server.Tick();

         var sawDelivery = false;
         var sawMigrated = false;
         var sawDisconnected = false;

         while (!sawDelivery || !sawMigrated || !sawDisconnected)
         {
            await Assert.That(await enumerator.MoveNextAsync()).IsTrue();
            using var evt = enumerator.Current;
            switch (evt.Type)
            {
               case DatagramEventType.DeliveryNotification:
                  await Assert.That(evt.DeliveryToken).IsEqualTo(777UL);
                  await Assert.That(evt.DeliveryStatus).IsEqualTo(DatagramDeliveryStatus.Acknowledged);
                  sawDelivery = true;
                  break;
               case DatagramEventType.PeerMigrated:
                  await Assert.That(evt.PreviousEndPoint).IsEqualTo(oldClientEp);
                  await Assert.That(evt.NewEndPoint).IsEqualTo(newClientEp);
                  sawMigrated = true;
                  break;
               case DatagramEventType.PeerDisconnected:
                  await Assert.That(evt.DisconnectReason).IsEqualTo(DatagramDisconnectReason.GracefulRemote);
                  await Assert.That(Encoding.UTF8.GetString(evt.Payload.Span)).IsEqualTo("eof");
                  sawDisconnected = true;
                  break;
            }
         }

         await client.DisposeAsync();
         await server.DisposeAsync();
      }
   }

   [Test]
   public async Task HostDisposalDuringSendingAcceptAndPendingValidateConnection_CleansUpSafely()
   {
      // 1. Dispose client while active handshake is in ClientHandshakeStage.SendingAccept
      {
         var hub = new SimulatedNetworkHub(seed: 9505);
         var serverEp = new IPEndPoint(IPAddress.Loopback, 11405);
         await using var server = new DatagramHost(serverEp, CreateOptions(), hub.CreateTransport(), hub.Time);
         var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(), hub.CreateTransport(), hub.Time);
         server.Start();
         client.Start();

         var sawAccept = false;
         hub.OnPacketSending = (_, _, raw) =>
         {
            if (DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.ConnectAccept)
            {
               sawAccept = true;
               return false; // Hold client in SendingAccept stage!
            }
            return true;
         };

         var connectTask = client.ConnectAsync(serverEp);
         for (var i = 0; i < 15 && !sawAccept; i++)
         {
            client.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
         }

         await Assert.That(sawAccept).IsTrue();
         await Assert.That(connectTask.IsCompleted).IsFalse();

         await client.DisposeAsync();
         await Assert.That(async () => { await connectTask; }).Throws<OperationCanceledException>();
      }

      // 2. Dispose server while async ValidateConnection is paused awaiting an external gate
      {
         var opts = CreateOptions(DatagramSecurityMode.Aead, DatagramEventDispatchMode.Async, manualTick: false);
         opts.TickInterval = TimeSpan.FromMilliseconds(5);

         var server = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), opts);
         var enteredValidation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
         var releaseValidation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         server.Events.ValidateConnection = async _ =>
         {
            enteredValidation.TrySetResult();
            await releaseValidation.Task;
         };
         server.Start();

         var clientOpts = CreateOptions(DatagramSecurityMode.Aead, DatagramEventDispatchMode.Async, manualTick: false);
         clientOpts.TickInterval = TimeSpan.FromMilliseconds(5);
         clientOpts.ConnectTimeout = TimeSpan.FromSeconds(2);
         await using var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), clientOpts);
         client.Start();

         using var clientCts = new CancellationTokenSource();
         var connectTask = client.ConnectAsync(server.LocalEndPoint!, ct: clientCts.Token);

         await enteredValidation.Task.WaitAsync(TimeSpan.FromSeconds(3));

         // Dispose server BEFORE releasing ValidateConnection!
         await server.DisposeAsync();
         releaseValidation.TrySetResult();
         await Task.Delay(30);

         await Assert.That(server.PeerCount).IsEqualTo(0);

         await clientCts.CancelAsync();
         try { await connectTask; } catch (OperationCanceledException) { }
      }
   }

   [Test]
   public async Task HostLifecycle_AutoStart_DefaultCtorExchange_DoubleDispose_PostDisposeTick_AndDisconnectingRoutingGuards()
   {
      // 1. Auto-Start() via Tick() and ConnectAsync(), plus double DisposeAsync() and post-dispose Tick() no-op
      {
         var hub = new SimulatedNetworkHub(seed: 9506);
         var serverEp = new IPEndPoint(IPAddress.Loopback, 11406);
         var server = new DatagramHost(serverEp, CreateOptions(), hub.CreateTransport(), hub.Time);
         var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(), hub.CreateTransport(), hub.Time);

         // Neither host has called Start() yet!
         await Assert.That(server.LocalEndPoint).IsNull();
         await Assert.That(client.LocalEndPoint).IsNull();

         // Tick() auto-starts server
         server.Tick();
         await Assert.That(server.LocalEndPoint).IsEqualTo(serverEp);

         // ConnectAsync() auto-starts client
         var connectTask = client.ConnectAsync(serverEp);
         await Assert.That(client.LocalEndPoint).IsNotNull();

         for (var i = 0; i < 30 && !connectTask.IsCompleted; i++)
         {
            client.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
         }
         await connectTask;

         // Double DisposeAsync() is idempotent and post-dispose Tick() is a safe no-op
         await client.DisposeAsync();
         await client.DisposeAsync();
         client.Tick();

         await server.DisposeAsync();
         await server.DisposeAsync();
         server.Tick();
      }

      // 2. Parameterless new DatagramHost() auto-configures channel 0 (ReliableOrdered) and exchanges over real loopback
      {
         await using var defaultServer = new DatagramHost();
         await using var defaultClient = new DatagramHost();
         defaultServer.Start();

         var target = new IPEndPoint(IPAddress.Loopback, defaultServer.LocalEndPoint!.Port);
         var peer = await defaultClient.ConnectAsync(target).WaitAsync(TimeSpan.FromSeconds(3));
         await Assert.That(peer.TrySend(0, "default-ctor-ok"u8)).IsEqualTo(DatagramSendResult.Queued);

         string? received = null;
         var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(3);
         while (received is null && DateTime.UtcNow < deadline)
         {
            defaultServer.PollEvents(evt =>
            {
               if (evt.Type == DatagramEventType.MessageReceived && evt.ChannelId == 0)
               {
                  received = Encoding.UTF8.GetString(evt.Payload.Span);
               }
            });
            if (received is null)
            {
               await Task.Delay(10);
            }
         }
         await Assert.That(received).IsEqualTo("default-ctor-ok");
      }

      // 3. Broadcast & SendTo ignore Disconnecting & unknown PeerIds; TryGetPeer false on unknown & disconnected
      {
         var hub = new SimulatedNetworkHub(seed: 9507);
         var serverEp = new IPEndPoint(IPAddress.Loopback, 11407);
         await using var server = new DatagramHost(serverEp, CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
         await using var c1 = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
         await using var c2 = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), CreateOptions(DatagramSecurityMode.Crc32C), hub.CreateTransport(), hub.Time);
         server.Start();
         c1.Start();
         c2.Start();

         var t1 = c1.ConnectAsync(serverEp);
         var t2 = c2.ConnectAsync(serverEp);
         for (var i = 0; i < 30 && (!t1.IsCompleted || !t2.IsCompleted); i++)
         {
            c1.Tick();
            c2.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
         }
         await t1;
         await t2;

         var serverPeers = new List<DatagramPeer>();
         server.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.PeerConnected) serverPeers.Add(evt.Peer);
         });
         c1.PollEvents(_ => { });
         c2.PollEvents(_ => { });

         await Assert.That(serverPeers.Count).IsEqualTo(2);
         var sp1 = serverPeers[0];
         var sp2 = serverPeers[1];

         await Assert.That(server.TryGetPeer(sp1.PeerId, out var found1)).IsTrue();
         await Assert.That(ReferenceEquals(found1, sp1)).IsTrue();
         await Assert.That(server.TryGetPeer(9999u, out var unknownPeer)).IsFalse();
         await Assert.That(unknownPeer).IsNull();

         // Move sp1 into Disconnecting state WITHOUT ticking server yet
         sp1.Disconnect("leaving"u8);
         await Assert.That(sp1.State).IsEqualTo(DatagramPeerState.Disconnecting);

         // Broadcast and SendTo must ignore Disconnecting sp1 and unknown PeerId 9999 while queueing on Connected sp2!
         server.Broadcast(0, "broadcast-live"u8);
         server.SendTo([sp1.PeerId, sp2.PeerId, 9999u], 0, "sendto-live"u8);

         await Assert.That(sp1.Stats.UnackedReliableMessages).IsEqualTo(0L);
         await Assert.That(sp2.Stats.UnackedReliableMessages).IsEqualTo(2L);

         var c1Msgs = new List<string>();
         var c2Msgs = new List<string>();
         for (var i = 0; i < 15; i++)
         {
            server.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
            c1.Tick();
            c2.Tick();
            hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(15));
            c1.PollEvents(e => { if (e.Type == DatagramEventType.MessageReceived) c1Msgs.Add(Encoding.UTF8.GetString(e.Payload.Span)); });
            c2.PollEvents(e => { if (e.Type == DatagramEventType.MessageReceived) c2Msgs.Add(Encoding.UTF8.GetString(e.Payload.Span)); });
            server.PollEvents(_ => { });
         }

         // Determine which client corresponds to sp1 vs sp2 (connection completion order may vary with port)
         var disconnectedClientMsgs = c1Msgs.Count == 0 ? c1Msgs : c2Msgs;
         var liveClientMsgs = c1Msgs.Count == 0 ? c2Msgs : c1Msgs;

         await Assert.That(disconnectedClientMsgs.Count).IsEqualTo(0);
         await Assert.That(liveClientMsgs).IsEquivalentTo(["broadcast-live", "sendto-live"]);
         await Assert.That(server.TryGetPeer(sp1.PeerId, out _)).IsFalse();
         await Assert.That(server.PeerCount).IsEqualTo(1);
      }
   }

   [Test]
   public async Task DatagramMetrics_MeterListenerObservesAllTenInstrumentsAccurately()
   {
      var longSums = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);
      var rttSamples = new ConcurrentBag<double>();
      var enabledInstruments = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);

      using var listener = new MeterListener();
      listener.InstrumentPublished = (inst, l) =>
      {
         if (inst.Meter.Name == DatagramMetrics.MeterName)
         {
            enabledInstruments[inst.Name] = 1;
            l.EnableMeasurementEvents(inst);
         }
      };
      listener.SetMeasurementEventCallback<long>((inst, value, _, _) =>
      {
         longSums.AddOrUpdate(inst.Name, value, (_, prev) => prev + value);
      });
      listener.SetMeasurementEventCallback<double>((inst, value, _, _) =>
      {
         if (inst.Name == "beskar.datagram.rtt")
         {
            rttSamples.Add(value);
         }
      });
      listener.Start();

      var hub = new SimulatedNetworkHub(seed: 9508, chaos: new SimulatedChaosProfile
      {
         MinLatency = TimeSpan.FromMilliseconds(15),
         MaxLatency = TimeSpan.FromMilliseconds(15)
      });

      var (server, client, clientPeer, _) = await ConnectPairAsync(hub, CreateOptions(), CreateOptions(), port: 11408);

      // 1. Drop first client Data packet to force a retransmission (PacketsRetransmitted >= 1)
      var droppedFirstData = false;
      hub.OnPacketSending = (src, _, raw) =>
      {
         if (!droppedFirstData && src.Equals(client.LocalEndPoint)
             && DatagramWireHeader.TryRead(raw, out var hdr) && hdr.Kind == DatagramPacketKind.Data)
         {
            droppedFirstData = true;
            return false;
         }
         return true;
      };

      clientPeer.TrySend(0, "metrics-retransmit-msg"u8);

      var serverGotMsg = false;
      for (var t = 0; t < 40 && (!serverGotMsg || rttSamples.IsEmpty); t++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.PollEvents(evt =>
         {
            if (evt.Type == DatagramEventType.MessageReceived) serverGotMsg = true;
         });
         client.PollEvents(_ => { });
      }
      hub.OnPacketSending = null;

      // 2. Inject a corrupted AEAD packet to increment SecurityRejections
      var badPkt = new byte[DatagramWireHeader.Size + 24];
      new DatagramWireHeader(DatagramPacketKind.Data, DatagramWireHeader.CurrentVersion, IsEncrypted: true, clientPeer.SessionToken, PacketSeq: 999, 0, 0)
         .Write(badPkt.AsSpan(0, DatagramWireHeader.Size));
      hub.InjectRawPacket(client.LocalEndPoint!, server.LocalEndPoint!, badPkt);
      server.Tick();

      // 3. Disconnect gracefully so PeersActive returns to net 0 and PeersDisconnected increments
      clientPeer.Disconnect("metrics-done"u8);
      for (var t = 0; t < 10; t++)
      {
         client.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.Tick();
         hub.AdvanceAndDeliver(TimeSpan.FromMilliseconds(20));
         server.PollEvents(_ => { });
         client.PollEvents(_ => { });
      }

      await client.DisposeAsync();
      await server.DisposeAsync();

      var allTen = new[]
      {
         "beskar.datagram.peers.active",
         "beskar.datagram.peers.connected",
         "beskar.datagram.peers.disconnected",
         "beskar.datagram.packets.sent",
         "beskar.datagram.packets.received",
         "beskar.datagram.messages.retransmitted",
         "beskar.datagram.security.rejected",
         "beskar.datagram.bytes.sent",
         "beskar.datagram.bytes.received",
         "beskar.datagram.rtt"
      };

      foreach (var name in allTen)
      {
         await Assert.That(enabledInstruments.ContainsKey(name)).IsTrue();
      }

      await Assert.That(longSums["beskar.datagram.peers.active"]).IsEqualTo(0L);
      await Assert.That(longSums["beskar.datagram.peers.connected"]).IsEqualTo(2L);
      await Assert.That(longSums["beskar.datagram.peers.disconnected"]).IsEqualTo(2L);
      await Assert.That(longSums["beskar.datagram.packets.sent"]).IsGreaterThan(0L);
      await Assert.That(longSums["beskar.datagram.packets.received"]).IsGreaterThan(0L);
      await Assert.That(longSums["beskar.datagram.messages.retransmitted"]).IsGreaterThanOrEqualTo(1L);
      await Assert.That(longSums["beskar.datagram.security.rejected"]).IsGreaterThanOrEqualTo(1L);
      await Assert.That(longSums["beskar.datagram.bytes.sent"]).IsGreaterThan(0L);
      await Assert.That(longSums["beskar.datagram.bytes.received"]).IsGreaterThan(0L);
      await Assert.That(rttSamples.Count).IsGreaterThanOrEqualTo(1);
      await Assert.That(rttSamples.Max()).IsGreaterThanOrEqualTo(20.0);
   }

   [Test]
   public async Task TransportAndSimulatorGuards_ValidateBindDisposeOsDefaultBuffersNegativeAdvanceAndDuplicateBind()
   {
      // 1. UdpSocketDatagramTransport guards: Receive before Bind, double Bind, Receive after DisposeAsync
      var udp = new UdpSocketDatagramTransport();
      var buf = new byte[64];
      var sa = new SocketAddress(AddressFamily.InterNetwork);

      await Assert.That(async () => { await udp.ReceiveFromAsync(buf, sa, CancellationToken.None); })
         .Throws<ObjectDisposedException>();

      udp.Bind(new IPEndPoint(IPAddress.Loopback, 0), new DatagramOptions());
      await Assert.That(udp.LocalEndPoint).IsNotNull();

      await Assert.That(() => udp.Bind(new IPEndPoint(IPAddress.Loopback, 0), new DatagramOptions()))
         .Throws<InvalidOperationException>();

      await udp.DisposeAsync();
      await Assert.That(async () => { await udp.ReceiveFromAsync(buf, sa, CancellationToken.None); })
         .Throws<ObjectDisposedException>();

      // 2. Nullable OS-default socket buffer sizes work over real loopback UDP sockets
      DatagramOptions MakeOsDefaultBufferOpts() => new DatagramOptions
      {
         DispatchMode = DatagramEventDispatchMode.Async,
         ManualTick = false,
         TickInterval = TimeSpan.FromMilliseconds(10),
         SocketSendBufferSize = null,
         SocketReceiveBufferSize = null,
         Security = new DatagramSecurityOptions { Mode = DatagramSecurityMode.Aead }
      }.AddChannel(0, DatagramDeliveryMode.ReliableOrdered);

      await using var server = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), MakeOsDefaultBufferOpts());
      var msgTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
      server.Events.MessageReceived = (_, _, _, payload, _) =>
      {
         msgTcs.TrySetResult(Encoding.UTF8.GetString(payload.Span));
         return ValueTask.CompletedTask;
      };
      server.Start();

      await using var client = new DatagramHost(new IPEndPoint(IPAddress.Loopback, 0), MakeOsDefaultBufferOpts());
      client.Start();

      var peer = await client.ConnectAsync(server.LocalEndPoint!).WaitAsync(TimeSpan.FromSeconds(3));
      peer.TrySend(0, "os-default-bufs-ok"u8);
      await Assert.That(await msgTcs.Task.WaitAsync(TimeSpan.FromSeconds(3))).IsEqualTo("os-default-bufs-ok");

      // 3. SimulatedTimeProvider rejects negative Advance(-1ms)
      var simTime = new SimulatedTimeProvider();
      await Assert.That(() => simTime.Advance(TimeSpan.FromMilliseconds(-1)))
         .Throws<ArgumentOutOfRangeException>();

      // 4. SimulatedNetworkHub rejects duplicate explicit endpoint bind
      var hub = new SimulatedNetworkHub(seed: 9509);
      var duplicateEp = new IPEndPoint(IPAddress.Loopback, 11499);
      await using var t1 = hub.CreateTransport();
      await using var t2 = hub.CreateTransport();
      t1.Bind(duplicateEp, new DatagramOptions());
      await Assert.That(() => t2.Bind(duplicateEp, new DatagramOptions()))
         .Throws<InvalidOperationException>();
   }
}
