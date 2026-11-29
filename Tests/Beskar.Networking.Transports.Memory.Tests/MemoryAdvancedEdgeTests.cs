using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using Beskar.Networking.Abstractions.Enums;
using Beskar.Networking.Abstractions.Interfaces;
using Beskar.Networking.Transports.Memory.Extensions;

namespace Beskar.Networking.Transports.Memory.Tests;

[NotInParallel]
public class MemoryAdvancedEdgeTests
{
   private sealed class TestServerBuilder : IServerBuilder<TestServerBuilder>
   {
      public INetworkListener? Listener { get; private set; }

      public TestServerBuilder Use(INetworkListener listener)
      {
         Listener = listener;
         return this;
      }
   }

   private sealed class TestClientFactory : IClientFactory<INetworkClient>
   {
      public static INetworkClient Create(INetworkClient client) => client;
   }

   private static async Task<byte[]> ReadExactAsync(PipeReader reader, int expectedLength, CancellationToken ct)
   {
      var received = new byte[expectedLength];
      var totalRead = 0;

      while (totalRead < expectedLength)
      {
         var result = await reader.ReadAsync(ct);
         var buffer = result.Buffer;
         var toCopy = (int)Math.Min(expectedLength - totalRead, buffer.Length);

         if (toCopy > 0)
         {
            buffer.Slice(0, toCopy).CopyTo(received.AsSpan(totalRead));
            totalRead += toCopy;
            reader.AdvanceTo(buffer.GetPosition(toCopy));
         }
         else
         {
            reader.AdvanceTo(buffer.End);
         }

         if (result.IsCompleted && totalRead < expectedLength)
         {
            throw new EndOfStreamException($"Expected {expectedLength} bytes, got {totalRead}.");
         }
      }

      return received;
   }

   [Test]
   public async Task MemoryEndPoint_ValidationCaseInsensitiveEqualityAndRegistryRouting_AndNonMemoryEndPointRejected()
   {
      // Validation: null / empty / whitespace throws ArgumentException
      await Assert.That(() => new MemoryEndPoint(null!)).Throws<ArgumentException>();
      await Assert.That(() => new MemoryEndPoint("")).Throws<ArgumentException>();
      await Assert.That(() => new MemoryEndPoint("   ")).Throws<ArgumentException>();

      // Formatting & case-insensitive Equals / GetHashCode
      var suffix = Guid.NewGuid().ToString("N");
      var mixedEp = new MemoryEndPoint($"MyChan-{suffix}");
      var lowerEp = new MemoryEndPoint($"mychan-{suffix}");
      var upperEp = new MemoryEndPoint($"MYCHAN-{suffix}");
      var otherEp = new MemoryEndPoint($"other-{suffix}");

      await Assert.That(mixedEp.ToString()).IsEqualTo($"in-memory://MyChan-{suffix}");
      await Assert.That(mixedEp.Equals(lowerEp)).IsTrue();
      await Assert.That(mixedEp.Equals(upperEp)).IsTrue();
      await Assert.That(mixedEp.GetHashCode()).IsEqualTo(lowerEp.GetHashCode());
      await Assert.That(mixedEp.GetHashCode()).IsEqualTo(upperEp.GetHashCode());
      await Assert.That(mixedEp.Equals(otherEp)).IsFalse();
      object? nullEndpoint = null;
      await Assert.That(mixedEp.Equals(nullEndpoint)).IsFalse();
      await Assert.That(mixedEp.Equals("not-an-endpoint")).IsFalse();

      // Case-insensitive registry routing
      var options = new MemoryTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

      await using var listener1 = new MemoryNetworkListener(mixedEp, options);
      await using var listener2 = new MemoryNetworkListener(lowerEp, options);
      await using var client = new MemoryNetworkClient(options);

      await Assert.That((await listener1.BindAsync(cts.Token)).Failed).IsFalse();

      // Binding same channel with different casing is blocked
      var duplicateBind = await listener2.BindAsync(cts.Token);
      await Assert.That(duplicateBind.Failed).IsTrue();

      // Client connecting with uppercase casing succeeds
      var connectRes = await client.ConnectAsync(upperEp, cts.Token);
      await Assert.That(connectRes.Failed).IsFalse();
      await using var serverSession = (await listener1.AcceptSessionAsync(cts.Token)).Success!;
      await using var clientSession = connectRes.Success!;

      var cStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
      var sStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;
      var msg = "CaseInsensitiveRoute"u8.ToArray();
      await cStream.Transport.Output.WriteAsync(msg, cts.Token);
      await cStream.Transport.Output.FlushAsync(cts.Token);
      var rx = await ReadExactAsync(sStream.Transport.Input, msg.Length, cts.Token);
      await Assert.That(rx).IsEquivalentTo(msg);

      // Non-MemoryEndPoint rejected by MemoryNetworkClient
      var nonMemRes = await client.ConnectAsync(new IPEndPoint(IPAddress.Loopback, 1234), cts.Token);
      await Assert.That(nonMemRes.Failed).IsTrue();
   }

   [Test]
   public async Task Memory_MultipleConcurrentClients_IsolatedWithoutDataLeakage()
   {
      var options = new MemoryTransportOptions();
      var endPoint = new MemoryEndPoint($"multi-client-{Guid.NewGuid():N}");
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new MemoryNetworkListener(endPoint, options);
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      const int clientCount = 5;
      var clients = new MemoryNetworkClient[clientCount];
      var clientSessions = new INetworkSession[clientCount];
      var serverSessions = new INetworkSession[clientCount];

      try
      {
         for (var i = 0; i < clientCount; i++)
         {
            clients[i] = new MemoryNetworkClient(options);
            var conn = await clients[i].ConnectAsync(endPoint, cts.Token);
            await Assert.That(conn.Failed).IsFalse();
            clientSessions[i] = conn.Success!;

            var acc = await listener.AcceptSessionAsync(cts.Token);
            await Assert.That(acc.Failed).IsFalse();
            serverSessions[i] = acc.Success!;
         }

         // All client LocalAddresses must be distinct
         var uniqueAddresses = clientSessions.Select(s => s.LocalAddress.ToString()).Distinct().Count();
         await Assert.That(uniqueAddresses).IsEqualTo(clientCount);

         // Exchange distinct payloads concurrently across all 5 client-server pairs
         var tasks = Enumerable.Range(0, clientCount).Select(async idx =>
         {
            var cSession = clientSessions[idx];
            var sSession = serverSessions.First(s => s.RemoteAddress.Equals(cSession.LocalAddress));

            var cStream = (await cSession.OpenStreamAsync(ct: cts.Token)).Success!;
            var sStream = (await sSession.AcceptStreamAsync(cts.Token)).Success!;

            var c2s = new byte[1024];
            Array.Fill(c2s, (byte)(idx + 10));
            var s2c = new byte[1024];
            Array.Fill(s2c, (byte)(idx + 100));

            await cStream.Transport.Output.WriteAsync(c2s, cts.Token);
            await cStream.Transport.Output.FlushAsync(cts.Token);
            var rxAtServer = await ReadExactAsync(sStream.Transport.Input, c2s.Length, cts.Token);
            await Assert.That(rxAtServer).IsEquivalentTo(c2s);

            await sStream.Transport.Output.WriteAsync(s2c, cts.Token);
            await sStream.Transport.Output.FlushAsync(cts.Token);
            var rxAtClient = await ReadExactAsync(cStream.Transport.Input, s2c.Length, cts.Token);
            await Assert.That(rxAtClient).IsEquivalentTo(s2c);
         }).ToArray();

         await Task.WhenAll(tasks);
      }
      finally
      {
         foreach (var s in serverSessions)
         {
            if (s is not null) await s.DisposeAsync();
         }

         foreach (var c in clients)
         {
            if (c is not null) await c.DisposeAsync();
         }
      }
   }

   [Test]
   public async Task Memory_Large128KbPayloadExceedingDefaultPipePauseThreshold_ConcurrentBackpressureIntegrity()
   {
      var options = new MemoryTransportOptions();
      var endPoint = new MemoryEndPoint($"large-128k-{Guid.NewGuid():N}");
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new MemoryNetworkListener(endPoint, options);
      await using var client = new MemoryNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      await using var clientSession = (await client.ConnectAsync(endPoint, cts.Token)).Success!;
      await using var serverSession = (await listener.AcceptSessionAsync(cts.Token)).Success!;

      var cStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
      var sStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

      // 128KB exceeds default Pipe pauseWriterThreshold (64KB) -> requires concurrent reader & writer
      const int payloadSize = 128 * 1024;
      var c2sPayload = new byte[payloadSize];
      var s2cPayload = new byte[payloadSize];
      Random.Shared.NextBytes(c2sPayload);
      Random.Shared.NextBytes(s2cPayload);

      // Client -> Server 128KB
      var serverReadTask = ReadExactAsync(sStream.Transport.Input, payloadSize, cts.Token);
      var clientWriteTask = Task.Run(async () =>
      {
         const int chunk = 16384;
         for (var offset = 0; offset < payloadSize; offset += chunk)
         {
            await cStream.Transport.Output.WriteAsync(c2sPayload.AsMemory(offset, chunk), cts.Token);
            await cStream.Transport.Output.FlushAsync(cts.Token);
         }
      }, cts.Token);

      await Task.WhenAll(clientWriteTask, serverReadTask);
      await Assert.That(await serverReadTask).IsEquivalentTo(c2sPayload);

      // Server -> Client 128KB
      var clientReadTask = ReadExactAsync(cStream.Transport.Input, payloadSize, cts.Token);
      var serverWriteTask = Task.Run(async () =>
      {
         const int chunk = 16384;
         for (var offset = 0; offset < payloadSize; offset += chunk)
         {
            await sStream.Transport.Output.WriteAsync(s2cPayload.AsMemory(offset, chunk), cts.Token);
            await sStream.Transport.Output.FlushAsync(cts.Token);
         }
      }, cts.Token);

      await Task.WhenAll(serverWriteTask, clientReadTask);
      await Assert.That(await clientReadTask).IsEquivalentTo(s2cPayload);
   }

   [Test]
   public async Task Memory_MaxPendingConnectionsOne_BackpressureCancellationUnblockAndUnbindCascade()
   {
      var options = new MemoryTransportOptions { MaxPendingConnections = 1 };
      var endPoint = new MemoryEndPoint($"bounded-{Guid.NewGuid():N}");
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new MemoryNetworkListener(endPoint, options);
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      // 1. Client 1 fills capacity-1 channel; Client 2 times out cleanly; Client 3 unblocks when Client 1 is accepted
      await using var client1 = new MemoryNetworkClient(options);
      await using var client2 = new MemoryNetworkClient(options);
      await using var client3 = new MemoryNetworkClient(options);

      var conn1 = await client1.ConnectAsync(endPoint, cts.Token);
      await Assert.That(conn1.Failed).IsFalse();

      // Client 2 blocked on full channel -> cancels cleanly with short timeout
      using (var shortCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100)))
      {
         var conn2 = await client2.ConnectAsync(endPoint, shortCts.Token);
         await Assert.That(conn2.Failed).IsTrue();
         await Assert.That(client2.IsConnected).IsFalse();
      }

      // Client 3 blocks on full channel until Client 1 is accepted
      var conn3Task = client3.ConnectAsync(endPoint, cts.Token).AsTask();
      await Task.Delay(50, cts.Token);
      await Assert.That(conn3Task.IsCompleted).IsFalse();

      var server1 = (await listener.AcceptSessionAsync(cts.Token)).Success!;
      var conn3 = await conn3Task.WaitAsync(cts.Token);
      await Assert.That(conn3.Failed).IsFalse();
      var server3 = (await listener.AcceptSessionAsync(cts.Token)).Success!;

      await server1.DisposeAsync();
      await server3.DisposeAsync();

      // 2. UnbindAsync drains queued unaccepted session and cascades close to Client's SessionClosedToken
      await using var queuedClient = new MemoryNetworkClient(options);
      var queuedConn = await queuedClient.ConnectAsync(endPoint, cts.Token);
      await Assert.That(queuedConn.Failed).IsFalse();
      var queuedClientSession = queuedConn.Success!;
      var queuedClosedToken = queuedClientSession.SessionClosedToken;
      await Assert.That(queuedClosedToken.IsCancellationRequested).IsFalse();

      // Do NOT accept; immediately UnbindAsync -> drains queued server session -> cascades dispose to client session
      await listener.UnbindAsync(cts.Token);

      await Assert.That(queuedClosedToken.IsCancellationRequested).IsTrue();
      await Assert.That(queuedClient.IsConnected).IsFalse();
   }

   [Test]
   public async Task Memory_ListenerAndSessionLifecycle_DoubleBindPreBindUnbindServerDisposeCascadeAndObjectDisposed()
   {
      var options = new MemoryTransportOptions();
      var endPoint = new MemoryEndPoint($"lifecycle-{Guid.NewGuid():N}");
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new MemoryNetworkListener(endPoint, options);

      // 1. AcceptSessionAsync before BindAsync returns Failed
      var preBind = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(preBind.Failed).IsTrue();

      // 2. Double BindAsync on same listener returns Failed
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
      var doubleBind = await listener.BindAsync(cts.Token);
      await Assert.That(doubleBind.Failed).IsTrue();

      // 3. Pending AcceptSessionAsync unblocks with Failed on UnbindAsync
      var pendingAccept = listener.AcceptSessionAsync(cts.Token).AsTask();
      await Task.Delay(50, cts.Token);
      await Assert.That(pendingAccept.IsCompleted).IsFalse();

      await listener.UnbindAsync(cts.Token);
      var unblocked = await pendingAccept.WaitAsync(cts.Token);
      await Assert.That(unblocked.Failed).IsTrue();

      // 4. Re-bind: disposing SERVER session cascades to client (IsConnected == false, token cancelled)
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
      await using var client = new MemoryNetworkClient(options);

      var clientSession = (await client.ConnectAsync(endPoint, cts.Token)).Success!;
      var serverSession = (await listener.AcceptSessionAsync(cts.Token)).Success!;

      var clientClosedToken = clientSession.SessionClosedToken;
      await Assert.That(clientClosedToken.IsCancellationRequested).IsFalse();
      await Assert.That(client.IsConnected).IsTrue();

      await serverSession.DisposeAsync();

      await Assert.That(clientClosedToken.IsCancellationRequested).IsTrue();
      await Assert.That(client.IsConnected).IsFalse();

      // 5. Disposed MemoryNetworkSession throws ObjectDisposedException
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await clientSession.OpenStreamAsync(ct: cts.Token));
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await clientSession.AcceptStreamAsync(cts.Token));
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await serverSession.OpenStreamAsync(ct: cts.Token));
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await serverSession.AcceptStreamAsync(cts.Token));

      // 6. DisconnectAsync clears Session / LocalAddress / RemoteAddress
      await client.DisconnectAsync(cts.Token);
      await Assert.That(client.Session).IsNull();
      await Assert.That(client.LocalAddress).IsNull();
      await Assert.That(client.RemoteAddress).IsNull();
   }

   [Test]
   public async Task Memory_SameClientReconnect_PropertiesLifecycle_AndBuilderExtensions()
   {
      var options = new MemoryTransportOptions();
      var endPoint = new MemoryEndPoint($"reconnect-{Guid.NewGuid():N}");
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new MemoryNetworkListener(endPoint, options);
      await using var client = new MemoryNetworkClient(options);
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      // Initial properties null
      await Assert.That(client.Session).IsNull();
      await Assert.That(client.LocalAddress).IsNull();
      await Assert.That(client.RemoteAddress).IsNull();

      // Connect 1
      var conn1 = await client.ConnectAsync(endPoint, cts.Token);
      await Assert.That(conn1.Failed).IsFalse();
      var server1 = (await listener.AcceptSessionAsync(cts.Token)).Success!;
      var oldSession = conn1.Success!;

      await Assert.That(client.Session).IsEqualTo(oldSession);
      await Assert.That(client.LocalAddress).IsEqualTo(oldSession.LocalAddress);
      await Assert.That(client.RemoteAddress).IsEqualTo(oldSession.RemoteAddress);
      await Assert.That(oldSession.ActiveStreams).IsEmpty();

      var oldStream = (await oldSession.OpenStreamAsync(ct: cts.Token)).Success!;
      await Assert.That(oldSession.ActiveStreams).Count().IsEqualTo(1);
      await Assert.That(oldSession.ActiveStreams).Contains(oldStream);

      var oldClientClosed = oldSession.SessionClosedToken;
      var oldServerClosed = server1.SessionClosedToken;

      // Connect 2 on same client: disposes first session & cascades to server1
      var conn2 = await client.ConnectAsync(endPoint, cts.Token);
      await Assert.That(conn2.Failed).IsFalse();
      await using var server2 = (await listener.AcceptSessionAsync(cts.Token)).Success!;
      var newSession = conn2.Success!;

      await Assert.That(oldClientClosed.IsCancellationRequested).IsTrue();
      await Assert.That(oldServerClosed.IsCancellationRequested).IsTrue();
      await Assert.That(newSession.Id).IsNotEqualTo(oldSession.Id);
      await Assert.That(client.Session).IsEqualTo(newSession);
      await Assert.That(client.IsConnected).IsTrue();
      await Assert.That(client.Stats.ConnectionsEstablished).IsEqualTo(2);
      await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(1);

      await client.DisconnectAsync(cts.Token);
      await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(2);
      await Assert.That(client.Session).IsNull();
      await Assert.That(client.LocalAddress).IsNull();
      await Assert.That(client.RemoteAddress).IsNull();

      // Extensions: UseMemory(string), UseMemory(MemoryEndPoint), and IClientFactory.UseMemory()
      var strAddr = $"ext-str-{Guid.NewGuid():N}";
      var builder1 = new TestServerBuilder().UseMemory(strAddr);
      await Assert.That(builder1.Listener).IsNotNull();
      await Assert.That(builder1.Listener!.Transport).IsEqualTo(TransportKind.Memory);
      await Assert.That(builder1.Listener.LocalAddress).IsEqualTo(new MemoryEndPoint(strAddr));

      var epAddr = new MemoryEndPoint($"ext-ep-{Guid.NewGuid():N}");
      var builder2 = new TestServerBuilder().UseMemory(epAddr, new MemoryTransportOptions { MaxPendingConnections = 4 });
      await Assert.That(builder2.Listener).IsNotNull();
      await Assert.That(builder2.Listener!.Transport).IsEqualTo(TransportKind.Memory);
      await Assert.That(builder2.Listener.LocalAddress).IsEqualTo(epAddr);

      var extClient = TestClientFactory.UseMemory<TestClientFactory, INetworkClient>();
      await Assert.That(extClient).IsNotNull();
      await Assert.That(extClient.Transport).IsEqualTo(TransportKind.Memory);

      // Exercise extension-created listener & client end-to-end
      await using var extListener = builder2.Listener;
      await using var disposableExtClient = extClient;
      await Assert.That((await extListener.BindAsync(cts.Token)).Failed).IsFalse();
      await using var extCSession = (await disposableExtClient.ConnectAsync(epAddr, cts.Token)).Success!;
      await using var extSSession = (await extListener.AcceptSessionAsync(cts.Token)).Success!;

      var extCStream = (await extCSession.OpenStreamAsync(ct: cts.Token)).Success!;
      var extSStream = (await extSSession.AcceptStreamAsync(cts.Token)).Success!;
      var ping = "ExtMemoryPing"u8.ToArray();
      await extCStream.Transport.Output.WriteAsync(ping, cts.Token);
      await extCStream.Transport.Output.FlushAsync(cts.Token);
      var extRx = await ReadExactAsync(extSStream.Transport.Input, ping.Length, cts.Token);
      await Assert.That(extRx).IsEquivalentTo(ping);
   }
}
