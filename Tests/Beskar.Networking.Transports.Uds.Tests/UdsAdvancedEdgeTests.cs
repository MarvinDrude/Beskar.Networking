using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using Beskar.Networking.Transports.Common.Sockets;

namespace Beskar.Networking.Transports.Uds.Tests;

[NotInParallel]
public class UdsAdvancedEdgeTests
{
   private static readonly FieldInfo SessionConnectionField =
      typeof(UdsNetworkSession).GetField("_connection", BindingFlags.NonPublic | BindingFlags.Instance)!;

   private static string GetTempSocketPath()
   {
      return Path.Combine(Path.GetTempPath(), $"u-{Guid.NewGuid():N}.sock");
   }

   private static void TryDeleteFile(string path)
   {
      try
      {
         if (File.Exists(path))
         {
            File.Delete(path);
         }
      }
      catch
      {
         // Best-effort cleanup
      }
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

   private static async Task WaitForCancellationAsync(CancellationToken token, TimeSpan timeout)
   {
      if (token.IsCancellationRequested)
      {
         return;
      }

      var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      using var reg = token.Register(() => tcs.TrySetResult());
      using var timeoutCts = new CancellationTokenSource(timeout);
      await tcs.Task.WaitAsync(timeoutCts.Token);
   }

   [Test]
   public async Task Uds_StaleSocketFileOnDisk_CleanedUpOnBindAndDeletedOnUnbind()
   {
      var socketPath = GetTempSocketPath();
      var endPoint = new UnixDomainSocketEndPoint(socketPath);
      var options = new UdsTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      try
      {
         // Create a stale dummy file at the socket path
         await File.WriteAllTextAsync(socketPath, "stale-socket-placeholder", cts.Token);
         await Assert.That(File.Exists(socketPath)).IsTrue();

         await using var listener = new UdsNetworkListener(endPoint, options);
         await using var client = new UdsNetworkClient(options);

         var bindResult = await listener.BindAsync(cts.Token);
         await Assert.That(bindResult.Failed).IsFalse();
         await Assert.That(listener.IsBound).IsTrue();

         var connectResult = await client.ConnectAsync(endPoint, cts.Token);
         await Assert.That(connectResult.Failed).IsFalse();
         var acceptResult = await listener.AcceptSessionAsync(cts.Token);
         await Assert.That(acceptResult.Failed).IsFalse();

         await using var clientSession = connectResult.Success!;
         await using var serverSession = acceptResult.Success!;

         var cStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
         var sStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

         var payload = "StaleSocketReplaced"u8.ToArray();
         await cStream.Transport.Output.WriteAsync(payload, cts.Token);
         await cStream.Transport.Output.FlushAsync(cts.Token);

         var rx = await ReadExactAsync(sStream.Transport.Input, payload.Length, cts.Token);
         await Assert.That(rx).IsEquivalentTo(payload);

         await listener.UnbindAsync(cts.Token);
         await Assert.That(File.Exists(socketPath)).IsFalse();
      }
      finally
      {
         TryDeleteFile(socketPath);
      }
   }

   [Test]
   public async Task Uds_InvalidEndPointAndNonExistentPath_ReturnFailed()
   {
      var options = new UdsTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
      var ipEndPoint = new IPEndPoint(IPAddress.Loopback, 12345);

      await using var listener = new UdsNetworkListener(ipEndPoint, options);
      var bindRes = await listener.BindAsync(cts.Token);
      await Assert.That(bindRes.Failed).IsTrue();
      await Assert.That(listener.IsBound).IsFalse();

      await using var client = new UdsNetworkClient(options);
      var invalidConnect = await client.ConnectAsync(ipEndPoint, cts.Token);
      await Assert.That(invalidConnect.Failed).IsTrue();
      await Assert.That(client.IsConnected).IsFalse();

      var missingPath = GetTempSocketPath();
      var missingConnect = await client.ConnectAsync(new UnixDomainSocketEndPoint(missingPath), cts.Token);
      await Assert.That(missingConnect.Failed).IsTrue();
      await Assert.That(client.IsConnected).IsFalse();
   }

   [Test]
   public async Task Uds_RemoteAbruptDisconnect_CancelsClientTokenAndReusesSocketConnectionPool()
   {
      var socketPath = GetTempSocketPath();
      var endPoint = new UnixDomainSocketEndPoint(socketPath);
      var options = new UdsTransportOptions();
      options.SocketOptions.IoQueueCount = 1;
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      try
      {
         await using var listener = new UdsNetworkListener(endPoint, options);
         await using var client = new UdsNetworkClient(options);

         await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

         // Connection 1
         var conn1 = await client.ConnectAsync(endPoint, cts.Token);
         await Assert.That(conn1.Failed).IsFalse();
         var accept1 = await listener.AcceptSessionAsync(cts.Token);
         await Assert.That(accept1.Failed).IsFalse();

         var clientSession1 = conn1.Success!;
         var serverSession1 = accept1.Success!;

         var serverConn1 = SessionConnectionField.GetValue(serverSession1);
         var clientConn1 = SessionConnectionField.GetValue(clientSession1);
         await Assert.That(serverConn1).IsTypeOf<SocketConnection>();
         await Assert.That(clientConn1).IsTypeOf<SocketConnection>();

         var closedToken1 = clientSession1.SessionClosedToken;
         await Assert.That(closedToken1.IsCancellationRequested).IsFalse();

         // Remote server abruptly disposes its session
         await serverSession1.DisposeAsync();
         await WaitForCancellationAsync(closedToken1, TimeSpan.FromSeconds(5));
         await Assert.That(closedToken1.IsCancellationRequested).IsTrue();
         await Assert.That(client.IsConnected).IsFalse();

         // Return client's SocketConnection to pool
         await clientSession1.DisposeAsync();

         // Connection 2: pooled SocketConnections are reused on both sides
         var conn2 = await client.ConnectAsync(endPoint, cts.Token);
         await Assert.That(conn2.Failed).IsFalse();
         var accept2 = await listener.AcceptSessionAsync(cts.Token);
         await Assert.That(accept2.Failed).IsFalse();

         await using var clientSession2 = conn2.Success!;
         await using var serverSession2 = accept2.Success!;

         var serverConn2 = SessionConnectionField.GetValue(serverSession2);
         var clientConn2 = SessionConnectionField.GetValue(clientSession2);

         await Assert.That(ReferenceEquals(serverConn1, serverConn2)).IsTrue();
         await Assert.That(ReferenceEquals(clientConn1, clientConn2)).IsTrue();

         var cStream2 = (await clientSession2.OpenStreamAsync(ct: cts.Token)).Success!;
         var sStream2 = (await serverSession2.AcceptStreamAsync(cts.Token)).Success!;

         var msg = "UdsPooledReconnect"u8.ToArray();
         await cStream2.Transport.Output.WriteAsync(msg, cts.Token);
         await cStream2.Transport.Output.FlushAsync(cts.Token);

         var rx = await ReadExactAsync(sStream2.Transport.Input, msg.Length, cts.Token);
         await Assert.That(rx).IsEquivalentTo(msg);
      }
      finally
      {
         TryDeleteFile(socketPath);
      }
   }

   [Test]
   public async Task Uds_DisposedSessionThrowsObjectDisposed_AndClientPropertiesLifecycle()
   {
      var socketPath = GetTempSocketPath();
      var endPoint = new UnixDomainSocketEndPoint(socketPath);
      var options = new UdsTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      try
      {
         await using var listener = new UdsNetworkListener(endPoint, options);
         await using var client = new UdsNetworkClient(options);

         await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

         // Initial client properties are null
         await Assert.That(client.Session).IsNull();
         await Assert.That(client.LocalAddress).IsNull();
         await Assert.That(client.RemoteAddress).IsNull();

         var connRes = await client.ConnectAsync(endPoint, cts.Token);
         await Assert.That(connRes.Failed).IsFalse();
         var acceptRes = await listener.AcceptSessionAsync(cts.Token);
         await Assert.That(acceptRes.Failed).IsFalse();

         var clientSession = connRes.Success!;
         var serverSession = acceptRes.Success!;

         await Assert.That(client.Session).IsEqualTo(clientSession);
         await Assert.That(client.LocalAddress).IsEqualTo(clientSession.LocalAddress);
         await Assert.That(client.RemoteAddress).IsEqualTo(clientSession.RemoteAddress);

         // ActiveStreams is empty before OpenStreamAsync/AcceptStreamAsync, then contains 1 stream
         await Assert.That(clientSession.ActiveStreams).IsEmpty();
         await Assert.That(serverSession.ActiveStreams).IsEmpty();

         var clientStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
         var serverStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

         await Assert.That(clientSession.ActiveStreams).Count().IsEqualTo(1);
         await Assert.That(clientSession.ActiveStreams).Contains(clientStream);
         await Assert.That(serverSession.ActiveStreams).Count().IsEqualTo(1);
         await Assert.That(serverSession.ActiveStreams).Contains(serverStream);

         // Disconnect clears client properties and disposes session
         await client.DisconnectAsync(cts.Token);
         await serverSession.DisposeAsync();

         await Assert.That(client.Session).IsNull();
         await Assert.That(client.LocalAddress).IsNull();
         await Assert.That(client.RemoteAddress).IsNull();
         await Assert.That(client.IsConnected).IsFalse();

         // Disposed sessions throw ObjectDisposedException
         await Assert.ThrowsAsync<ObjectDisposedException>(async () => await clientSession.AcceptStreamAsync(cts.Token));
         await Assert.ThrowsAsync<ObjectDisposedException>(async () => await clientSession.OpenStreamAsync(ct: cts.Token));
         await Assert.ThrowsAsync<ObjectDisposedException>(async () => await serverSession.AcceptStreamAsync(cts.Token));
         await Assert.ThrowsAsync<ObjectDisposedException>(async () => await serverSession.OpenStreamAsync(ct: cts.Token));
      }
      finally
      {
         TryDeleteFile(socketPath);
      }
   }

   [Test]
   public async Task Uds_ListenerLifecycle_PreBindPendingAcceptUnbindWithActiveClientAndMaxPendingConnections()
   {
      var socketPath = GetTempSocketPath();
      var endPoint = new UnixDomainSocketEndPoint(socketPath);
      var options = new UdsTransportOptions
      {
         MaxPendingConnections = 1
      };
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      try
      {
         await using var listener = new UdsNetworkListener(endPoint, options);

         // 1. AcceptSessionAsync before BindAsync fails
         var preBind = await listener.AcceptSessionAsync(cts.Token);
         await Assert.That(preBind.Failed).IsTrue();

         // 2. Pending AcceptSessionAsync unblocks with Failed on UnbindAsync
         await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
         var pendingAccept = listener.AcceptSessionAsync(cts.Token).AsTask();
         await Task.Delay(50, cts.Token);
         await Assert.That(pendingAccept.IsCompleted).IsFalse();

         await listener.UnbindAsync(cts.Token);
         var unblocked = await pendingAccept.WaitAsync(cts.Token);
         await Assert.That(unblocked.Failed).IsTrue();

         // 3. MaxPendingConnections = 1 backpressure & UnbindAsync with active client
         await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
         await using var client1 = new UdsNetworkClient(options);
         await using var client2 = new UdsNetworkClient(options);

         var c1 = await client1.ConnectAsync(endPoint, cts.Token);
         var c2 = await client2.ConnectAsync(endPoint, cts.Token);
         await Assert.That(c1.Failed).IsFalse();
         await Assert.That(c2.Failed).IsFalse();

         await Task.Delay(100, cts.Token);

         // Accept Client 1 unblocks Client 2
         var s1 = (await listener.AcceptSessionAsync(cts.Token)).Success!;
         var s2 = (await listener.AcceptSessionAsync(cts.Token)).Success!;

         // Unbind while clients are connected cleans up listener cleanly
         await listener.UnbindAsync(cts.Token);
         await Assert.That(listener.IsBound).IsFalse();
         await Assert.That(File.Exists(socketPath)).IsFalse();

         await s1.DisposeAsync();
         await s2.DisposeAsync();
      }
      finally
      {
         TryDeleteFile(socketPath);
      }
   }

   [Test]
   public async Task Uds_SameClientReconnect_64KbMultiGetSpan_AndCustomNullBufferOptions()
   {
      var socketPath = GetTempSocketPath();
      var endPoint = new UnixDomainSocketEndPoint(socketPath);
      var options = new UdsTransportOptions
      {
         SendBufferSize = null,
         ReceiveBufferSize = null,
         Backlog = 16
      };
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      try
      {
         await using var listener = new UdsNetworkListener(endPoint, options);
         await using var client = new UdsNetworkClient(options);

         await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

         // Same-client reconnect
         var conn1 = await client.ConnectAsync(endPoint, cts.Token);
         await Assert.That(conn1.Failed).IsFalse();
         var s1 = (await listener.AcceptSessionAsync(cts.Token)).Success!;
         var oldSession = conn1.Success!;
         var oldClosedToken = oldSession.SessionClosedToken;

         var conn2 = await client.ConnectAsync(endPoint, cts.Token);
         await Assert.That(conn2.Failed).IsFalse();
         await using var s2 = (await listener.AcceptSessionAsync(cts.Token)).Success!;
         var newSession = conn2.Success!;

         await Assert.That(oldClosedToken.IsCancellationRequested).IsTrue();
         await Assert.That(newSession.Id).IsNotEqualTo(oldSession.Id);
         await Assert.That(client.Stats.ConnectionsEstablished).IsEqualTo(2);
         await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(1);
         await s1.DisposeAsync();

         // 64KB + multi-GetSpan before single FlushAsync
         var cStream = (await newSession.OpenStreamAsync(ct: cts.Token)).Success!;
         var sStream = (await s2.AcceptStreamAsync(cts.Token)).Success!;

         const int part1Size = 16384;
         const int part2Size = 49152;
         const int totalSize = part1Size + part2Size; // 65536 bytes

         var payload = new byte[totalSize];
         Random.Shared.NextBytes(payload);

         var readTask = ReadExactAsync(sStream.Transport.Input, totalSize, cts.Token);

         var span1 = cStream.Transport.Output.GetSpan(part1Size);
         payload.AsSpan(0, part1Size).CopyTo(span1);
         cStream.Transport.Output.Advance(part1Size);

         var span2 = cStream.Transport.Output.GetSpan(part2Size);
         payload.AsSpan(part1Size, part2Size).CopyTo(span2);
         cStream.Transport.Output.Advance(part2Size);

         await cStream.Transport.Output.FlushAsync(cts.Token);

         var received = await readTask;
         await Assert.That(received).IsEquivalentTo(payload);

         await listener.UnbindAsync(cts.Token);
      }
      finally
      {
         TryDeleteFile(socketPath);
      }

      // Also verify explicit custom non-null SendBufferSize / ReceiveBufferSize / Backlog
      var customSocketPath = GetTempSocketPath();
      var customEndPoint = new UnixDomainSocketEndPoint(customSocketPath);
      var customOptions = new UdsTransportOptions
      {
         SendBufferSize = 65536,
         ReceiveBufferSize = 65536,
         Backlog = 32
      };

      try
      {
         await using var customListener = new UdsNetworkListener(customEndPoint, customOptions);
         await using var customClient = new UdsNetworkClient(customOptions);

         await Assert.That((await customListener.BindAsync(cts.Token)).Failed).IsFalse();
         await using var cSession = (await customClient.ConnectAsync(customEndPoint, cts.Token)).Success!;
         await using var sSession = (await customListener.AcceptSessionAsync(cts.Token)).Success!;

         var cStream = (await cSession.OpenStreamAsync(ct: cts.Token)).Success!;
         var sStream = (await sSession.AcceptStreamAsync(cts.Token)).Success!;

         var msg = "CustomBufferUds"u8.ToArray();
         await cStream.Transport.Output.WriteAsync(msg, cts.Token);
         await cStream.Transport.Output.FlushAsync(cts.Token);

         var rx = await ReadExactAsync(sStream.Transport.Input, msg.Length, cts.Token);
         await Assert.That(rx).IsEquivalentTo(msg);
      }
      finally
      {
         TryDeleteFile(customSocketPath);
      }
   }
}
