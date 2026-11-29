using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Reflection;
using Beskar.Networking.Transports.Common.Streams;

namespace Beskar.Networking.Transports.NamedPipes.Tests;

[NotInParallel]
public class NamedPipeAdvancedEdgeTests
{
   private static readonly FieldInfo SessionConnectionField =
      typeof(NamedPipeNetworkSession).GetField("_connection", BindingFlags.NonPublic | BindingFlags.Instance)!;

   private static string GetUniquePipeName() => $"beskar-edge-pipe-{Guid.NewGuid():N}";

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
   public async Task NamedPipeEndPoint_ValidationFormattingPrefixStripping_AndNonNamedPipeEndPointRejected()
   {
      // Null / empty / whitespace pipeName & serverName throw ArgumentException
      await Assert.That(() => new NamedPipeEndPoint(null!)).Throws<ArgumentException>();
      await Assert.That(() => new NamedPipeEndPoint("")).Throws<ArgumentException>();
      await Assert.That(() => new NamedPipeEndPoint("   ")).Throws<ArgumentException>();
      await Assert.That(() => new NamedPipeEndPoint("valid-pipe", null!)).Throws<ArgumentException>();
      await Assert.That(() => new NamedPipeEndPoint("valid-pipe", "")).Throws<ArgumentException>();
      await Assert.That(() => new NamedPipeEndPoint("valid-pipe", "   ")).Throws<ArgumentException>();

      // Formatting & case-insensitive prefix stripping
      var defaultEp = new NamedPipeEndPoint("alpha-pipe");
      await Assert.That(defaultEp.PipeName).IsEqualTo("alpha-pipe");
      await Assert.That(defaultEp.ServerName).IsEqualTo(".");
      await Assert.That(defaultEp.ToString()).IsEqualTo(@"\\.\pipe\alpha-pipe");

      var customHostEp = new NamedPipeEndPoint("beta-pipe", "my-server");
      await Assert.That(customHostEp.ToString()).IsEqualTo(@"\\my-server\pipe\beta-pipe");

      var upperLocalhost = new NamedPipeEndPoint(@"\\LOCALHOST\PIPE\CaseInsensitivePipe");
      await Assert.That(upperLocalhost.PipeName).IsEqualTo("CaseInsensitivePipe");
      await Assert.That(upperLocalhost.ToString()).IsEqualTo(@"\\.\pipe\CaseInsensitivePipe");

      var upperDot = new NamedPipeEndPoint(@"\\.\PIPE\DotPipe");
      await Assert.That(upperDot.PipeName).IsEqualTo("DotPipe");

      // Non-NamedPipeEndPoint rejected by both listener and client
      var ipEp = new IPEndPoint(IPAddress.Loopback, 9999);
      var options = new NamedPipeTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

      await using var listener = new NamedPipeNetworkListener(ipEp, options);
      var bindRes = await listener.BindAsync(cts.Token);
      await Assert.That(bindRes.Failed).IsTrue();
      await Assert.That(listener.IsBound).IsFalse();

      await using var client = new NamedPipeNetworkClient(options);
      var connRes = await client.ConnectAsync(ipEp, cts.Token);
      await Assert.That(connRes.Failed).IsTrue();
      await Assert.That(client.IsConnected).IsFalse();
   }

   [Test]
   public async Task NamedPipeClient_ConnectTimeoutWhenNoServerExists_ReturnsFailedPromptly()
   {
      var missingPipe = new NamedPipeEndPoint(GetUniquePipeName());
      var options = new NamedPipeTransportOptions();

      await using var client = new NamedPipeNetworkClient(options);
      using var timeoutCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(150));

      var sw = Stopwatch.StartNew();
      var connectResult = await client.ConnectAsync(missingPipe, timeoutCts.Token);
      sw.Stop();

      await Assert.That(connectResult.Failed).IsTrue();
      await Assert.That(client.IsConnected).IsFalse();
      await Assert.That(client.Session).IsNull();
      await Assert.That(sw.Elapsed).IsLessThan(TimeSpan.FromSeconds(3));
   }

   [Test]
   public async Task NamedPipe_RemoteAbruptDisconnect_CancelsClientTokenAndReusesStreamConnectionPool()
   {
      var endPoint = new NamedPipeEndPoint(GetUniquePipeName());
      var options = new NamedPipeTransportOptions();
      options.StreamOptions.IoQueueCount = 1;
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new NamedPipeNetworkListener(endPoint, options);
      await using var client = new NamedPipeNetworkClient(options);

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
      await Assert.That(serverConn1).IsTypeOf<StreamConnection>();
      await Assert.That(clientConn1).IsTypeOf<StreamConnection>();

      var closedToken1 = clientSession1.SessionClosedToken;
      await Assert.That(closedToken1.IsCancellationRequested).IsFalse();

      // Remote server disposes session -> cancels client SessionClosedToken
      await serverSession1.DisposeAsync();
      await WaitForCancellationAsync(closedToken1, TimeSpan.FromSeconds(5));
      await Assert.That(closedToken1.IsCancellationRequested).IsTrue();
      await Assert.That(client.IsConnected).IsFalse();

      // Dispose client session to return its StreamConnection to the pool
      await clientSession1.DisposeAsync();

      // Connection 2: pooled StreamConnection instances reused on both sides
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

      var payload = "NamedPipePooledReuse"u8.ToArray();
      await cStream2.Transport.Output.WriteAsync(payload, cts.Token);
      await cStream2.Transport.Output.FlushAsync(cts.Token);

      var rx = await ReadExactAsync(sStream2.Transport.Input, payload.Length, cts.Token);
      await Assert.That(rx).IsEquivalentTo(payload);
   }

   [Test]
   public async Task NamedPipe_DisposedSessionThrowsObjectDisposed_AndClientPropertiesLifecycle()
   {
      var endPoint = new NamedPipeEndPoint(GetUniquePipeName());
      var options = new NamedPipeTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new NamedPipeNetworkListener(endPoint, options);
      await using var client = new NamedPipeNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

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

      await Assert.That(clientSession.ActiveStreams).IsEmpty();
      await Assert.That(serverSession.ActiveStreams).IsEmpty();

      var clientStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
      var serverStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

      await Assert.That(clientSession.ActiveStreams).Count().IsEqualTo(1);
      await Assert.That(clientSession.ActiveStreams).Contains(clientStream);
      await Assert.That(serverSession.ActiveStreams).Count().IsEqualTo(1);
      await Assert.That(serverSession.ActiveStreams).Contains(serverStream);

      await client.DisconnectAsync(cts.Token);
      await serverSession.DisposeAsync();

      await Assert.That(client.Session).IsNull();
      await Assert.That(client.LocalAddress).IsNull();
      await Assert.That(client.RemoteAddress).IsNull();
      await Assert.That(client.IsConnected).IsFalse();

      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await clientSession.AcceptStreamAsync(cts.Token));
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await clientSession.OpenStreamAsync(ct: cts.Token));
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await serverSession.AcceptStreamAsync(cts.Token));
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await serverSession.OpenStreamAsync(ct: cts.Token));
   }

   [Test]
   public async Task NamedPipe_ListenerLifecycle_PreBindPendingAcceptUnbindWithActiveClientAndMaxPendingConnections()
   {
      var endPoint = new NamedPipeEndPoint(GetUniquePipeName());
      var options = new NamedPipeTransportOptions
      {
         MaxPendingConnections = 1
      };
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new NamedPipeNetworkListener(endPoint, options);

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

      // 3. MaxPendingConnections = 1 & UnbindAsync with active client
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
      await using var client1 = new NamedPipeNetworkClient(options);
      await using var client2 = new NamedPipeNetworkClient(options);

      var c1 = await client1.ConnectAsync(endPoint, cts.Token);
      var c2 = await client2.ConnectAsync(endPoint, cts.Token);
      await Assert.That(c1.Failed).IsFalse();
      await Assert.That(c2.Failed).IsFalse();

      await Task.Delay(100, cts.Token);

      var s1 = (await listener.AcceptSessionAsync(cts.Token)).Success!;
      var s2 = (await listener.AcceptSessionAsync(cts.Token)).Success!;

      await listener.UnbindAsync(cts.Token);
      await Assert.That(listener.IsBound).IsFalse();

      await s1.DisposeAsync();
      await s2.DisposeAsync();
   }

   [Test]
   public async Task NamedPipe_SmallBuffers64KbMultiGetSpan_LocalhostServerName_AndSameClientReconnect()
   {
      var pipeName = GetUniquePipeName();
      var serverEndPoint = new NamedPipeEndPoint(pipeName);
      var localhostClientEndPoint = new NamedPipeEndPoint(pipeName, "localhost");
      var options = new NamedPipeTransportOptions
      {
         InputBufferSize = 4096,
         OutputBufferSize = 4096
      };
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));

      await using var listener = new NamedPipeNetworkListener(serverEndPoint, options);
      await using var client = new NamedPipeNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      // Connect 1 using explicit "localhost" serverName
      var conn1 = await client.ConnectAsync(localhostClientEndPoint, cts.Token);
      await Assert.That(conn1.Failed).IsFalse();
      var s1 = (await listener.AcceptSessionAsync(cts.Token)).Success!;
      var oldSession = conn1.Success!;
      var oldClosedToken = oldSession.SessionClosedToken;

      await Assert.That(client.Stats.ConnectionsEstablished).IsEqualTo(1);
      await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(0);

      // Same-client reconnect disposes old session
      var conn2 = await client.ConnectAsync(localhostClientEndPoint, cts.Token);
      await Assert.That(conn2.Failed).IsFalse();
      await using var s2 = (await listener.AcceptSessionAsync(cts.Token)).Success!;
      var newSession = conn2.Success!;

      await Assert.That(oldClosedToken.IsCancellationRequested).IsTrue();
      await Assert.That(newSession.Id).IsNotEqualTo(oldSession.Id);
      await Assert.That(client.Stats.ConnectionsEstablished).IsEqualTo(2);
      await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(1);
      await s1.DisposeAsync();

      // Transfer 64KB using multiple GetSpan calls over 4KB pipe buffers with concurrent reader
      var cStream = (await newSession.OpenStreamAsync(ct: cts.Token)).Success!;
      var sStream = (await s2.AcceptStreamAsync(cts.Token)).Success!;

      const int part1 = 20000;
      const int part2 = 45536;
      const int total = part1 + part2; // 65536 bytes

      var payload = new byte[total];
      Random.Shared.NextBytes(payload);

      var readTask = ReadExactAsync(sStream.Transport.Input, total, cts.Token);

      var span1 = cStream.Transport.Output.GetSpan(part1);
      payload.AsSpan(0, part1).CopyTo(span1);
      cStream.Transport.Output.Advance(part1);

      var span2 = cStream.Transport.Output.GetSpan(part2);
      payload.AsSpan(part1, part2).CopyTo(span2);
      cStream.Transport.Output.Advance(part2);

      await cStream.Transport.Output.FlushAsync(cts.Token);

      var received = await readTask;
      await Assert.That(received).IsEquivalentTo(payload);

      // And reverse direction (server -> client) over 4KB pipe buffers
      var reversePayload = new byte[total];
      Random.Shared.NextBytes(reversePayload);

      var clientReadTask = ReadExactAsync(cStream.Transport.Input, total, cts.Token);
      var sSpan1 = sStream.Transport.Output.GetSpan(part1);
      reversePayload.AsSpan(0, part1).CopyTo(sSpan1);
      sStream.Transport.Output.Advance(part1);

      var sSpan2 = sStream.Transport.Output.GetSpan(part2);
      reversePayload.AsSpan(part1, part2).CopyTo(sSpan2);
      sStream.Transport.Output.Advance(part2);

      await sStream.Transport.Output.FlushAsync(cts.Token);

      var clientReceived = await clientReadTask;
      await Assert.That(clientReceived).IsEquivalentTo(reversePayload);
   }
}
