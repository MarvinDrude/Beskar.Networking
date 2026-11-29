using System.Buffers;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Beskar.Networking.Abstractions.Telemetry;

namespace Beskar.Networking.Transports.Udp.Tests;

[NotInParallel]
public class UdpAdvancedEdgeTests
{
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

   private static void WriteMultiSegment(PipeWriter writer, byte[] payload, int[] chunkSizes)
   {
      var offset = 0;
      foreach (var size in chunkSizes)
      {
         var span = writer.GetSpan(size);
         payload.AsSpan(offset, size).CopyTo(span);
         writer.Advance(size);
         offset += size;
      }
   }

   [Test]
   public async Task Udp_PayloadExceedingMaxPacketSize_MultiSegmentBidirectional_ExchangesDataSuccessfully()
   {
      var options = new UdpTransportOptions
      {
         MaxPacketSize = 512
      };

      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
      await using var listener = new UdpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client = new UdpNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connectResult = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connectResult.Failed).IsFalse();
      await using var clientSession = connectResult.Success!;
      var clientStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;

      // 6000 bytes split across 3000 + 3000 spans the 4KB default Pipe segment boundary.
      // With MaxPacketSize = 512, slicing crosses segments and exercises ArrayPool<byte>.Shared.Rent.
      int[] chunks = [3000, 3000];
      const int payloadSize = 6000;
      var clientPayload = new byte[payloadSize];
      for (var i = 0; i < payloadSize; i++)
      {
         clientPayload[i] = (byte)((i * 31 + 7) & 0xFF);
      }

      WriteMultiSegment(clientStream.Transport.Output, clientPayload, chunks);
      await clientStream.Transport.Output.FlushAsync(cts.Token);

      var acceptResult = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptResult.Failed).IsFalse();
      await using var serverSession = acceptResult.Success!;
      var serverStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

      var serverReceived = await ReadExactAsync(serverStream.Transport.Input, payloadSize, cts.Token);
      await Assert.That(serverReceived).IsEquivalentTo(clientPayload);

      // Server -> Client multi-segment payload > MaxPacketSize
      var serverPayload = new byte[payloadSize];
      for (var i = 0; i < payloadSize; i++)
      {
         serverPayload[i] = (byte)((i * 17 + 13) & 0xFF);
      }

      WriteMultiSegment(serverStream.Transport.Output, serverPayload, chunks);
      await serverStream.Transport.Output.FlushAsync(cts.Token);

      var clientReceived = await ReadExactAsync(clientStream.Transport.Input, payloadSize, cts.Token);
      await Assert.That(clientReceived).IsEquivalentTo(serverPayload);
   }

   [Test]
   public async Task Udp_IncomingPipeBackpressure_DropsExcessPacketsAndResumesAfterDrain()
   {
      long droppedPackets = 0;
      using var meterListener = new MeterListener();
      meterListener.InstrumentPublished = (instrument, listener) =>
      {
         if (instrument.Meter.Name == TransportMetrics.MeterName &&
             instrument.Name == "beskar.transport.udp.packets.dropped")
         {
            listener.EnableMeasurementEvents(instrument);
         }
      };
      meterListener.SetMeasurementEventCallback<long>((_, measurement, _, _) =>
      {
         Interlocked.Add(ref droppedPackets, measurement);
      });
      meterListener.Start();

      var serverOptions = new UdpTransportOptions
      {
         IncomingPipePauseThreshold = 256,
         IncomingPipeResumeThreshold = 128
      };
      var clientOptions = new UdpTransportOptions();

      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
      await using var listener = new UdpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), serverOptions);
      await using var client = new UdpNetworkClient(clientOptions);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connectResult = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connectResult.Failed).IsFalse();
      await using var clientSession = connectResult.Success!;
      var clientStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;

      // Initial packet establishes server session
      await clientStream.Transport.Output.WriteAsync("INIT"u8.ToArray(), cts.Token);
      await clientStream.Transport.Output.FlushAsync(cts.Token);

      var acceptResult = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptResult.Failed).IsFalse();
      await using var serverSession = acceptResult.Success!;
      var serverStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

      // Do not read on server while client blasts bursts exceeding IncomingPipePauseThreshold (256 bytes)
      var burstChunk = new byte[200];
      Array.Fill(burstChunk, (byte)'X');

      for (var i = 0; i < 40; i++)
      {
         await clientStream.Transport.Output.WriteAsync(burstChunk, cts.Token);
         await clientStream.Transport.Output.FlushAsync(cts.Token);
         if (i % 5 == 0)
         {
            await Task.Delay(5, cts.Token);
         }
      }

      // Wait briefly for server receive loop to process burst and hit drop policy
      var deadline = DateTime.UtcNow.AddSeconds(3);
      while (Volatile.Read(ref droppedPackets) == 0 && DateTime.UtcNow < deadline)
      {
         await clientStream.Transport.Output.WriteAsync(burstChunk, cts.Token);
         await clientStream.Transport.Output.FlushAsync(cts.Token);
         await Task.Delay(20, cts.Token);
      }

      await Assert.That(Volatile.Read(ref droppedPackets)).IsGreaterThan(0);

      // Drain server incoming pipe so ObserveFlushAsync completes and clears _isWriterPaused
      while (serverStream.Transport.Input.TryRead(out var drained))
      {
         serverStream.Transport.Input.AdvanceTo(drained.Buffer.End);
         if (drained.IsCompleted)
         {
            break;
         }
      }

      // Send sentinel until server receives it, proving receive loop never deadlocked and resumed
      var sentinel = "AFTER-DRAIN-OK"u8.ToArray();
      var receivedAfterDrain = false;
      var resumeDeadline = DateTime.UtcNow.AddSeconds(5);

      while (!receivedAfterDrain && DateTime.UtcNow < resumeDeadline)
      {
         await clientStream.Transport.Output.WriteAsync(sentinel, cts.Token);
         await clientStream.Transport.Output.FlushAsync(cts.Token);

         using var readCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
         readCts.CancelAfter(TimeSpan.FromMilliseconds(200));
         try
         {
            var read = await serverStream.Transport.Input.ReadAsync(readCts.Token);
            var text = Encoding.UTF8.GetString(read.Buffer.ToArray());
            serverStream.Transport.Input.AdvanceTo(read.Buffer.End);
            if (text.Contains("AFTER-DRAIN-OK", StringComparison.Ordinal))
            {
               receivedAfterDrain = true;
            }
         }
         catch (OperationCanceledException) when (!cts.IsCancellationRequested)
         {
            // Retry sending sentinel once writer pause clears
         }
      }

      await Assert.That(receivedAfterDrain).IsTrue();
   }

   [Test]
   public async Task Udp_MaxPendingConnectionsOne_DropsSecondClientWithoutBlockingFirst()
   {
      var options = new UdpTransportOptions
      {
         MaxPendingConnections = 1
      };

      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
      await using var listener = new UdpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client1 = new UdpNetworkClient(options);
      await using var client2 = new UdpNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var c1Session = (await client1.ConnectAsync(listener.LocalAddress, cts.Token)).Success!;
      var c2Session = (await client2.ConnectAsync(listener.LocalAddress, cts.Token)).Success!;

      var c1Stream = (await c1Session.OpenStreamAsync(ct: cts.Token)).Success!;
      var c2Stream = (await c2Session.OpenStreamAsync(ct: cts.Token)).Success!;

      // Client 1 sends first datagram -> fills the capacity-1 session channel
      var c1Part1 = "C1-FIRST|"u8.ToArray();
      await c1Stream.Transport.Output.WriteAsync(c1Part1, cts.Token);
      await c1Stream.Transport.Output.FlushAsync(cts.Token);

      var deadline = DateTime.UtcNow.AddSeconds(3);
      while (listener.Stats.SessionsAccepted < 1 && DateTime.UtcNow < deadline)
      {
         await Task.Delay(10, cts.Token);
      }
      await Assert.That(listener.Stats.SessionsAccepted).IsEqualTo(1);

      // Client 2 sends datagram while channel is full -> dropped cleanly via TryWrite
      await c2Stream.Transport.Output.WriteAsync("C2-DROPPED"u8.ToArray(), cts.Token);
      await c2Stream.Transport.Output.FlushAsync(cts.Token);
      await Task.Delay(100, cts.Token);

      // Client 1 sends subsequent datagram -> receive loop must NOT be blocked
      var c1Part2 = "C1-SECOND"u8.ToArray();
      await c1Stream.Transport.Output.WriteAsync(c1Part2, cts.Token);
      await c1Stream.Transport.Output.FlushAsync(cts.Token);

      // Accept Client 1 session and verify both datagrams arrived intact
      var accept1 = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(accept1.Failed).IsFalse();
      await using var s1Session = accept1.Success!;
      await Assert.That(s1Session.RemoteAddress).IsEqualTo(c1Session.LocalAddress);

      var s1Stream = (await s1Session.AcceptStreamAsync(cts.Token)).Success!;
      var expected = "C1-FIRST|C1-SECOND"u8.ToArray();
      var received = await ReadExactAsync(s1Stream.Transport.Input, expected.Length, cts.Token);
      await Assert.That(received).IsEquivalentTo(expected);

      // Verify Client 2 was dropped and is not waiting in the channel
      await Assert.That(listener.Stats.SessionsAccepted).IsEqualTo(1);
      using var noClient2Cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(150));
      var gotSecond = false;
      try
      {
         await listener.AcceptSessionAsync(noClient2Cts.Token);
         gotSecond = true;
      }
      catch (OperationCanceledException)
      {
         gotSecond = false;
      }
      await Assert.That(gotSecond).IsFalse();
   }

   [Test]
   public async Task Udp_ServerSessionDisposed_ThrowsObjectDisposedAndInvalidatesCacheForRecreation()
   {
      var options = new UdpTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new UdpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client = new UdpNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var clientSession = (await client.ConnectAsync(listener.LocalAddress, cts.Token)).Success!;
      var clientStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;

      // Packet 1 creates serverSession1 and populates _lastSession cache
      var p1 = "PACKET-1"u8.ToArray();
      await clientStream.Transport.Output.WriteAsync(p1, cts.Token);
      await clientStream.Transport.Output.FlushAsync(cts.Token);

      var serverSession1 = (await listener.AcceptSessionAsync(cts.Token)).Success!;
      var serverStream1 = (await serverSession1.AcceptStreamAsync(cts.Token)).Success!;
      var rx1 = await ReadExactAsync(serverStream1.Transport.Input, p1.Length, cts.Token);
      await Assert.That(rx1).IsEquivalentTo(p1);

      // Dispose serverSession1 -> removes from dictionary and invalidates _lastSession cache
      await serverSession1.DisposeAsync();

      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await serverSession1.AcceptStreamAsync(cts.Token));
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await serverSession1.OpenStreamAsync(ct: cts.Token));

      // Same client sends a new packet -> listener must create a brand new session with distinct Id
      var p2 = "PACKET-RECREATED"u8.ToArray();
      await clientStream.Transport.Output.WriteAsync(p2, cts.Token);
      await clientStream.Transport.Output.FlushAsync(cts.Token);

      var accept2 = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(accept2.Failed).IsFalse();
      await using var serverSession2 = accept2.Success!;

      await Assert.That(serverSession2.Id).IsNotEqualTo(serverSession1.Id);
      await Assert.That(serverSession2.RemoteAddress).IsEqualTo(clientSession.LocalAddress);

      var serverStream2 = (await serverSession2.AcceptStreamAsync(cts.Token)).Success!;
      var rx2 = await ReadExactAsync(serverStream2.Transport.Input, p2.Length, cts.Token);
      await Assert.That(rx2).IsEquivalentTo(p2);
   }

   [Test]
   public async Task Udp_ListenerLifecycle_PreBindPendingAcceptCyclesAndActiveSessionCancellation()
   {
      var options = new UdpTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new UdpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);

      // AcceptSessionAsync before BindAsync returns Failed
      var preBind = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(preBind.Failed).IsTrue();

      // 3 successive BindAsync / UnbindAsync cycles
      for (var i = 1; i <= 3; i++)
      {
         var bind = await listener.BindAsync(cts.Token);
         await Assert.That(bind.Failed).IsFalse();
         await Assert.That(listener.IsBound).IsTrue();
         await Assert.That(listener.Stats.Binds).IsEqualTo(i);

         if (i == 1)
         {
            // Pending AcceptSessionAsync unblocks with Failed on UnbindAsync
            var pendingAccept = listener.AcceptSessionAsync(cts.Token).AsTask();
            await Task.Delay(50, cts.Token);
            await Assert.That(pendingAccept.IsCompleted).IsFalse();

            await listener.UnbindAsync(cts.Token);
            var unblocked = await pendingAccept.WaitAsync(cts.Token);
            await Assert.That(unblocked.Failed).IsTrue();
         }
         else if (i == 2)
         {
            // Active server session's SessionClosedToken is cancelled on UnbindAsync
            await using var client = new UdpNetworkClient(options);
            var cSession = (await client.ConnectAsync(listener.LocalAddress, cts.Token)).Success!;
            var cStream = (await cSession.OpenStreamAsync(ct: cts.Token)).Success!;

            await cStream.Transport.Output.WriteAsync("ACTIVE"u8.ToArray(), cts.Token);
            await cStream.Transport.Output.FlushAsync(cts.Token);

            var sSession = (await listener.AcceptSessionAsync(cts.Token)).Success!;
            var sClosedToken = sSession.SessionClosedToken;
            await Assert.That(sClosedToken.IsCancellationRequested).IsFalse();

            await listener.UnbindAsync(cts.Token);
            await Assert.That(sClosedToken.IsCancellationRequested).IsTrue();
         }
         else
         {
            await listener.UnbindAsync(cts.Token);
         }

         await Assert.That(listener.IsBound).IsFalse();
         await Assert.That(listener.Stats.Unbinds).IsEqualTo(i);
      }
   }

   [Test]
   public async Task Udp_SameClientReconnect_IPv6Bidirectional_AndNullSocketBufferSizes()
   {
      var options = new UdpTransportOptions
      {
         SendBufferSize = null,
         ReceiveBufferSize = null
      };

      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      // 1. Same-client reconnect with OS default buffer sizes (SendBufferSize = null, ReceiveBufferSize = null)
      await using (var listener = new UdpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options))
      await using (var client = new UdpNetworkClient(options))
      {
         await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

         var conn1 = await client.ConnectAsync(listener.LocalAddress, cts.Token);
         await Assert.That(conn1.Failed).IsFalse();
         var oldSession = conn1.Success!;
         var oldClosedToken = oldSession.SessionClosedToken;
         await Assert.That(client.Stats.ConnectionsEstablished).IsEqualTo(1);
         await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(0);

         var conn2 = await client.ConnectAsync(listener.LocalAddress, cts.Token);
         await Assert.That(conn2.Failed).IsFalse();
         var newSession = conn2.Success!;

         await Assert.That(oldClosedToken.IsCancellationRequested).IsTrue();
         await Assert.That(newSession.Id).IsNotEqualTo(oldSession.Id);
         await Assert.That(client.IsConnected).IsTrue();
         await Assert.That(client.Stats.ConnectionsEstablished).IsEqualTo(2);
         await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(1);

         // Exchange data on new session with OS default buffers
         var cStream = (await newSession.OpenStreamAsync(ct: cts.Token)).Success!;
         var msg = "OS-Default-Buffers-Reconnect"u8.ToArray();
         await cStream.Transport.Output.WriteAsync(msg, cts.Token);
         await cStream.Transport.Output.FlushAsync(cts.Token);

         await using var sSession = (await listener.AcceptSessionAsync(cts.Token)).Success!;
         var sStream = (await sSession.AcceptStreamAsync(cts.Token)).Success!;
         var rx = await ReadExactAsync(sStream.Transport.Input, msg.Length, cts.Token);
         await Assert.That(rx).IsEquivalentTo(msg);
      }

      // 2. Bidirectional IPv6 loopback (both client->server and server->client) with null buffer sizes
      if (!Socket.OSSupportsIPv6)
      {
         return;
      }

      await using var v6Listener = new UdpNetworkListener(new IPEndPoint(IPAddress.IPv6Loopback, 0), options);
      await using var v6Client = new UdpNetworkClient(options);

      await Assert.That((await v6Listener.BindAsync(cts.Token)).Failed).IsFalse();

      var v6Conn = await v6Client.ConnectAsync(v6Listener.LocalAddress, cts.Token);
      await Assert.That(v6Conn.Failed).IsFalse();
      await using var v6ClientSession = v6Conn.Success!;
      var v6ClientStream = (await v6ClientSession.OpenStreamAsync(ct: cts.Token)).Success!;

      var req = "UDP-IPv6-ClientToServer"u8.ToArray();
      await v6ClientStream.Transport.Output.WriteAsync(req, cts.Token);
      await v6ClientStream.Transport.Output.FlushAsync(cts.Token);

      var v6Accept = await v6Listener.AcceptSessionAsync(cts.Token);
      await Assert.That(v6Accept.Failed).IsFalse();
      await using var v6ServerSession = v6Accept.Success!;
      var v6ServerStream = (await v6ServerSession.AcceptStreamAsync(cts.Token)).Success!;

      var serverRx = await ReadExactAsync(v6ServerStream.Transport.Input, req.Length, cts.Token);
      await Assert.That(serverRx).IsEquivalentTo(req);

      var reply = "UDP-IPv6-ServerToClient"u8.ToArray();
      await v6ServerStream.Transport.Output.WriteAsync(reply, cts.Token);
      await v6ServerStream.Transport.Output.FlushAsync(cts.Token);

      var clientRx = await ReadExactAsync(v6ClientStream.Transport.Input, reply.Length, cts.Token);
      await Assert.That(clientRx).IsEquivalentTo(reply);
   }
}
