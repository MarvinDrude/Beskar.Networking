using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Beskar.Networking.Transports.Common.Hosting;
using Beskar.Networking.Transports.Ws.Enums;
using Beskar.Networking.Transports.Ws.Extensions;

namespace Beskar.Networking.Transports.Ws.Tests;

[NotInParallel]
public class WsAdvancedEdgeTests
{
   private sealed class MemorySegment : ReadOnlySequenceSegment<byte>
   {
      public MemorySegment(ReadOnlyMemory<byte> memory)
      {
         Memory = memory;
      }

      public MemorySegment Append(ReadOnlyMemory<byte> memory)
      {
         var segment = new MemorySegment(memory)
         {
            RunningIndex = RunningIndex + Memory.Length
         };
         Next = segment;
         return segment;
      }
   }

   private static ReadOnlySequence<byte> CreateMultiSegmentSequence(params byte[][] chunks)
   {
      var first = new MemorySegment(chunks[0]);
      var last = first;
      for (var i = 1; i < chunks.Length; i++)
      {
         last = last.Append(chunks[i]);
      }

      return new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length);
   }

   private static byte[] BuildMaskedFrame(bool fin, byte opcode, byte[] payload, byte[] maskKey)
   {
      var headerLen = 2 + (payload.Length >= 65536 ? 8 : payload.Length >= 126 ? 2 : 0) + 4;
      var frame = new byte[headerLen + payload.Length];
      frame[0] = (byte)((fin ? 0x80 : 0x00) | (opcode & 0x0F));

      var idx = 2;
      if (payload.Length < 126)
      {
         frame[1] = (byte)(0x80 | payload.Length);
      }
      else if (payload.Length < 65536)
      {
         frame[1] = 0x80 | 126;
         frame[2] = (byte)(payload.Length >> 8);
         frame[3] = (byte)(payload.Length & 0xFF);
         idx = 4;
      }
      else
      {
         frame[1] = 0x80 | 127;
         System.Buffers.Binary.BinaryPrimitives.WriteInt64BigEndian(frame.AsSpan(2, 8), payload.Length);
         idx = 10;
      }

      maskKey.CopyTo(frame, idx);
      idx += 4;

      for (var i = 0; i < payload.Length; i++)
      {
         frame[idx + i] = (byte)(payload[i] ^ maskKey[i & 3]);
      }

      return frame;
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

   private static async Task<byte[]> ReadExactStreamAsync(Stream stream, int expectedLength, CancellationToken ct)
   {
      var buf = new byte[expectedLength];
      var offset = 0;
      while (offset < expectedLength)
      {
         var read = await stream.ReadAsync(buf.AsMemory(offset, expectedLength - offset), ct);
         if (read == 0)
         {
            throw new EndOfStreamException($"Expected {expectedLength} bytes, got {offset}.");
         }

         offset += read;
      }

      return buf;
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

   private static int GetFreeTcpLoopbackPort()
   {
      using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
      socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
      return ((IPEndPoint)socket.LocalEndPoint!).Port;
   }

   [Test]
   public async Task WsHandshake_WrongPath_MultiTokenConnection_MissingUpgradeOrKey()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
      var serverOptions = new WsTransportOptions { Path = "/expected" };

      await using var listener = new WsNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), serverOptions);
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
      var port = ((IPEndPoint)listener.LocalAddress).Port;

      // 1a. Wrong path via raw HTTP returns 404 Not Found
      using (var raw = new TcpClient())
      {
         await raw.ConnectAsync(IPAddress.Loopback, port, cts.Token);
         await using var stream = raw.GetStream();
         var req = "GET /wrong HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
         await stream.WriteAsync(Encoding.ASCII.GetBytes(req), cts.Token);
         await stream.FlushAsync(cts.Token);

         var buf = new byte[1024];
         var n = await stream.ReadAsync(buf, cts.Token);
         var resp = Encoding.ASCII.GetString(buf, 0, n);
         await Assert.That(resp).Contains("404 Not Found");
      }

      // 1b. Wrong path via WsNetworkClient fails ConnectAsync
      await using (var wrongClient = new WsNetworkClient(new WsTransportOptions { Path = "/wrong" }))
      {
         var connectRes = await wrongClient.ConnectAsync(listener.LocalAddress, cts.Token);
         await Assert.That(connectRes.Failed).IsTrue();
         await Assert.That(wrongClient.IsConnected).IsFalse();
      }

      // 2. Missing Upgrade: websocket returns 400 Bad Request
      using (var raw = new TcpClient())
      {
         await raw.ConnectAsync(IPAddress.Loopback, port, cts.Token);
         await using var stream = raw.GetStream();
         var req = "GET /expected HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
         await stream.WriteAsync(Encoding.ASCII.GetBytes(req), cts.Token);
         await stream.FlushAsync(cts.Token);

         var buf = new byte[1024];
         var n = await stream.ReadAsync(buf, cts.Token);
         var resp = Encoding.ASCII.GetString(buf, 0, n);
         await Assert.That(resp).Contains("400 Bad Request");
      }

      // 3. Missing Sec-WebSocket-Key returns 400 Bad Request
      using (var raw = new TcpClient())
      {
         await raw.ConnectAsync(IPAddress.Loopback, port, cts.Token);
         await using var stream = raw.GetStream();
         var req = "GET /expected HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n\r\n";
         await stream.WriteAsync(Encoding.ASCII.GetBytes(req), cts.Token);
         await stream.FlushAsync(cts.Token);

         var buf = new byte[1024];
         var n = await stream.ReadAsync(buf, cts.Token);
         var resp = Encoding.ASCII.GetString(buf, 0, n);
         await Assert.That(resp).Contains("400 Bad Request");
      }

      // 4. Multi-token Connection: keep-alive, Upgrade succeeds with 101 Switching Protocols
      using (var raw = new TcpClient())
      {
         await raw.ConnectAsync(IPAddress.Loopback, port, cts.Token);
         await using var stream = raw.GetStream();
         var req = "GET /expected HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: keep-alive, Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
         await stream.WriteAsync(Encoding.ASCII.GetBytes(req), cts.Token);
         await stream.FlushAsync(cts.Token);

         var buf = new byte[1024];
         var n = await stream.ReadAsync(buf, cts.Token);
         var resp = Encoding.ASCII.GetString(buf, 0, n);
         await Assert.That(resp).Contains("101 Switching Protocols");

         var acceptRes = await listener.AcceptSessionAsync(cts.Token);
         await Assert.That(acceptRes.Failed).IsFalse();
         await acceptRes.Success!.DisposeAsync();
      }
   }

   [Test]
   public async Task Ws_MultiSegmentReadOnlySequence_80KbExtendedLengthFrames_BothDirections()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
      var serverReceived = new TaskCompletionSource<(byte[] Data, WebSocketOpcode Opcode)>(TaskCreationOptions.RunContinuationsAsynchronously);
      var clientReceived = new TaskCompletionSource<(byte[] Data, WebSocketOpcode Opcode)>(TaskCreationOptions.RunContinuationsAsynchronously);

      var serverOptions = new WsTransportOptions
      {
         Path = "/large-seq",
         OnMessage = (_, payload, opcode) =>
         {
            serverReceived.TrySetResult((payload.ToArray(), opcode));
         }
      };
      var clientOptions = new WsTransportOptions
      {
         Path = "/large-seq",
         OnMessage = (_, payload, opcode) =>
         {
            clientReceived.TrySetResult((payload.ToArray(), opcode));
         }
      };

      await using var listener = new WsNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), serverOptions);
      await using var client = new WsNetworkClient(clientOptions);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connectRes = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connectRes.Failed).IsFalse();
      var acceptRes = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptRes.Failed).IsFalse();

      await using var clientSession = (WsNetworkSession)connectRes.Success!;
      await using var serverSession = (WsNetworkSession)acceptRes.Success!;

      // Build 80KB (> 65535 -> 64-bit extended length rawLen == 127) across 3 segments
      var cChunk1 = new byte[30000];
      var cChunk2 = new byte[25000];
      var cChunk3 = new byte[25000];
      Random.Shared.NextBytes(cChunk1);
      Random.Shared.NextBytes(cChunk2);
      Random.Shared.NextBytes(cChunk3);

      var cSeq = CreateMultiSegmentSequence(cChunk1, cChunk2, cChunk3);
      await Assert.That(cSeq.IsSingleSegment).IsFalse();
      await Assert.That(cSeq.Length).IsEqualTo(80000);

      // Masked client -> server
      await clientSession.SendFrameAsync(cSeq, WebSocketOpcode.Binary, flush: true, ct: cts.Token);
      var (sData, sOp) = await serverReceived.Task.WaitAsync(cts.Token);
      await Assert.That(sOp).IsEqualTo(WebSocketOpcode.Binary);
      await Assert.That(sData).IsEquivalentTo(cSeq.ToArray());

      // Unmasked server -> client (80KB multi-segment)
      var sChunk1 = new byte[27000];
      var sChunk2 = new byte[27000];
      var sChunk3 = new byte[26000];
      Random.Shared.NextBytes(sChunk1);
      Random.Shared.NextBytes(sChunk2);
      Random.Shared.NextBytes(sChunk3);

      var sSeq = CreateMultiSegmentSequence(sChunk1, sChunk2, sChunk3);
      await Assert.That(sSeq.IsSingleSegment).IsFalse();
      await Assert.That(sSeq.Length).IsEqualTo(80000);

      await serverSession.SendFrameAsync(sSeq, WebSocketOpcode.Binary, flush: true, ct: cts.Token);
      var (cData, cOp) = await clientReceived.Task.WaitAsync(cts.Token);
      await Assert.That(cOp).IsEqualTo(WebSocketOpcode.Binary);
      await Assert.That(cData).IsEquivalentTo(sSeq.ToArray());
   }

   [Test]
   public async Task Ws_ReservedOpcodeClosesSession_AndInterleavedPingDuringFragmentationYieldsPongAndIntactMessage()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
      var options = new WsTransportOptions { Path = "/rfc" };

      await using var listener = new WsNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
      var port = ((IPEndPoint)listener.LocalAddress).Port;

      // 1. Reserved/unknown opcode 0x3 closes session
      using (var raw = new TcpClient())
      {
         await raw.ConnectAsync(IPAddress.Loopback, port, cts.Token);
         await using var stream = raw.GetStream();

         var handshake = "GET /rfc HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
         await stream.WriteAsync(Encoding.ASCII.GetBytes(handshake), cts.Token);
         await stream.FlushAsync(cts.Token);

         var respBuf = new byte[512];
         var respLen = await stream.ReadAsync(respBuf, cts.Token);
         await Assert.That(Encoding.ASCII.GetString(respBuf, 0, respLen)).Contains("101 Switching Protocols");

         await using var serverSession = (await listener.AcceptSessionAsync(cts.Token)).Success!;

         var reservedFrame = BuildMaskedFrame(fin: true, opcode: 0x3, "bad"u8.ToArray(), [0x01, 0x02, 0x03, 0x04]);
         await stream.WriteAsync(reservedFrame, cts.Token);
         await stream.FlushAsync(cts.Token);

         var eofRead = await stream.ReadAsync(respBuf, cts.Token);
         await Assert.That(eofRead).IsEqualTo(0);

         await WaitForCancellationAsync(serverSession.SessionClosedToken, TimeSpan.FromSeconds(3));
         await Assert.That(serverSession.SessionClosedToken.IsCancellationRequested).IsTrue();
      }

      // 2. RFC 6455 Ping interleaved between Fragment 1 (FIN=0, Text) and Fragment 2 (FIN=1, Continuation)
      using (var raw = new TcpClient())
      {
         await raw.ConnectAsync(IPAddress.Loopback, port, cts.Token);
         await using var stream = raw.GetStream();

         var handshake = "GET /rfc HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
         await stream.WriteAsync(Encoding.ASCII.GetBytes(handshake), cts.Token);
         await stream.FlushAsync(cts.Token);

         var respBuf = new byte[512];
         var respLen = await stream.ReadAsync(respBuf, cts.Token);
         await Assert.That(Encoding.ASCII.GetString(respBuf, 0, respLen)).Contains("101 Switching Protocols");

         await using var serverSession = (await listener.AcceptSessionAsync(cts.Token)).Success!;
         var serverStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

         byte[] maskKey = [0x12, 0x34, 0x56, 0x78];

         // Fragment 1: FIN=0, Opcode=Text(1), "Hello "
         var frag1 = BuildMaskedFrame(fin: false, opcode: (byte)WebSocketOpcode.Text, "Hello "u8.ToArray(), maskKey);
         await stream.WriteAsync(frag1, cts.Token);
         await stream.FlushAsync(cts.Token);

         // Interleaved Ping: FIN=1, Opcode=Ping(9), "hb!"
         var pingPayload = "hb!"u8.ToArray();
         var pingFrame = BuildMaskedFrame(fin: true, opcode: (byte)WebSocketOpcode.Ping, pingPayload, maskKey);
         await stream.WriteAsync(pingFrame, cts.Token);
         await stream.FlushAsync(cts.Token);

         // Read Pong response (unmasked from server: 2-byte header + 3-byte payload)
         var pongBytes = await ReadExactStreamAsync(stream, 2 + pingPayload.Length, cts.Token);
         await Assert.That((pongBytes[0] & 0x0F)).IsEqualTo((int)WebSocketOpcode.Pong);
         await Assert.That((pongBytes[1] & 0x80)).IsEqualTo(0); // unmasked
         await Assert.That((pongBytes[1] & 0x7F)).IsEqualTo(pingPayload.Length);
         await Assert.That(pongBytes.AsSpan(2).ToArray()).IsEquivalentTo(pingPayload);

         // Fragment 2: FIN=1, Opcode=Continuation(0), "World!"
         var frag2 = BuildMaskedFrame(fin: true, opcode: (byte)WebSocketOpcode.Continuation, "World!"u8.ToArray(), maskKey);
         await stream.WriteAsync(frag2, cts.Token);
         await stream.FlushAsync(cts.Token);

         var expected = "Hello World!"u8.ToArray();
         var received = await ReadExactAsync(serverStream.Transport.Input, expected.Length, cts.Token);
         await Assert.That(received).IsEquivalentTo(expected);
      }
   }

   [Test]
   public async Task Ws_DeferredBatchingAndZeroLengthFrames_PreserveExactFrameBoundaries()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
      var receivedFrames = new ConcurrentQueue<(byte[] Payload, WebSocketOpcode Opcode)>();
      var allReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      var serverOptions = new WsTransportOptions
      {
         Path = "/batch",
         OnMessageAsync = (_, payload, opcode) =>
         {
            receivedFrames.Enqueue((payload.ToArray(), opcode));
            if (receivedFrames.Count == 4)
            {
               allReceived.TrySetResult();
            }

            return ValueTask.CompletedTask;
         }
      };
      var clientOptions = new WsTransportOptions { Path = "/batch" };

      await using var listener = new WsNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), serverOptions);
      await using var client = new WsNetworkClient(clientOptions);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connectRes = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      var acceptRes = await listener.AcceptSessionAsync(cts.Token);
      await using var clientSession = (WsNetworkSession)connectRes.Success!;
      await using var serverSession = (WsNetworkSession)acceptRes.Success!;

      // Enqueue 4 frames without flushing (including zero-length Text & Binary frames)
      await clientSession.SendFrameAsync("alpha"u8.ToArray(), WebSocketOpcode.Text, flush: false, ct: cts.Token);
      await clientSession.SendFrameAsync(ReadOnlyMemory<byte>.Empty, WebSocketOpcode.Text, flush: false, ct: cts.Token);
      await clientSession.SendFrameAsync(ReadOnlyMemory<byte>.Empty, WebSocketOpcode.Binary, flush: false, ct: cts.Token);
      await clientSession.SendFrameAsync("omega"u8.ToArray(), WebSocketOpcode.Binary, flush: false, ct: cts.Token);

      await clientSession.FlushAsync(cts.Token);

      await allReceived.Task.WaitAsync(cts.Token);

      var frames = receivedFrames.ToArray();
      await Assert.That(frames.Length).IsEqualTo(4);

      await Assert.That(frames[0].Opcode).IsEqualTo(WebSocketOpcode.Text);
      await Assert.That(Encoding.UTF8.GetString(frames[0].Payload)).IsEqualTo("alpha");

      await Assert.That(frames[1].Opcode).IsEqualTo(WebSocketOpcode.Text);
      await Assert.That(frames[1].Payload.Length).IsEqualTo(0);

      await Assert.That(frames[2].Opcode).IsEqualTo(WebSocketOpcode.Binary);
      await Assert.That(frames[2].Payload.Length).IsEqualTo(0);

      await Assert.That(frames[3].Opcode).IsEqualTo(WebSocketOpcode.Binary);
      await Assert.That(Encoding.UTF8.GetString(frames[3].Payload)).IsEqualTo("omega");
   }

   [Test]
   public async Task Ws_OnMessageAsyncBothSides_ClientOnMessage_AndFragmentedReassemblyInCallbackMode()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      // 1. OnMessageAsync on both server and client
      var clientAsyncReply = new TaskCompletionSource<(string Text, WebSocketOpcode Opcode)>(TaskCreationOptions.RunContinuationsAsynchronously);

      var serverAsyncOpts = new WsTransportOptions
      {
         Path = "/async-cb",
         OnMessageAsync = async (session, payload, opcode) =>
         {
            var copy = payload.ToArray();
            await Task.Yield();
            var reply = Encoding.UTF8.GetBytes("ECHO:" + Encoding.UTF8.GetString(copy));
            await session.SendFrameAsync(reply, opcode, flush: true, ct: cts.Token);
         }
      };

      var clientAsyncOpts = new WsTransportOptions
      {
         Path = "/async-cb",
         OnMessageAsync = async (_, payload, opcode) =>
         {
            var text = Encoding.UTF8.GetString(payload.ToArray());
            await Task.Yield();
            clientAsyncReply.TrySetResult((text, opcode));
         }
      };

      await using (var listener = new WsNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), serverAsyncOpts))
      await using (var client = new WsNetworkClient(clientAsyncOpts))
      {
         await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
         await using var clientSession = (WsNetworkSession)(await client.ConnectAsync(listener.LocalAddress, cts.Token)).Success!;
         await using var serverSession = (WsNetworkSession)(await listener.AcceptSessionAsync(cts.Token)).Success!;

         await clientSession.SendFrameAsync("hello-async"u8.ToArray(), WebSocketOpcode.Text, flush: true, ct: cts.Token);
         var (replyText, replyOp) = await clientAsyncReply.Task.WaitAsync(cts.Token);
         await Assert.That(replyText).IsEqualTo("ECHO:hello-async");
         await Assert.That(replyOp).IsEqualTo(WebSocketOpcode.Text);
      }

      // 2. Client-side synchronous OnMessage receiving server frames
      var clientSyncReply = new TaskCompletionSource<(string Text, WebSocketOpcode Opcode)>(TaskCreationOptions.RunContinuationsAsynchronously);
      var serverPlainOpts = new WsTransportOptions { Path = "/sync-client-cb" };
      var clientSyncOpts = new WsTransportOptions
      {
         Path = "/sync-client-cb",
         OnMessage = (_, payload, opcode) =>
         {
            clientSyncReply.TrySetResult((Encoding.UTF8.GetString(payload.ToArray()), opcode));
         }
      };

      await using (var listener = new WsNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), serverPlainOpts))
      await using (var client = new WsNetworkClient(clientSyncOpts))
      {
         await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
         await using var clientSession = (WsNetworkSession)(await client.ConnectAsync(listener.LocalAddress, cts.Token)).Success!;
         await using var serverSession = (WsNetworkSession)(await listener.AcceptSessionAsync(cts.Token)).Success!;

         await serverSession.SendFrameAsync("server-push"u8.ToArray(), WebSocketOpcode.Text, flush: true, ct: cts.Token);
         var (text, op) = await clientSyncReply.Task.WaitAsync(cts.Token);
         await Assert.That(text).IsEqualTo("server-push");
         await Assert.That(op).IsEqualTo(WebSocketOpcode.Text);
      }

      // 3. Fragmented frame reassembly in callback mode (Text FIN=0 -> Continuation FIN=1)
      var fragments = new ConcurrentQueue<(string Text, WebSocketOpcode Opcode)>();
      var twoFragsReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      var fragServerOpts = new WsTransportOptions
      {
         Path = "/frag-cb",
         OnMessageAsync = (_, payload, opcode) =>
         {
            fragments.Enqueue((Encoding.UTF8.GetString(payload.ToArray()), opcode));
            if (fragments.Count == 2)
            {
               twoFragsReceived.TrySetResult();
            }

            return ValueTask.CompletedTask;
         }
      };

      await using (var listener = new WsNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), fragServerOpts))
      {
         await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
         var port = ((IPEndPoint)listener.LocalAddress).Port;

         using var raw = new TcpClient();
         await raw.ConnectAsync(IPAddress.Loopback, port, cts.Token);
         await using var stream = raw.GetStream();

         var handshake = "GET /frag-cb HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
         await stream.WriteAsync(Encoding.ASCII.GetBytes(handshake), cts.Token);
         await stream.FlushAsync(cts.Token);

         var buf = new byte[512];
         var n = await stream.ReadAsync(buf, cts.Token);
         await Assert.That(Encoding.ASCII.GetString(buf, 0, n)).Contains("101 Switching Protocols");

         await using var serverSession = (await listener.AcceptSessionAsync(cts.Token)).Success!;

         byte[] mask = [0xAA, 0xBB, 0xCC, 0xDD];
         var f1 = BuildMaskedFrame(fin: false, opcode: (byte)WebSocketOpcode.Text, "PartOne-"u8.ToArray(), mask);
         var f2 = BuildMaskedFrame(fin: true, opcode: (byte)WebSocketOpcode.Continuation, "PartTwo"u8.ToArray(), mask);

         await stream.WriteAsync(f1, cts.Token);
         await stream.WriteAsync(f2, cts.Token);
         await stream.FlushAsync(cts.Token);

         await twoFragsReceived.Task.WaitAsync(cts.Token);
         var list = fragments.ToArray();
         await Assert.That(list.Length).IsEqualTo(2);
         await Assert.That(list[0].Opcode).IsEqualTo(WebSocketOpcode.Text);
         await Assert.That(list[1].Opcode).IsEqualTo(WebSocketOpcode.Continuation);
         await Assert.That(list[0].Text + list[1].Text).IsEqualTo("PartOne-PartTwo");
      }
   }

   [Test]
   public async Task WsClient_HandshakeValidationFailuresAgainstRawServer_FailAndCleanupTcpSession()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      async Task VerifyClientRejectsRawResponseAsync(string rawResponse, int maxHeaderSize = 8192)
      {
         var mockServer = new TcpListener(IPAddress.Loopback, 0);
         mockServer.Start();
         try
         {
            var serverTask = Task.Run(async () =>
            {
               using var serverSocket = await mockServer.AcceptSocketAsync(cts.Token);
               var reqBuf = new byte[2048];
               _ = await serverSocket.ReceiveAsync(reqBuf, SocketFlags.None, cts.Token);

               await serverSocket.SendAsync(Encoding.ASCII.GetBytes(rawResponse), SocketFlags.None, cts.Token);

               // Wait for client to close its TCP connection upon handshake failure
               var eofBuf = new byte[16];
               try
               {
                  var read = await serverSocket.ReceiveAsync(eofBuf, SocketFlags.None, cts.Token);
                  return read == 0;
               }
               catch (SocketException)
               {
                  return true;
               }
            }, cts.Token);

            var clientOptions = new WsTransportOptions
            {
               Path = "/test",
               MaxHeaderSize = maxHeaderSize
            };

            await using var client = new WsNetworkClient(clientOptions);
            var connectResult = await client.ConnectAsync((IPEndPoint)mockServer.LocalEndpoint, cts.Token);

            await Assert.That(connectResult.Failed).IsTrue();
            await Assert.That(client.IsConnected).IsFalse();
            await Assert.That(client.Session).IsNull();

            var tcpClosedByClient = await serverTask.WaitAsync(cts.Token);
            await Assert.That(tcpClosedByClient).IsTrue();
         }
         finally
         {
            mockServer.Stop();
         }
      }

      // 1. Non-101 status (HTTP/1.1 200 OK)
      await VerifyClientRejectsRawResponseAsync("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");

      // 2. Wrong Sec-WebSocket-Accept key
      await VerifyClientRejectsRawResponseAsync(
         "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: WRONG_ACCEPT_KEY_0000000000=\r\n\r\n");

      // 3. Response headers exceeding MaxHeaderSize
      var oversizedResponse =
         "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nX-Pad: "
         + new string('Z', 300)
         + "\r\n\r\n";
      await VerifyClientRejectsRawResponseAsync(oversizedResponse, maxHeaderSize: 100);
   }

   [Test]
   public async Task Ws_KeepAliveDisabled_DisconnectCancelsToken_ComputeAcceptKeyEmptyThrows_AndHostingExtensions()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      // 1. ComputeAcceptKey("") & empty span throw ArgumentException
      await Assert.That(() => WsHandshake.ComputeAcceptKey("")).Throws<ArgumentException>();
      await Assert.That(() =>
      {
         Span<byte> dest = stackalloc byte[28];
         WsHandshake.ComputeAcceptKey(ReadOnlySpan<byte>.Empty, dest);
      }).Throws<ArgumentException>();

      // 2. KeepAliveInterval = TimeSpan.Zero (disabled) + DisconnectAsync cancels SessionClosedToken
      var noKeepAliveOpts = new WsTransportOptions
      {
         Path = "/noping",
         KeepAliveInterval = TimeSpan.Zero
      };

      await using (var listener = new WsNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), noKeepAliveOpts))
      await using (var client = new WsNetworkClient(noKeepAliveOpts))
      {
         await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

         var connectRes = await client.ConnectAsync(listener.LocalAddress, cts.Token);
         await Assert.That(connectRes.Failed).IsFalse();
         var acceptRes = await listener.AcceptSessionAsync(cts.Token);
         await Assert.That(acceptRes.Failed).IsFalse();

         var clientSession = connectRes.Success!;
         await using var serverSession = acceptRes.Success!;

         var cStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
         var sStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

         var msg = "NoKeepAlivePing"u8.ToArray();
         await cStream.Transport.Output.WriteAsync(msg, cts.Token);
         await cStream.Transport.Output.FlushAsync(cts.Token);
         var rx = await ReadExactAsync(sStream.Transport.Input, msg.Length, cts.Token);
         await Assert.That(rx).IsEquivalentTo(msg);

         var closedToken = clientSession.SessionClosedToken;
         await Assert.That(closedToken.IsCancellationRequested).IsFalse();

         await client.DisconnectAsync(cts.Token);
         await Assert.That(closedToken.IsCancellationRequested).IsTrue();
         await Assert.That(client.IsConnected).IsFalse();
      }

      // 3. WsEndpointExtensions.UseWebSocket & WsClientExtensions.UseWebSocket end-to-end
      var port = GetFreeTcpLoopbackPort();
      var endPoint = new IPEndPoint(IPAddress.Loopback, port);
      var reqBytes = "HostingWsRequest"u8.ToArray();
      var respBytes = "HostingWsReply"u8.ToArray();
      var clientReceivedReply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      var server = NetworkServerBuilder.Create()
         .ConfigureServers(endpoints =>
         {
            endpoints.Listen(endPoint, ep =>
            {
               ep.UseWebSocket(opts =>
                 {
                    opts.Path = "/hosted-ws";
                    opts.KeepAliveInterval = TimeSpan.Zero;
                 })
                 .OnSession(async session =>
                 {
                    var stream = (await session.AcceptStreamAsync(cts.Token)).Success!;
                    var received = await ReadExactAsync(stream.Transport.Input, reqBytes.Length, cts.Token);
                    if (received.SequenceEqual(reqBytes))
                    {
                       await stream.Transport.Output.WriteAsync(respBytes, cts.Token);
                       await stream.Transport.Output.FlushAsync(cts.Token);
                       await clientReceivedReply.Task.WaitAsync(cts.Token);
                    }
                 });
            });
         })
         .Build();

      await server.StartAsync(cts.Token);
      try
      {
         var clientBuilder = NetworkClientBuilder.Create()
            .UseWebSocket(opts =>
            {
               opts.Path = "/hosted-ws";
               opts.KeepAliveInterval = TimeSpan.Zero;
            });

         var connectRes = await clientBuilder.ConnectAsync(endPoint, cts.Token);
         await Assert.That(connectRes.Failed).IsFalse();

         await using var session = connectRes.Success!;
         var stream = (await session.OpenStreamAsync(ct: cts.Token)).Success!;

         await stream.Transport.Output.WriteAsync(reqBytes, cts.Token);
         await stream.Transport.Output.FlushAsync(cts.Token);

         var reply = await ReadExactAsync(stream.Transport.Input, respBytes.Length, cts.Token);
         clientReceivedReply.TrySetResult();
         await Assert.That(reply).IsEquivalentTo(respBytes);
      }
      finally
      {
         clientReceivedReply.TrySetResult();
         await server.StopAsync();
      }
   }
}
