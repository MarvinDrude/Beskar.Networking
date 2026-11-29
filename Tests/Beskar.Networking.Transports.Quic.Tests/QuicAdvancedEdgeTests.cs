using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Quic;
using System.Net.Security;
using System.Net.Sockets;
using Beskar.Networking.Abstractions.Enums;
using Beskar.Networking.Transports.Common.Hosting;
using Beskar.Networking.Transports.Quic.Extensions;

namespace Beskar.Networking.Transports.Quic.Tests;

[NotInParallel]
public class QuicAdvancedEdgeTests
{
   private static QuicTransportOptions CreateDefaultOptions(string alpn = "beskar-quic") => new()
   {
      AlpnProtocol = alpn,
      SslClientOptions = new SslClientAuthenticationOptions
      {
         ApplicationProtocols = [new SslApplicationProtocol(alpn)],
         RemoteCertificateValidationCallback = (_, _, _, _) => true
      }
   };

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

   private static async Task<(byte[] Data, bool SawEof)> ReadAllUntilCompletedAsync(PipeReader reader, CancellationToken ct)
   {
      using var ms = new MemoryStream();
      var sawEof = false;

      while (true)
      {
         var result = await reader.ReadAsync(ct);
         var buffer = result.Buffer;
         foreach (var segment in buffer)
         {
            ms.Write(segment.Span);
         }

         reader.AdvanceTo(buffer.End);

         if (result.IsCompleted)
         {
            sawEof = true;
            break;
         }
      }

      return (ms.ToArray(), sawEof);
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

   private static int GetFreeUdpLoopbackPort()
   {
      using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
      socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
      return ((IPEndPoint)socket.LocalEndPoint!).Port;
   }

   [Test]
   public async Task Quic_UnidirectionalStreamsBothDirections_AndServerInitiatedBidirectionalStream()
   {
      if (!QuicConnection.IsSupported || !QuicListener.IsSupported)
      {
         return;
      }

      var options = CreateDefaultOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new QuicNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client = new QuicNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connectResult = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connectResult.Failed).IsFalse();
      var acceptResult = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptResult.Failed).IsFalse();

      await using var clientSession = connectResult.Success!;
      await using var serverSession = acceptResult.Success!;

      await Assert.That(clientSession.IsSupportingMultiplexing).IsTrue();
      await Assert.That(clientSession.IsSupportingUnidirectional).IsTrue();

      // 1. Client -> Server unidirectional stream
      var c2sUniResult = await clientSession.OpenStreamAsync(NetworkStreamDirection.Unidirectional, cts.Token);
      await Assert.That(c2sUniResult.Failed).IsFalse();
      var c2sUni = c2sUniResult.Success!;
      await Assert.That(c2sUni.Direction).IsEqualTo(NetworkStreamDirection.Unidirectional);

      var c2sPayload = "Client->Server Unidirectional Payload"u8.ToArray();
      await c2sUni.Transport.Output.WriteAsync(c2sPayload, cts.Token);
      await c2sUni.Transport.Output.FlushAsync(cts.Token);

      var sInboundUniResult = await serverSession.AcceptStreamAsync(cts.Token);
      await Assert.That(sInboundUniResult.Failed).IsFalse();
      await using var sInboundUni = sInboundUniResult.Success!;
      await Assert.That(sInboundUni.Direction).IsEqualTo(NetworkStreamDirection.Unidirectional);

      // Disposing write-side completes writes and delivers EOF to reader
      await c2sUni.DisposeAsync();

      var (sRxData, sSawEof) = await ReadAllUntilCompletedAsync(sInboundUni.Transport.Input, cts.Token);
      await Assert.That(sRxData).IsEquivalentTo(c2sPayload);
      await Assert.That(sSawEof).IsTrue();

      // 2. Server -> Client unidirectional stream
      var s2cUniResult = await serverSession.OpenStreamAsync(NetworkStreamDirection.Unidirectional, cts.Token);
      await Assert.That(s2cUniResult.Failed).IsFalse();
      var s2cUni = s2cUniResult.Success!;
      await Assert.That(s2cUni.Direction).IsEqualTo(NetworkStreamDirection.Unidirectional);

      var s2cPayload = "Server->Client Unidirectional Payload"u8.ToArray();
      await s2cUni.Transport.Output.WriteAsync(s2cPayload, cts.Token);
      await s2cUni.Transport.Output.FlushAsync(cts.Token);

      var cInboundUniResult = await clientSession.AcceptStreamAsync(cts.Token);
      await Assert.That(cInboundUniResult.Failed).IsFalse();
      await using var cInboundUni = cInboundUniResult.Success!;
      await Assert.That(cInboundUni.Direction).IsEqualTo(NetworkStreamDirection.Unidirectional);

      await s2cUni.DisposeAsync();

      var (cRxData, cSawEof) = await ReadAllUntilCompletedAsync(cInboundUni.Transport.Input, cts.Token);
      await Assert.That(cRxData).IsEquivalentTo(s2cPayload);
      await Assert.That(cSawEof).IsTrue();

      // 3. Server-initiated bidirectional stream accepted by client
      var sBidiResult = await serverSession.OpenStreamAsync(NetworkStreamDirection.Bidirectional, cts.Token);
      await Assert.That(sBidiResult.Failed).IsFalse();
      await using var sBidi = sBidiResult.Success!;
      await Assert.That(sBidi.Direction).IsEqualTo(NetworkStreamDirection.Bidirectional);

      var serverInitMsg = "ServerInitiatedBidi"u8.ToArray();
      await sBidi.Transport.Output.WriteAsync(serverInitMsg, cts.Token);
      await sBidi.Transport.Output.FlushAsync(cts.Token);

      var cBidiResult = await clientSession.AcceptStreamAsync(cts.Token);
      await Assert.That(cBidiResult.Failed).IsFalse();
      await using var cBidi = cBidiResult.Success!;
      await Assert.That(cBidi.Direction).IsEqualTo(NetworkStreamDirection.Bidirectional);

      var clientRxBidi = await ReadExactAsync(cBidi.Transport.Input, serverInitMsg.Length, cts.Token);
      await Assert.That(clientRxBidi).IsEquivalentTo(serverInitMsg);

      var clientReplyBidi = "ClientBidiReply"u8.ToArray();
      await cBidi.Transport.Output.WriteAsync(clientReplyBidi, cts.Token);
      await cBidi.Transport.Output.FlushAsync(cts.Token);

      var serverRxBidi = await ReadExactAsync(sBidi.Transport.Input, clientReplyBidi.Length, cts.Token);
      await Assert.That(serverRxBidi).IsEquivalentTo(clientReplyBidi);
   }

   [Test]
   public async Task Quic_LargePayloadsWithGetSpan_AndDisposeAsyncDrainsBufferedWritesBeforeCompleteWrites()
   {
      if (!QuicConnection.IsSupported || !QuicListener.IsSupported)
      {
         return;
      }

      var options = CreateDefaultOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));

      await using var listener = new QuicNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client = new QuicNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connectResult = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      var acceptResult = await listener.AcceptSessionAsync(cts.Token);
      await using var clientSession = connectResult.Success!;
      await using var serverSession = acceptResult.Success!;

      // 1. 64KB single GetSpan + multi-GetSpan before flush
      await using (var cStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!)
      {
         const int size64K = 65536;
         var payload64K = new byte[size64K];
         Random.Shared.NextBytes(payload64K);

         // Write in two GetSpan calls (16KB + 48KB) before a single FlushAsync
         var span1 = cStream.Transport.Output.GetSpan(16384);
         payload64K.AsSpan(0, 16384).CopyTo(span1);
         cStream.Transport.Output.Advance(16384);

         var span2 = cStream.Transport.Output.GetSpan(49152);
         payload64K.AsSpan(16384, 49152).CopyTo(span2);
         cStream.Transport.Output.Advance(49152);

         var flushTask = cStream.Transport.Output.FlushAsync(cts.Token).AsTask();
         await using var sStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

         var readTask = ReadExactAsync(sStream.Transport.Input, size64K, cts.Token);
         await flushTask;
         var received = await readTask;
         await Assert.That(received).IsEquivalentTo(payload64K);
      }

      // 2. Verify DisposeAsync() drains buffered writes before CompleteWrites()
      var drainPayload = new byte[32768];
      Random.Shared.NextBytes(drainPayload);

      var drainClientStream = (await clientSession.OpenStreamAsync(NetworkStreamDirection.Unidirectional, cts.Token)).Success!;
      var drainSpan = drainClientStream.Transport.Output.GetSpan(drainPayload.Length);
      drainPayload.CopyTo(drainSpan);
      drainClientStream.Transport.Output.Advance(drainPayload.Length);
      await drainClientStream.Transport.Output.FlushAsync(cts.Token);

      // Immediately dispose without waiting for server to read first
      var disposeTask = drainClientStream.DisposeAsync().AsTask();

      await using var drainServerStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;
      var (receivedDrain, sawEof) = await ReadAllUntilCompletedAsync(drainServerStream.Transport.Input, cts.Token);
      await disposeTask.WaitAsync(cts.Token);

      await Assert.That(receivedDrain).IsEquivalentTo(drainPayload);
      await Assert.That(sawEof).IsTrue();
   }

   [Test]
   public async Task Quic_SessionStats_AccumulateAcrossDisposedAndActiveStreamLifecycles()
   {
      if (!QuicConnection.IsSupported || !QuicListener.IsSupported)
      {
         return;
      }

      var options = CreateDefaultOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new QuicNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client = new QuicNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connectResult = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      var acceptResult = await listener.AcceptSessionAsync(cts.Token);
      await using var clientSession = connectResult.Success!;
      await using var serverSession = acceptResult.Success!;

      // Stream 1: transfer N bytes then dispose
      var payload1 = "FirstStreamPayload-12345"u8.ToArray(); // 24 bytes
      var cs1 = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
      await cs1.Transport.Output.WriteAsync(payload1, cts.Token);
      await cs1.Transport.Output.FlushAsync(cts.Token);

      var ss1 = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;
      var rx1 = await ReadExactAsync(ss1.Transport.Input, payload1.Length, cts.Token);
      await Assert.That(rx1).IsEquivalentTo(payload1);

      await cs1.DisposeAsync();
      await ss1.DisposeAsync();

      await Assert.That(clientSession.ActiveStreams).IsEmpty();
      await Assert.That(serverSession.ActiveStreams).IsEmpty();
      await Assert.That(clientSession.Stats.BytesSent).IsEqualTo(payload1.Length);
      await Assert.That(serverSession.Stats.BytesReceived).IsEqualTo(payload1.Length);
      await Assert.That(clientSession.Stats.LastSentTimestamp).IsNotNull();
      await Assert.That(serverSession.Stats.LastReceivedTimestamp).IsNotNull();

      // Stream 2: transfer M bytes while active
      var payload2 = "SecondStreamPayload-ABCDEFGHIJ"u8.ToArray(); // 30 bytes
      await using var cs2 = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
      await cs2.Transport.Output.WriteAsync(payload2, cts.Token);
      await cs2.Transport.Output.FlushAsync(cts.Token);

      await using var ss2 = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;
      var rx2 = await ReadExactAsync(ss2.Transport.Input, payload2.Length, cts.Token);
      await Assert.That(rx2).IsEquivalentTo(payload2);

      var expectedTotal = payload1.Length + payload2.Length;
      await Assert.That(clientSession.Stats.BytesSent).IsEqualTo(expectedTotal);
      await Assert.That(serverSession.Stats.BytesReceived).IsEqualTo(expectedTotal);
      await Assert.That(clientSession.SessionStats.StreamsOpened).IsEqualTo(2);
      await Assert.That(serverSession.SessionStats.StreamsAccepted).IsEqualTo(2);
   }

   [Test]
   public async Task Quic_AlpnMismatch_CertRejection_AndCustomServerCertWithKeepAlive()
   {
      if (!QuicConnection.IsSupported || !QuicListener.IsSupported)
      {
         return;
      }

      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
      using var customCert = CertificateUtility.GenerateSelfSignedCertificate();

      var serverOptions = new QuicTransportOptions
      {
         AlpnProtocol = "proto-a",
         KeepAliveInterval = TimeSpan.FromMilliseconds(200),
         HandshakeTimeout = TimeSpan.FromSeconds(3),
         SslServerOptions = new SslServerAuthenticationOptions
         {
            ServerCertificate = customCert
         }
      };

      await using var listener = new QuicNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), serverOptions);
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      // 1. ALPN mismatch ("proto-a" vs "proto-b") returns Failed
      var mismatchClientOptions = new QuicTransportOptions
      {
         AlpnProtocol = "proto-b",
         HandshakeTimeout = TimeSpan.FromSeconds(2),
         SslClientOptions = new SslClientAuthenticationOptions
         {
            RemoteCertificateValidationCallback = (_, _, _, _) => true
         }
      };
      await using (var mismatchClient = new QuicNetworkClient(mismatchClientOptions))
      {
         var mismatchResult = await mismatchClient.ConnectAsync(listener.LocalAddress, cts.Token);
         await Assert.That(mismatchResult.Failed).IsTrue();
         await Assert.That(mismatchClient.IsConnected).IsFalse();
      }

      // 2. RemoteCertificateValidationCallback returning false returns Failed
      var rejectCertOptions = new QuicTransportOptions
      {
         AlpnProtocol = "proto-a",
         HandshakeTimeout = TimeSpan.FromSeconds(2),
         SslClientOptions = new SslClientAuthenticationOptions
         {
            RemoteCertificateValidationCallback = (_, _, _, _) => false
         }
      };
      await using (var rejectClient = new QuicNetworkClient(rejectCertOptions))
      {
         var rejectResult = await rejectClient.ConnectAsync(listener.LocalAddress, cts.Token);
         await Assert.That(rejectResult.Failed).IsTrue();
         await Assert.That(rejectClient.IsConnected).IsFalse();
      }

      // 3. Valid custom cert + KeepAliveInterval succeeds and exposes Thumbprint & CipherSuite
      var validClientOptions = new QuicTransportOptions
      {
         AlpnProtocol = "proto-a",
         KeepAliveInterval = TimeSpan.FromMilliseconds(200),
         SslClientOptions = new SslClientAuthenticationOptions
         {
            RemoteCertificateValidationCallback = (_, _, _, _) => true
         }
      };
      await using var validClient = new QuicNetworkClient(validClientOptions);
      var connectResult = await validClient.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connectResult.Failed).IsFalse();
      await using var clientSession = connectResult.Success!;

      // Drain any failed accept error results from the earlier rejected handshakes until the valid session arrives
      QuicNetworkSession? serverSession = null;
      while (serverSession is null)
      {
         var accept = await listener.AcceptSessionAsync(cts.Token);
         if (!accept.Failed)
         {
            serverSession = (QuicNetworkSession)accept.Success!;
         }
      }

      await using (serverSession)
      {
         await Assert.That(clientSession.SecurityInfo.IsEncrypted).IsTrue();
         await Assert.That(clientSession.SecurityInfo.RemoteCertificate).IsNotNull();
         await Assert.That(clientSession.SecurityInfo.RemoteCertificate!.GetCertHashString())
            .IsEqualTo(customCert.Thumbprint);
         await Assert.That(clientSession.SecurityInfo.CipherSuite).IsNotNull();
         await Assert.That(clientSession.SecurityInfo.CipherSuite!).IsNotEmpty();
      }
   }

   [Test]
   public async Task Quic_IdleTimeout_ClosesIdleSessionAndCancelsSessionClosedToken()
   {
      if (!QuicConnection.IsSupported || !QuicListener.IsSupported)
      {
         return;
      }

      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
      var options = new QuicTransportOptions
      {
         IdleTimeout = TimeSpan.FromMilliseconds(500),
         KeepAliveInterval = null,
         SslClientOptions = new SslClientAuthenticationOptions
         {
            ApplicationProtocols = [new SslApplicationProtocol("beskar-quic")],
            RemoteCertificateValidationCallback = (_, _, _, _) => true
         }
      };

      await using var listener = new QuicNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client = new QuicNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connectResult = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connectResult.Failed).IsFalse();
      var acceptResult = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptResult.Failed).IsFalse();

      await using var clientSession = connectResult.Success!;
      await using var serverSession = acceptResult.Success!;

      await Assert.That(clientSession.SessionClosedToken.IsCancellationRequested).IsFalse();
      await Assert.That(serverSession.SessionClosedToken.IsCancellationRequested).IsFalse();

      // Remain completely idle; MsQuic closes the connection after IdleTimeout (~500ms)
      await WaitForCancellationAsync(clientSession.SessionClosedToken, TimeSpan.FromSeconds(5));
      await WaitForCancellationAsync(serverSession.SessionClosedToken, TimeSpan.FromSeconds(5));

      await Assert.That(clientSession.SessionClosedToken.IsCancellationRequested).IsTrue();
      await Assert.That(serverSession.SessionClosedToken.IsCancellationRequested).IsTrue();
      await Assert.That(client.IsConnected).IsFalse();
   }

   [Test]
   public async Task Quic_DisposedSession_SameClientReconnect_NonIpEndPoint_AndListenerLifecycle()
   {
      if (!QuicConnection.IsSupported || !QuicListener.IsSupported)
      {
         return;
      }

      var options = CreateDefaultOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      // 1. BindAsync with non-IPEndPoint (DnsEndPoint) fails
      await using (var badListener = new QuicNetworkListener(new DnsEndPoint("localhost", 5000), options))
      {
         var badBind = await badListener.BindAsync(cts.Token);
         await Assert.That(badBind.Failed).IsTrue();
         await Assert.That(badListener.IsBound).IsFalse();
      }

      // 2. AcceptSessionAsync before BindAsync fails & pending AcceptSessionAsync unblocks on UnbindAsync
      await using var listener = new QuicNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      var preBindAccept = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(preBindAccept.Failed).IsTrue();

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
      var pendingAccept = listener.AcceptSessionAsync(cts.Token).AsTask();
      await Task.Delay(50, cts.Token);
      await Assert.That(pendingAccept.IsCompleted).IsFalse();

      await listener.UnbindAsync(cts.Token);
      var unblocked = await pendingAccept.WaitAsync(cts.Token);
      await Assert.That(unblocked.Failed).IsTrue();

      // Re-bind for session disposal and same-client reconnect tests
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
      await using var client = new QuicNetworkClient(options);

      var conn1 = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(conn1.Failed).IsFalse();
      var server1 = (await listener.AcceptSessionAsync(cts.Token)).Success!;

      var oldSession = conn1.Success!;
      var oldClosedToken = oldSession.SessionClosedToken;
      await Assert.That(client.Stats.ConnectionsEstablished).IsEqualTo(1);
      await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(0);

      // Same-client reconnect disposes oldSession
      var conn2 = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(conn2.Failed).IsFalse();
      var server2 = (await listener.AcceptSessionAsync(cts.Token)).Success!;

      var newSession = conn2.Success!;
      await Assert.That(oldClosedToken.IsCancellationRequested).IsTrue();
      await Assert.That(newSession.Id).IsNotEqualTo(oldSession.Id);
      await Assert.That(client.Stats.ConnectionsEstablished).IsEqualTo(2);
      await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(1);

      // Disposed QuicNetworkSession throws ObjectDisposedException
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await oldSession.OpenStreamAsync(ct: cts.Token));
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await oldSession.AcceptStreamAsync(cts.Token));

      await server1.DisposeAsync();
      await server2.DisposeAsync();
      await client.DisconnectAsync(cts.Token);
      await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(2);
   }

   [Test]
   public async Task Quic_IPv6Loopback_AndHostingExtensionsUseQuicEndToEnd()
   {
      if (!QuicConnection.IsSupported || !QuicListener.IsSupported)
      {
         return;
      }

      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      // 1. IPv6 loopback ([::1]:0) end-to-end
      if (Socket.OSSupportsIPv6)
      {
         var v6Options = CreateDefaultOptions();
         await using var v6Listener = new QuicNetworkListener(new IPEndPoint(IPAddress.IPv6Loopback, 0), v6Options);
         await using var v6Client = new QuicNetworkClient(v6Options);

         await Assert.That((await v6Listener.BindAsync(cts.Token)).Failed).IsFalse();
         var boundV6 = v6Listener.LocalAddress as IPEndPoint;
         await Assert.That(boundV6).IsNotNull();
         await Assert.That(boundV6!.AddressFamily).IsEqualTo(AddressFamily.InterNetworkV6);

         var cRes = await v6Client.ConnectAsync(boundV6, cts.Token);
         await Assert.That(cRes.Failed).IsFalse();
         var sRes = await v6Listener.AcceptSessionAsync(cts.Token);
         await Assert.That(sRes.Failed).IsFalse();

         await using var cSession = cRes.Success!;
         await using var sSession = sRes.Success!;

         await using var cStream = (await cSession.OpenStreamAsync(ct: cts.Token)).Success!;
         var req = "QUIC-IPv6-Req"u8.ToArray();
         await cStream.Transport.Output.WriteAsync(req, cts.Token);
         await cStream.Transport.Output.FlushAsync(cts.Token);

         await using var sStream = (await sSession.AcceptStreamAsync(cts.Token)).Success!;
         var rxReq = await ReadExactAsync(sStream.Transport.Input, req.Length, cts.Token);
         await Assert.That(rxReq).IsEquivalentTo(req);

         var resp = "QUIC-IPv6-Resp"u8.ToArray();
         await sStream.Transport.Output.WriteAsync(resp, cts.Token);
         await sStream.Transport.Output.FlushAsync(cts.Token);

         var rxResp = await ReadExactAsync(cStream.Transport.Input, resp.Length, cts.Token);
         await Assert.That(rxResp).IsEquivalentTo(resp);
      }

      // 2. QuicEndpointExtensions.UseQuic & QuicClientExtensions.UseQuic hosting extensions end-to-end
      var port = GetFreeUdpLoopbackPort();
      var endPoint = new IPEndPoint(IPAddress.Loopback, port);
      var expectedReq = "HostingQuicRequest"u8.ToArray();
      var expectedReply = "HostingQuicReply"u8.ToArray();
      var sessionHandlerInvoked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var clientReceivedReply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      var server = NetworkServerBuilder.Create()
         .ConfigureServers(endpoints =>
         {
            endpoints.Listen(endPoint, ep =>
            {
               ep.UseQuic(opts => opts.AlpnProtocol = "beskar-hosting-quic")
                 .ConfigurePipeline(p =>
                 {
                    p.Use(async (pipe, next) =>
                    {
                       var rx = await ReadExactAsync(pipe.Input, expectedReq.Length, cts.Token);
                       if (rx.SequenceEqual(expectedReq))
                       {
                          await pipe.Output.WriteAsync(expectedReply, cts.Token);
                          await pipe.Output.FlushAsync(cts.Token);
                       }

                       await next();
                    });
                 })
                 .OnSession(async _ =>
                 {
                    sessionHandlerInvoked.TrySetResult();
                    await clientReceivedReply.Task.WaitAsync(cts.Token);
                 });
            });
         })
         .Build();

      await server.StartAsync(cts.Token);
      try
      {
         var clientBuilder = NetworkClientBuilder.Create()
            .UseQuic(opts =>
            {
               opts.AlpnProtocol = "beskar-hosting-quic";
               opts.SslClientOptions = new SslClientAuthenticationOptions
               {
                  RemoteCertificateValidationCallback = (_, _, _, _) => true
               };
            });

         var connectResult = await clientBuilder.ConnectAsync(endPoint, cts.Token);
         await Assert.That(connectResult.Failed).IsFalse();

         await using var session = connectResult.Success!;
         await using var stream = (await session.OpenStreamAsync(ct: cts.Token)).Success!;

         await stream.Transport.Output.WriteAsync(expectedReq, cts.Token);
         await stream.Transport.Output.FlushAsync(cts.Token);

         var reply = await ReadExactAsync(stream.Transport.Input, expectedReply.Length, cts.Token);
         clientReceivedReply.TrySetResult();
         await Assert.That(reply).IsEquivalentTo(expectedReply);

         await sessionHandlerInvoked.Task.WaitAsync(cts.Token);
      }
      finally
      {
         clientReceivedReply.TrySetResult();
         await server.StopAsync();
      }
   }
}
