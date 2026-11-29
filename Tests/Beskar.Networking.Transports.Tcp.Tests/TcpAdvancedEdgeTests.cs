using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Reflection;
using Beskar.Networking.Abstractions.Enums;
using Beskar.Networking.Abstractions.Interfaces;
using Beskar.Networking.Abstractions.Telemetry;
using Beskar.Networking.Transports.Common.Hosting;
using Beskar.Networking.Transports.Common.Streams;
using Beskar.Networking.Transports.Quic;
using Beskar.Networking.Transports.Tcp.Extensions;

namespace Beskar.Networking.Transports.Tcp.Tests;

[NotInParallel]
public class TcpAdvancedEdgeTests
{
   private static readonly FieldInfo SessionConnectionField =
      typeof(TcpNetworkSession).GetField("_connection", BindingFlags.NonPublic | BindingFlags.Instance)!;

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

   private static int GetFreeTcpLoopbackPort()
   {
      using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
      socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
      return ((IPEndPoint)socket.LocalEndPoint!).Port;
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
   public async Task Tcp_ForceStreamBased_BidirectionalRemoteDisconnectAndPoolReuse()
   {
      var options = new TcpTransportOptions
      {
         UseSsl = false,
         ForceStreamBased = true
      };
      options.StreamOptions.IoQueueCount = 1;

      await Assert.That(options.IsStreamBased).IsTrue();

      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
      await using var listener = new TcpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client = new TcpNetworkClient(options);

      var bindResult = await listener.BindAsync(cts.Token);
      await Assert.That(bindResult.Failed).IsFalse();

      // Connection 1
      var connectResult1 = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connectResult1.Failed).IsFalse();

      var acceptResult1 = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptResult1.Failed).IsFalse();

      var clientSession1 = connectResult1.Success!;
      var serverSession1 = acceptResult1.Success!;

      await Assert.That(clientSession1.SecurityInfo.IsEncrypted).IsFalse();
      await Assert.That(serverSession1.SecurityInfo.IsEncrypted).IsFalse();

      var serverConn1 = SessionConnectionField.GetValue(serverSession1);
      var clientConn1 = SessionConnectionField.GetValue(clientSession1);
      await Assert.That(serverConn1).IsTypeOf<StreamConnection>();
      await Assert.That(clientConn1).IsTypeOf<StreamConnection>();

      var clientStream1 = (await clientSession1.OpenStreamAsync(ct: cts.Token)).Success!;
      var serverStream1 = (await serverSession1.AcceptStreamAsync(cts.Token)).Success!;

      // Bidirectional exchange
      var c2s = "ForceStream-ClientToServer"u8.ToArray();
      await clientStream1.Transport.Output.WriteAsync(c2s, cts.Token);
      await clientStream1.Transport.Output.FlushAsync(cts.Token);
      var receivedC2s = await ReadExactAsync(serverStream1.Transport.Input, c2s.Length, cts.Token);
      await Assert.That(receivedC2s).IsEquivalentTo(c2s);

      var s2c = "ForceStream-ServerToClient"u8.ToArray();
      await serverStream1.Transport.Output.WriteAsync(s2c, cts.Token);
      await serverStream1.Transport.Output.FlushAsync(cts.Token);
      var receivedS2c = await ReadExactAsync(clientStream1.Transport.Input, s2c.Length, cts.Token);
      await Assert.That(receivedS2c).IsEquivalentTo(s2c);

      // Remote disconnect cancels client SessionClosedToken
      var clientClosedToken1 = clientSession1.SessionClosedToken;
      await Assert.That(clientClosedToken1.IsCancellationRequested).IsFalse();

      await serverSession1.DisposeAsync();
      await WaitForCancellationAsync(clientClosedToken1, TimeSpan.FromSeconds(5));
      await Assert.That(clientClosedToken1.IsCancellationRequested).IsTrue();
      await Assert.That(client.IsConnected).IsFalse();

      // Dispose client session to return its StreamConnection to the pool
      await clientSession1.DisposeAsync();

      // Connection 2: verify pooled StreamConnection instances are reused on both sides
      var connectResult2 = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connectResult2.Failed).IsFalse();

      var acceptResult2 = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptResult2.Failed).IsFalse();

      var clientSession2 = connectResult2.Success!;
      var serverSession2 = acceptResult2.Success!;

      var serverConn2 = SessionConnectionField.GetValue(serverSession2);
      var clientConn2 = SessionConnectionField.GetValue(clientSession2);

      await Assert.That(ReferenceEquals(serverConn1, serverConn2)).IsTrue();
      await Assert.That(ReferenceEquals(clientConn1, clientConn2)).IsTrue();

      var clientStream2 = (await clientSession2.OpenStreamAsync(ct: cts.Token)).Success!;
      var serverStream2 = (await serverSession2.AcceptStreamAsync(cts.Token)).Success!;

      var payload2 = "ReusedStreamConnectionPayload"u8.ToArray();
      await clientStream2.Transport.Output.WriteAsync(payload2, cts.Token);
      await clientStream2.Transport.Output.FlushAsync(cts.Token);
      var received2 = await ReadExactAsync(serverStream2.Transport.Input, payload2.Length, cts.Token);
      await Assert.That(received2).IsEquivalentTo(payload2);

      await clientSession2.DisposeAsync();
      await serverSession2.DisposeAsync();
   }

   [Test]
   public async Task Tcp_IPv6Loopback_BidirectionalExchangeSucceeds()
   {
      if (!Socket.OSSupportsIPv6)
      {
         return;
      }

      var options = new TcpTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
      await using var listener = new TcpNetworkListener(new IPEndPoint(IPAddress.IPv6Loopback, 0), options);
      await using var client = new TcpNetworkClient(options);

      var bindResult = await listener.BindAsync(cts.Token);
      await Assert.That(bindResult.Failed).IsFalse();

      var boundEndPoint = listener.LocalAddress as IPEndPoint;
      await Assert.That(boundEndPoint).IsNotNull();
      await Assert.That(boundEndPoint!.AddressFamily).IsEqualTo(AddressFamily.InterNetworkV6);
      await Assert.That(boundEndPoint.Port).IsGreaterThan(0);

      var connectResult = await client.ConnectAsync(boundEndPoint, cts.Token);
      await Assert.That(connectResult.Failed).IsFalse();

      var acceptResult = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptResult.Failed).IsFalse();

      await using var clientSession = connectResult.Success!;
      await using var serverSession = acceptResult.Success!;

      var clientStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
      var serverStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

      var req = "Hello over IPv6!"u8.ToArray();
      await clientStream.Transport.Output.WriteAsync(req, cts.Token);
      await clientStream.Transport.Output.FlushAsync(cts.Token);
      var serverRx = await ReadExactAsync(serverStream.Transport.Input, req.Length, cts.Token);
      await Assert.That(serverRx).IsEquivalentTo(req);

      var resp = "Reply over IPv6!"u8.ToArray();
      await serverStream.Transport.Output.WriteAsync(resp, cts.Token);
      await serverStream.Transport.Output.FlushAsync(cts.Token);
      var clientRx = await ReadExactAsync(clientStream.Transport.Input, resp.Length, cts.Token);
      await Assert.That(clientRx).IsEquivalentTo(resp);
   }

   [Test]
   public async Task Tcp_SslClientMissingOptions_ReturnsFailedWithExpectedMessage()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
      var serverOptions = new TcpTransportOptions { UseSsl = false };
      await using var listener = new TcpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), serverOptions);
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var clientOptions = new TcpTransportOptions
      {
         UseSsl = true,
         SslClientOptions = null
      };
      clientOptions.StreamOptions.SslClientOptions = null;

      await using var client = new TcpNetworkClient(clientOptions);
      var connectResult = await client.ConnectAsync(listener.LocalAddress, cts.Token);

      await Assert.That(connectResult.Failed).IsTrue();
      await Assert.That(connectResult.Error.Message).IsEqualTo("SSL client authentication options are missing.");
      await Assert.That(client.IsConnected).IsFalse();
   }

   [Test]
   public async Task Tcp_SslServerMissingOptions_AcceptReturnsFailedWithExpectedMessage()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
      var serverOptions = new TcpTransportOptions
      {
         UseSsl = true,
         SslServerOptions = null
      };
      serverOptions.StreamOptions.SslServerOptions = null;

      await using var listener = new TcpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), serverOptions);
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      using var rawClient = new TcpClient();
      await rawClient.ConnectAsync(IPAddress.Loopback, ((IPEndPoint)listener.LocalAddress).Port, cts.Token);

      var acceptResult = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptResult.Failed).IsTrue();
      await Assert.That(acceptResult.Error.Message).IsEqualTo("SSL server authentication options are missing.");
   }

   [Test]
   public async Task Tcp_SslFallbackToStreamOptions_SucceedsEndToEnd()
   {
      using var certificate = CertificateUtility.GenerateSelfSignedCertificate();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

      var options = new TcpTransportOptions
      {
         UseSsl = true,
         SslServerOptions = null,
         SslClientOptions = null
      };
      options.StreamOptions.SslServerOptions = new SslServerAuthenticationOptions
      {
         ServerCertificate = certificate,
         ClientCertificateRequired = false
      };
      options.StreamOptions.SslClientOptions = new SslClientAuthenticationOptions
      {
         TargetHost = "localhost",
         RemoteCertificateValidationCallback = (_, _, _, _) => true
      };

      await using var listener = new TcpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client = new TcpNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connectResult = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connectResult.Failed).IsFalse();

      var acceptResult = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptResult.Failed).IsFalse();

      await using var clientSession = connectResult.Success!;
      await using var serverSession = acceptResult.Success!;

      await Assert.That(clientSession.SecurityInfo.IsEncrypted).IsTrue();
      await Assert.That(serverSession.SecurityInfo.IsEncrypted).IsTrue();

      var clientStream = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
      var serverStream = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;

      var payload = "StreamOptions-SSL-Fallback"u8.ToArray();
      await clientStream.Transport.Output.WriteAsync(payload, cts.Token);
      await clientStream.Transport.Output.FlushAsync(cts.Token);

      var received = await ReadExactAsync(serverStream.Transport.Input, payload.Length, cts.Token);
      await Assert.That(received).IsEquivalentTo(payload);
   }

   [Test]
   public async Task Tcp_RealServerSslHandshakeTimeout_AbortsStallingClientCleanly()
   {
      using var certificate = CertificateUtility.GenerateSelfSignedCertificate();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

      long tlsFailures = 0;
      using var meterListener = new MeterListener();
      meterListener.InstrumentPublished = (instrument, listener) =>
      {
         if (instrument.Meter.Name == TransportMetrics.MeterName)
         {
            listener.EnableMeasurementEvents(instrument);
         }
      };
      meterListener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
      {
         if (instrument.Name == "beskar.transport.tls.handshake.failures")
         {
            Interlocked.Add(ref tlsFailures, measurement);
         }
      });
      meterListener.Start();

      var options = new TcpTransportOptions
      {
         UseSsl = true,
         SslHandshakeTimeout = TimeSpan.FromMilliseconds(150),
         SslServerOptions = new SslServerAuthenticationOptions
         {
            ServerCertificate = certificate,
            ClientCertificateRequired = false
         },
         SslClientOptions = new SslClientAuthenticationOptions
         {
            TargetHost = "localhost",
            RemoteCertificateValidationCallback = (_, _, _, _) => true
         }
      };

      await using var listener = new TcpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var port = ((IPEndPoint)listener.LocalAddress).Port;
      var sw = Stopwatch.StartNew();

      using (var stallingClient = new TcpClient())
      {
         await stallingClient.ConnectAsync(IPAddress.Loopback, port, cts.Token);
         await using var rawStream = stallingClient.GetStream();

         // Do not send ClientHello; wait for server timeout to close the socket
         var buf = new byte[16];
         var closedCleanly = false;
         try
         {
            var read = await rawStream.ReadAsync(buf, cts.Token);
            closedCleanly = read == 0;
         }
         catch (IOException)
         {
            closedCleanly = true;
         }

         sw.Stop();
         await Assert.That(closedCleanly).IsTrue();
         await Assert.That(sw.Elapsed).IsLessThan(TimeSpan.FromSeconds(3));
      }

      await Assert.That(Volatile.Read(ref tlsFailures)).IsGreaterThanOrEqualTo(1);

      // Listener remains healthy and accepts a valid SSL client afterwards
      await using var validClient = new TcpNetworkClient(options);
      var connectResult = await validClient.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connectResult.Failed).IsFalse();
      var acceptResult = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(acceptResult.Failed).IsFalse();

      await connectResult.Success!.DisposeAsync();
      await acceptResult.Success!.DisposeAsync();
   }

   [Test]
   public async Task Tcp_RealClientSslHandshakeTimeout_FailsPromptlyAndIncrementsMetric()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

      long tlsFailures = 0;
      using var meterListener = new MeterListener();
      meterListener.InstrumentPublished = (instrument, listener) =>
      {
         if (instrument.Meter.Name == TransportMetrics.MeterName)
         {
            listener.EnableMeasurementEvents(instrument);
         }
      };
      meterListener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
      {
         if (instrument.Name == "beskar.transport.tls.handshake.failures")
         {
            Interlocked.Add(ref tlsFailures, measurement);
         }
      });
      meterListener.Start();

      var rawListener = new TcpListener(IPAddress.Loopback, 0);
      rawListener.Start();
      TcpClient? acceptedStalling = null;

      try
      {
         var acceptTask = rawListener.AcceptTcpClientAsync(cts.Token);

         var clientOptions = new TcpTransportOptions
         {
            UseSsl = true,
            SslHandshakeTimeout = TimeSpan.FromMilliseconds(150),
            SslClientOptions = new SslClientAuthenticationOptions
            {
               TargetHost = "localhost",
               RemoteCertificateValidationCallback = (_, _, _, _) => true
            }
         };

         await using var client = new TcpNetworkClient(clientOptions);
         var sw = Stopwatch.StartNew();
         var connectResult = await client.ConnectAsync((IPEndPoint)rawListener.LocalEndpoint, cts.Token);
         sw.Stop();

         acceptedStalling = await acceptTask;

         await Assert.That(connectResult.Failed).IsTrue();
         await Assert.That(client.IsConnected).IsFalse();
         await Assert.That(sw.Elapsed).IsLessThan(TimeSpan.FromSeconds(3));
         await Assert.That(Volatile.Read(ref tlsFailures)).IsGreaterThanOrEqualTo(1);
      }
      finally
      {
         acceptedStalling?.Dispose();
         rawListener.Stop();
      }
   }

   [Test]
   public async Task Tcp_ListenerAndClient_ErrorAndCancellationLifecycle()
   {
      var options = new TcpTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

      await using var listener = new TcpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);

      // AcceptSessionAsync before BindAsync returns Failed
      var preBindAccept = await listener.AcceptSessionAsync(cts.Token);
      await Assert.That(preBindAccept.Failed).IsTrue();

      // Bind and start a pending AcceptSessionAsync, then UnbindAsync unblocks it with Failed
      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();
      var pendingAcceptTask = listener.AcceptSessionAsync(cts.Token).AsTask();
      await Task.Delay(50, cts.Token);
      await Assert.That(pendingAcceptTask.IsCompleted).IsFalse();

      await listener.UnbindAsync(cts.Token);
      var unblockedAccept = await pendingAcceptTask.WaitAsync(cts.Token);
      await Assert.That(unblockedAccept.Failed).IsTrue();

      // ConnectAsync to unbound refused port returns Failed with non-zero error code
      var refusedPort = GetFreeTcpLoopbackPort();
      await using var client = new TcpNetworkClient(options);
      var refusedResult = await client.ConnectAsync(new IPEndPoint(IPAddress.Loopback, refusedPort), cts.Token);
      await Assert.That(refusedResult.Failed).IsTrue();
      await Assert.That(refusedResult.Error.Code).IsNotEqualTo(0);
      await Assert.That(client.IsConnected).IsFalse();

      // Pre-cancelled CancellationToken returns Failed
      using var preCancelled = new CancellationTokenSource();
      await preCancelled.CancelAsync();
      var cancelledResult = await client.ConnectAsync(new IPEndPoint(IPAddress.Loopback, refusedPort), preCancelled.Token);
      await Assert.That(cancelledResult.Failed).IsTrue();
      await Assert.That(client.IsConnected).IsFalse();
   }

   [Test]
   public async Task TcpClient_SameClientReconnect_DisposesOldSessionAndTracksStats()
   {
      var options = new TcpTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

      await using var listener = new TcpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client = new TcpNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connect1 = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connect1.Failed).IsFalse();
      var server1 = (await listener.AcceptSessionAsync(cts.Token)).Success!;

      var oldSession = connect1.Success!;
      var oldClosedToken = oldSession.SessionClosedToken;
      await Assert.That(oldClosedToken.IsCancellationRequested).IsFalse();
      await Assert.That(client.Stats.ConnectionsEstablished).IsEqualTo(1);
      await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(0);

      // Second ConnectAsync on the same client replaces & disposes oldSession
      var connect2 = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      await Assert.That(connect2.Failed).IsFalse();
      var server2 = (await listener.AcceptSessionAsync(cts.Token)).Success!;

      var newSession = connect2.Success!;
      await Assert.That(oldClosedToken.IsCancellationRequested).IsTrue();
      await Assert.That(client.Session).IsEqualTo(newSession);
      await Assert.That(newSession.Id).IsNotEqualTo(oldSession.Id);
      await Assert.That(client.IsConnected).IsTrue();
      await Assert.That(client.Stats.ConnectionsEstablished).IsEqualTo(2);
      await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(1);

      await server1.DisposeAsync();
      await server2.DisposeAsync();
      await client.DisconnectAsync(cts.Token);
      await Assert.That(client.Stats.ConnectionsLost).IsEqualTo(2);
   }

   [Test]
   public async Task Tcp_HostingExtensions_UseTcpEndToEnd()
   {
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
      var port = GetFreeTcpLoopbackPort();
      var endPoint = new IPEndPoint(IPAddress.Loopback, port);
      var expectedRequest = "HostingTcpRequest"u8.ToArray();
      var expectedReply = "HostingTcpReply"u8.ToArray();
      var clientReceivedReply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      var server = NetworkServerBuilder.Create()
         .ConfigureServers(endpoints =>
         {
            endpoints.Listen(endPoint, ep =>
            {
               ep.UseTcp(opts => opts.NoDelay = true)
                 .OnSession(async session =>
                 {
                    var stream = (await session.AcceptStreamAsync(cts.Token)).Success!;
                    var received = await ReadExactAsync(stream.Transport.Input, expectedRequest.Length, cts.Token);
                    if (received.SequenceEqual(expectedRequest))
                    {
                       await stream.Transport.Output.WriteAsync(expectedReply, cts.Token);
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
            .UseTcp(opts => opts.NoDelay = true);

         var connectResult = await clientBuilder.ConnectAsync(endPoint, cts.Token);
         await Assert.That(connectResult.Failed).IsFalse();

         await using var session = connectResult.Success!;
         var stream = (await session.OpenStreamAsync(ct: cts.Token)).Success!;

         await stream.Transport.Output.WriteAsync(expectedRequest, cts.Token);
         await stream.Transport.Output.FlushAsync(cts.Token);

         var reply = await ReadExactAsync(stream.Transport.Input, expectedReply.Length, cts.Token);
         clientReceivedReply.TrySetResult();
         await Assert.That(reply).IsEquivalentTo(expectedReply);
      }
      finally
      {
         clientReceivedReply.TrySetResult();
         await server.StopAsync();
      }
   }

   [Test]
   public async Task Tcp_SingleStreamIdempotency_AndAcquireWriterLockSerializesConcurrentWrites()
   {
      var options = new TcpTransportOptions();
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

      await using var listener = new TcpNetworkListener(new IPEndPoint(IPAddress.Loopback, 0), options);
      await using var client = new TcpNetworkClient(options);

      await Assert.That((await listener.BindAsync(cts.Token)).Failed).IsFalse();

      var connectResult = await client.ConnectAsync(listener.LocalAddress, cts.Token);
      var acceptResult = await listener.AcceptSessionAsync(cts.Token);

      await using var clientSession = connectResult.Success!;
      await using var serverSession = acceptResult.Success!;

      // Multiple OpenStreamAsync / AcceptStreamAsync calls return the exact same stream instance
      var cs1 = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
      var cs2 = (await clientSession.OpenStreamAsync(ct: cts.Token)).Success!;
      var cs3 = (await clientSession.AcceptStreamAsync(cts.Token)).Success!;

      await Assert.That(ReferenceEquals(cs1, cs2)).IsTrue();
      await Assert.That(ReferenceEquals(cs1, cs3)).IsTrue();
      await Assert.That(clientSession.SessionStats.StreamsOpened).IsEqualTo(1);
      await Assert.That(clientSession.SessionStats.StreamsAccepted).IsEqualTo(0);

      var ss1 = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;
      var ss2 = (await serverSession.AcceptStreamAsync(cts.Token)).Success!;
      var ss3 = (await serverSession.OpenStreamAsync(ct: cts.Token)).Success!;

      await Assert.That(ReferenceEquals(ss1, ss2)).IsTrue();
      await Assert.That(ReferenceEquals(ss1, ss3)).IsTrue();
      await Assert.That(serverSession.SessionStats.StreamsAccepted).IsEqualTo(1);
      await Assert.That(serverSession.SessionStats.StreamsOpened).IsEqualTo(0);

      // AcquireWriterLock serializes concurrent multi-chunk writes without interleaving
      const int writerCount = 8;
      const int messagesPerWriter = 10;
      const int frameLength = 64;
      var totalBytes = writerCount * messagesPerWriter * frameLength;

      var readTask = ReadExactAsync(ss1.Transport.Input, totalBytes, cts.Token);

      var writeTasks = Enumerable.Range(0, writerCount).Select(writerId => Task.Run(async () =>
      {
         var marker = (byte)(writerId + 1);
         var half = new byte[frameLength / 2];
         Array.Fill(half, marker);

         for (var m = 0; m < messagesPerWriter; m++)
         {
            using (await cs1.AcquireWriterLock(cts.Token))
            {
               await cs1.Transport.Output.WriteAsync(half, cts.Token);
               await Task.Yield();
               await cs1.Transport.Output.WriteAsync(half, cts.Token);
               await cs1.Transport.Output.FlushAsync(cts.Token);
            }
         }
      }, cts.Token)).ToArray();

      await Task.WhenAll(writeTasks);
      var receivedAll = await readTask;

      // Every 64-byte frame must be completely uniform (no interleaving between writers)
      var countsByMarker = new int[writerCount + 1];
      for (var offset = 0; offset < totalBytes; offset += frameLength)
      {
         var expectedMarker = receivedAll[offset];
         await Assert.That((int)expectedMarker).IsGreaterThanOrEqualTo(1);
         await Assert.That((int)expectedMarker).IsLessThanOrEqualTo(writerCount);

         for (var i = 1; i < frameLength; i++)
         {
            await Assert.That(receivedAll[offset + i]).IsEqualTo(expectedMarker);
         }

         countsByMarker[expectedMarker]++;
      }

      for (var id = 1; id <= writerCount; id++)
      {
         await Assert.That(countsByMarker[id]).IsEqualTo(messagesPerWriter);
      }
   }
}
