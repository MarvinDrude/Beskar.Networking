using System.Buffers;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Beskar.Memory.Results;
using Beskar.Memory.Results.Errors;
using Beskar.Mqtt.Client;
using Beskar.Mqtt.Common.Builders.Connecting;
using Beskar.Mqtt.Common.Builders.Disconnecting;
using Beskar.Mqtt.Common.Builders.Publishing;
using Beskar.Mqtt.Common.Builders.Subscribing;
using Beskar.Mqtt.Common.Builders.Unsubscribing;
using Beskar.Mqtt.Common.Encoders.Version3;
using Beskar.Mqtt.Common.Encoders.Version5;
using Beskar.Mqtt.Common.Parsers;
using Beskar.Mqtt.Common.Tests.Helpers;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Protocol.Packets;
using Beskar.Mqtt.Protocol.Parsing.Results;
using Beskar.Mqtt.Server;
using Beskar.Mqtt.Server.Enums;
using Beskar.Mqtt.Server.Options;

namespace Beskar.Mqtt.Common.Tests.Internal;

[NotInParallel]
public sealed class MqttServerPacketSizeAndGuardsTests
{
   [Test]
   public async Task PacketParser_TryDispatch_ShouldRejectPacketExceedingMaximumPacketSizeAndAllowExactBoundary()
   {
      var buffer = new MemoryBuffer();
      var publishPacket = new PublishPacket
      {
         TopicUtf8Bytes = new ReadOnlySequence<byte>("limits/boundary"u8.ToArray()),
         Payload = new ReadOnlySequence<byte>("exact-boundary-payload"u8.ToArray()),
         QualityOfService = QualityOfServiceType.AtMostOnce,
         PropertiesBytes = ReadOnlySequence<byte>.Empty
      };

      new PacketVersion5Encoder(buffer).WritePublish(in publishPacket);
      var exactLength = (uint)buffer.WrittenSpan.Length;

      // 1 byte below exact length -> PacketTooLarge, 0 bytes consumed, handler not invoked
      var tooLargeInvoked = false;
      var tooLargeHandler = new TestPacketHandler { OnPublish = (in _) => tooLargeInvoked = true };

      ValueTask<Result<PacketDispatchResult, StringError>> tooLargeTask;
      int tooLargeConsumed;
      {
         var parser = new PacketParser(
            new DummyNetworkStream(),
            tooLargeHandler,
            MqttProtocolVersion.V50,
            maximumPacketSize: exactLength - 1);
         var reader = new SequenceReader<byte>(buffer.WrittenSequence);
         tooLargeTask = parser.TryDispatch(ref reader, out tooLargeConsumed);
      }

      var tooLargeResult = await tooLargeTask;
      await Assert.That(tooLargeResult.Failed).IsFalse();
      await Assert.That(tooLargeResult.Success).IsEqualTo(PacketDispatchResult.PacketTooLarge);
      await Assert.That(tooLargeConsumed).IsEqualTo(0);
      await Assert.That(tooLargeInvoked).IsFalse();

      // Exact boundary (headerLength + bodyLength == maximumPacketSize) -> Success
      var exactInvoked = false;
      var exactHandler = new TestPacketHandler { OnPublish = (in _) => exactInvoked = true };

      ValueTask<Result<PacketDispatchResult, StringError>> exactTask;
      int exactConsumed;
      {
         var parser = new PacketParser(
            new DummyNetworkStream(),
            exactHandler,
            MqttProtocolVersion.V50,
            maximumPacketSize: exactLength);
         var reader = new SequenceReader<byte>(buffer.WrittenSequence);
         exactTask = parser.TryDispatch(ref reader, out exactConsumed);
      }

      var exactResult = await exactTask;
      await Assert.That(exactResult.Failed).IsFalse();
      await Assert.That(exactResult.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(exactConsumed).IsEqualTo((int)exactLength);
      await Assert.That(exactInvoked).IsTrue();
   }

   [Test]
   public async Task Server_IncomingMaximumPacketSize_V5OversizedPublish_ShouldSendDisconnectPacketTooLargeAndClose()
   {
      await using var server = MqttServerFactory.CreateBuilder(new MqttServerOptions
         {
            MaximumPacketSize = 64
         })
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var port = ((IPEndPoint)server.Listeners[0].LocalAddress).Port;

      using var rawClient = new TcpClient();
      await rawClient.ConnectAsync(IPAddress.Loopback, port);
      await using var stream = rawClient.GetStream();

      var connectBytes = EncodeConnectV5("v5-maxpkt", new IPEndPoint(IPAddress.Loopback, port));
      await Assert.That(connectBytes.Length).IsLessThanOrEqualTo(64);
      await stream.WriteAsync(connectBytes);

      var connAck = await ReadNextRawPacketAsync(stream, TimeSpan.FromSeconds(5));
      await Assert.That(connAck).IsNotNull();
      await Assert.That((MqttPacketType)(connAck![0] >> 4)).IsEqualTo(MqttPacketType.ConnAck);

      // Send post-handshake V5 PUBLISH exceeding 64 bytes
      var oversizedPublish = EncodePublishV5("limits/oversized", new byte[128]);
      await Assert.That(oversizedPublish.Length).IsGreaterThan(64);
      await stream.WriteAsync(oversizedPublish);

      var disconnectPacket = await ReadNextRawPacketAsync(stream, TimeSpan.FromSeconds(5));
      await Assert.That(disconnectPacket).IsNotNull();
      await Assert.That((MqttPacketType)(disconnectPacket![0] >> 4)).IsEqualTo(MqttPacketType.Disconnect);
      await Assert.That(ReadDisconnectReasonCodeV5(disconnectPacket)).IsEqualTo(DisconnectReasonCode.PacketTooLarge);

      var closed = await WaitForConnectionCloseAsync(stream, TimeSpan.FromSeconds(5));
      await Assert.That(closed).IsTrue();
   }

   [Test]
   public async Task Server_IncomingMaximumPacketSize_V5OversizedConnect_ShouldCloseWithoutDisconnect()
   {
      await using var server = MqttServerFactory.CreateBuilder(new MqttServerOptions
         {
            MaximumPacketSize = 64
         })
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var port = ((IPEndPoint)server.Listeners[0].LocalAddress).Port;

      using var rawClient = new TcpClient();
      await rawClient.ConnectAsync(IPAddress.Loopback, port);
      await using var stream = rawClient.GetStream();

      // Oversized CONNECT before handshake (> 64 bytes)
      var oversizedConnect = EncodeConnectV5(new string('c', 96), new IPEndPoint(IPAddress.Loopback, port));
      await Assert.That(oversizedConnect.Length).IsGreaterThan(64);
      await stream.WriteAsync(oversizedConnect);

      var reply = await ReadNextRawPacketOrCloseAsync(stream, TimeSpan.FromSeconds(5));
      await Assert.That(reply.Closed).IsTrue();
      await Assert.That(reply.Packet).IsNull();
   }

   [Test]
   public async Task Server_IncomingMaximumPacketSize_V311OversizedPublish_ShouldCloseWithoutDisconnect()
   {
      await using var server = MqttServerFactory.CreateBuilder(new MqttServerOptions
         {
            MaximumPacketSize = 64
         })
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var port = ((IPEndPoint)server.Listeners[0].LocalAddress).Port;

      using var rawClient = new TcpClient();
      await rawClient.ConnectAsync(IPAddress.Loopback, port);
      await using var stream = rawClient.GetStream();

      var connectBytes = EncodeConnectV311("v3-maxpkt");
      await Assert.That(connectBytes.Length).IsLessThanOrEqualTo(64);
      await stream.WriteAsync(connectBytes);

      var connAck = await ReadNextRawPacketAsync(stream, TimeSpan.FromSeconds(5));
      await Assert.That(connAck).IsNotNull();
      await Assert.That((MqttPacketType)(connAck![0] >> 4)).IsEqualTo(MqttPacketType.ConnAck);

      var oversizedPublish = EncodePublishV311("limits/v3big", new byte[128]);
      await Assert.That(oversizedPublish.Length).IsGreaterThan(64);
      await stream.WriteAsync(oversizedPublish);

      var reply = await ReadNextRawPacketOrCloseAsync(stream, TimeSpan.FromSeconds(5));
      await Assert.That(reply.Closed).IsTrue();
      await Assert.That(reply.Packet).IsNull();
   }

   [Test]
   public async Task Server_OpenToNewConnections_WhenFalse_ShouldRejectNewWhileExistingContinue_AndAllowWhenTrue()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var endpoint = new IPEndPoint(IPAddress.Loopback, ((IPEndPoint)server.Listeners[0].LocalAddress).Port);

      await using var existingSub = MqttClientFactory.CreateTcp();
      await using var existingPub = MqttClientFactory.CreateTcp();
      await using var rejectedClient = MqttClientFactory.CreateTcp();
      await using var allowedClient = MqttClientFactory.CreateTcp();

      var receivedTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
      existingSub.AddMessageReceiveHandler((ctx, _) =>
      {
         receivedTcs.TrySetResult(Encoding.UTF8.GetString(ctx.Message.Payload.Span));
         return ValueTask.CompletedTask;
      });

      await Assert.That((await existingSub.ConnectAsync(new ConnectOptionsBuilder(endpoint).WithClientId("open-sub").Build())).Failed).IsFalse();
      await Assert.That((await existingPub.ConnectAsync(new ConnectOptionsBuilder(endpoint).WithClientId("open-pub").Build())).Failed).IsFalse();
      await Assert.That((await existingSub.SubscribeAsync(SubscribeOptions.Create()
         .WithTopicFilter("open/state", QualityOfServiceType.AtLeastOnce)
         .Build())).Failed).IsFalse();

      // Close gate to new connections
      server.OpenToNewConnections = false;

      var rejectedResult = await rejectedClient.ConnectAsync(new ConnectOptionsBuilder(endpoint)
         .WithClientId("rejected-new")
         .WithTimeout(TimeSpan.FromSeconds(2))
         .Build());
      await Assert.That(rejectedResult.Failed).IsTrue();
      await Assert.That(rejectedClient.IsConnected).IsFalse();

      // Existing clients must continue pub/sub unaffected
      var pubRes = await existingPub.PublishAsync(PublishOptions.Create()
         .WithTopic("open/state")
         .WithPayload("existing-still-works")
         .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
         .Build());
      await Assert.That(pubRes.Failed).IsFalse();

      var delivered = await receivedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
      await Assert.That(delivered).IsEqualTo("existing-still-works");

      // Re-open gate
      server.OpenToNewConnections = true;

      var allowedResult = await allowedClient.ConnectAsync(new ConnectOptionsBuilder(endpoint)
         .WithClientId("allowed-after-reopen")
         .WithTimeout(TimeSpan.FromSeconds(3))
         .Build());
      await Assert.That(allowedResult.Failed).IsFalse();
      await Assert.That(allowedClient.IsConnected).IsTrue();

      await existingSub.DisconnectAsync(new DisconnectOptions());
      await existingPub.DisconnectAsync(new DisconnectOptions());
      await allowedClient.DisconnectAsync(new DisconnectOptions());
   }

   [Test]
   public async Task Server_EmptyClientIdWithoutGeneratorOrAssignment_ShouldRejectV5AndV311WithSpecReasonCodes()
   {
      // Server built WITHOUT WithDefaultClientIdGenerator() and WITHOUT OnConnectIntercept assignment
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var port = ((IPEndPoint)server.Listeners[0].LocalAddress).Port;
      var endpoint = new IPEndPoint(IPAddress.Loopback, port);

      // 1. V5 raw check -> CONNACK(ClientIdentifierNotValid = 0x85)
      using (var rawV5 = new TcpClient())
      {
         await rawV5.ConnectAsync(IPAddress.Loopback, port);
         await using var stream = rawV5.GetStream();

         await stream.WriteAsync(EncodeConnectV5(string.Empty, endpoint));
         var connAck = await ReadNextRawPacketAsync(stream, TimeSpan.FromSeconds(5));
         await Assert.That(connAck).IsNotNull();
         await Assert.That((MqttPacketType)(connAck![0] >> 4)).IsEqualTo(MqttPacketType.ConnAck);

         var v5Reason = (ConnectReasonCode)ReadConnAckCode(connAck);
         await Assert.That(v5Reason).IsEqualTo(ConnectReasonCode.ClientIdentifierNotValid);
      }

      // 2. V3.1.1 raw check -> CONNACK(IdentifierRejected = 0x02)
      using (var rawV3 = new TcpClient())
      {
         await rawV3.ConnectAsync(IPAddress.Loopback, port);
         await using var stream = rawV3.GetStream();

         await stream.WriteAsync(EncodeConnectV311(string.Empty));
         var connAck = await ReadNextRawPacketAsync(stream, TimeSpan.FromSeconds(5));
         await Assert.That(connAck).IsNotNull();
         await Assert.That((MqttPacketType)(connAck![0] >> 4)).IsEqualTo(MqttPacketType.ConnAck);

         var v3ReturnCode = (ConnectReturnCode)ReadConnAckCode(connAck);
         await Assert.That(v3ReturnCode).IsEqualTo(ConnectReturnCode.IdentifierRejected);
      }

      // 3. Managed MqttClient check for both protocol versions
      await using var v5Client = MqttClientFactory.CreateTcp();
      var v5Connect = await v5Client.ConnectAsync(new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId(string.Empty)
         .WithCleanSession(true)
         .Build());
      await Assert.That(v5Connect.Failed).IsTrue();
      await Assert.That(v5Connect.Error.Detail).Contains("ClientIdentifierNotValid");

      await using var v3Client = MqttClientFactory.CreateTcp();
      var v3Connect = await v3Client.ConnectAsync(new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V311)
         .WithClientId(string.Empty)
         .WithCleanSession(true)
         .Build());
      await Assert.That(v3Connect.Failed).IsTrue();
      await Assert.That(v3Connect.Error.Detail).Contains("IdentifierRejected");
   }

   [Test]
   public async Task Server_OnConnectIntercept_ResponsePropertiesAndAssignedClientId_ShouldRoundTripIntoClientConnectResult()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var expectedAuthData = new byte[] { 0xCA, 0xFE, 0xBA, 0xBE };

      server.Events.OnConnectIntercept.Add((ctx, _) =>
      {
         ctx.SetAssignedClientIdentifier("assigned-by-intercept-42");
         ctx.ReasonString = "Welcome from intercept";
         ctx.ServerReference = "alt-node.internal:1883";
         ctx.ResponseAuthenticationData = expectedAuthData;
         ctx.ResponseUserProperties.Add("cluster", "eu-west");
         ctx.ResponseUserProperties.Add("tier", "gold");
         return ValueTask.CompletedTask;
      });

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var endpoint = new IPEndPoint(IPAddress.Loopback, ((IPEndPoint)server.Listeners[0].LocalAddress).Port);

      await using var client = MqttClientFactory.CreateTcp();
      var connectResult = await client.ConnectAsync(new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId(string.Empty)
         .WithCleanSession(true)
         .WithAuthenticationMethod("CUSTOM-TOKEN")
         .Build());

      await Assert.That(connectResult.Failed).IsFalse();
      var info = connectResult.Success!;
      await Assert.That(info.ReasonCode).IsEqualTo(ConnectReasonCode.Success);
      await Assert.That(info.AssignedClientIdentifier).IsEqualTo("assigned-by-intercept-42");
      await Assert.That(info.ReasonString).IsEqualTo("Welcome from intercept");
      await Assert.That(info.ServerReference).IsEqualTo("alt-node.internal:1883");
      await Assert.That(info.AuthenticationMethod).IsEqualTo("CUSTOM-TOKEN");
      await Assert.That(info.AuthenticationData.HasValue).IsTrue();
      await Assert.That(info.AuthenticationData!.Value.ToArray()).IsEquivalentTo(expectedAuthData);

      var userProps = info.UserProperties.ToDictionary(p => p.Name, p => Encoding.UTF8.GetString(p.Value.Span));
      await Assert.That(userProps.Count).IsEqualTo(2);
      await Assert.That(userProps["cluster"]).IsEqualTo("eu-west");
      await Assert.That(userProps["tier"]).IsEqualTo("gold");

      await client.DisconnectAsync(new DisconnectOptions());
   }

   [Test]
   public async Task MqttServerOptionsBuilder_ValidConfigurationAndInvalidGuards_ShouldBehaveCorrectly()
   {
      var options = new MqttServerOptionsBuilder()
         .WithKeepAliveInterval(TimeSpan.FromMilliseconds(250))
         .WithSupportPersistentSessions(true)
         .WithPendingMessageOverflowBehavior(MessageOverflowBehavior.DropNewest)
         .WithMaxPendingMessagesPerConnection(512)
         .WithMaxConnections(50)
         .WithMaximumPacketSize(65536)
         .Build();

      await Assert.That(options.KeepAlive.Interval).IsEqualTo(TimeSpan.FromMilliseconds(250));
      await Assert.That(options.SupportPersistentSessions).IsTrue();
      await Assert.That(options.PendingMessageOverflowBehavior).IsEqualTo(MessageOverflowBehavior.DropNewest);
      await Assert.That(options.MaxPendingMessagesPerConnection).IsEqualTo((ushort)512);
      await Assert.That(options.MaxConnections).IsEqualTo(50);
      await Assert.That(options.MaximumPacketSize).IsEqualTo(65536u);

      var unlimited = new MqttServerOptionsBuilder()
         .WithMaxConnections(0)
         .WithMaximumPacketSize(0)
         .Build();
      await Assert.That(unlimited.MaxConnections).IsEqualTo(0);
      await Assert.That(unlimited.MaximumPacketSize).IsEqualTo(0u);

      await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
      {
         new MqttServerOptionsBuilder().WithKeepAliveInterval(TimeSpan.Zero);
         return Task.CompletedTask;
      });

      await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
      {
         new MqttServerOptionsBuilder().WithKeepAliveInterval(TimeSpan.FromMilliseconds(-1));
         return Task.CompletedTask;
      });

      await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
      {
         new MqttServerOptionsBuilder().WithMaxConnections(-1);
         return Task.CompletedTask;
      });
   }

   [Test]
   public async Task MqttServer_And_MqttClient_InvalidStateGuards_ShouldFailCleanly()
   {
      // --- MqttServer state guards ---
      var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      // Stop while Stopped
      var stopWhileStopped = await server.StopAsync();
      await Assert.That(stopWhileStopped.Failed).IsTrue();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      // Start while Running
      var startWhileRunning = await server.StartAsync();
      await Assert.That(startWhileRunning.Failed).IsTrue();

      var endpoint = new IPEndPoint(IPAddress.Loopback, ((IPEndPoint)server.Listeners[0].LocalAddress).Port);

      // --- MqttClient state guards ---
      var client = (MqttClient)MqttClientFactory.CreateTcp();
      var publishOptions = PublishOptions.Create()
         .WithTopic("guards/test")
         .WithPayload("x")
         .WithQualityOfService(QualityOfServiceType.AtMostOnce)
         .Build();
      var subscribeOptions = SubscribeOptions.Create()
         .WithTopicFilter("guards/test", QualityOfServiceType.AtMostOnce)
         .Build();
      var unsubscribeOptions = UnsubscribeOptions.Create()
         .WithTopicFilter("guards/test")
         .Build();

      // Disconnected guards
      await Assert.That((await client.PublishAsync(publishOptions)).Failed).IsTrue();
      await Assert.That((await client.SubscribeAsync(subscribeOptions)).Failed).IsTrue();
      await Assert.That((await client.UnsubscribeAsync(unsubscribeOptions)).Failed).IsTrue();
      await Assert.That((await client.PingAsync()).Failed).IsTrue();
      await Assert.That((await client.RequestAsync("guards/req", "p"u8.ToArray(), TimeSpan.FromSeconds(1))).Failed).IsTrue();
      await Assert.ThrowsAsync<InvalidOperationException>(async () => await client.SendAsync(new PingReqPacket()));

      // Connect, then verify ConnectAsync while Connected fails
      var connectOptions = new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("guard-client")
         .Build();

      var conn1 = await client.ConnectAsync(connectOptions);
      await Assert.That(conn1.Failed).IsFalse();

      var connWhileConnected = await client.ConnectAsync(connectOptions);
      await Assert.That(connWhileConnected.Failed).IsTrue();

      await client.DisconnectAsync(new DisconnectOptions());

      // Disposed client guards
      await client.DisposeAsync();
      await Assert.That((await client.ConnectAsync(connectOptions)).Failed).IsTrue();
      await Assert.That((await client.PublishAsync(publishOptions)).Failed).IsTrue();
      await Assert.That((await client.SubscribeAsync(subscribeOptions)).Failed).IsTrue();
      await Assert.That((await client.UnsubscribeAsync(unsubscribeOptions)).Failed).IsTrue();
      await Assert.That((await client.PingAsync()).Failed).IsTrue();
      await Assert.That((await client.RequestAsync("guards/req", "p"u8.ToArray(), TimeSpan.FromSeconds(1))).Failed).IsTrue();
      await Assert.ThrowsAsync<InvalidOperationException>(async () => await client.SendAsync(new PingReqPacket()));

      // Disposed server guards
      await server.DisposeAsync();
      await Assert.That((await server.StartAsync()).Failed).IsTrue();
      await Assert.That((await server.StopAsync()).Failed).IsTrue();
   }

   private static byte[] EncodeConnectV5(string clientId, IPEndPoint endpoint)
   {
      var writer = new ArrayBufferWriter<byte>();
      var options = new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId(clientId)
         .WithCleanSession(true)
         .Build();
      new PacketVersion5Encoder(writer).WriteConnect(options);
      return writer.WrittenSpan.ToArray();
   }

   private static byte[] EncodeConnectV311(string clientId)
   {
      var writer = new ArrayBufferWriter<byte>();
      var packet = new ConnectPacket
      {
         IsCleanSession = true,
         KeepAliveInterval = 60,
         ClientIdUtf8Bytes = new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(clientId))
      };
      new PacketVersion3Encoder(writer, MqttProtocolVersion.V311).WriteConnect(in packet);
      return writer.WrittenSpan.ToArray();
   }

   private static byte[] EncodePublishV5(string topic, byte[] payload)
   {
      var writer = new ArrayBufferWriter<byte>();
      var options = PublishOptions.Create()
         .WithTopic(topic)
         .WithPayload(payload)
         .WithQualityOfService(QualityOfServiceType.AtMostOnce)
         .Build();
      new PacketVersion5Encoder(writer).WritePublish(options, packetIdentifier: 0);
      return writer.WrittenSpan.ToArray();
   }

   private static byte[] EncodePublishV311(string topic, byte[] payload)
   {
      var writer = new ArrayBufferWriter<byte>();
      var packet = new PublishPacket
      {
         TopicUtf8Bytes = new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(topic)),
         Payload = new ReadOnlySequence<byte>(payload),
         QualityOfService = QualityOfServiceType.AtMostOnce
      };
      new PacketVersion3Encoder(writer, MqttProtocolVersion.V311).WritePublish(in packet);
      return writer.WrittenSpan.ToArray();
   }

   private static DisconnectReasonCode ReadDisconnectReasonCodeV5(byte[] packet)
   {
      var offset = 1;
      var remainingLength = 0;
      var multiplier = 1;
      byte b;
      do
      {
         b = packet[offset++];
         remainingLength += (b & 0x7F) * multiplier;
         multiplier *= 128;
      }
      while ((b & 0x80) != 0);

      return remainingLength == 0
         ? DisconnectReasonCode.NormalDisconnection
         : (DisconnectReasonCode)packet[offset];
   }

   private static byte ReadConnAckCode(byte[] packet)
   {
      var offset = 1;
      while ((packet[offset++] & 0x80) != 0)
      {
      }

      // connAckFlags is at packet[offset], reason/return code is at packet[offset + 1]
      return packet[offset + 1];
   }

   private static async Task<byte[]?> ReadNextRawPacketAsync(NetworkStream stream, TimeSpan timeout)
   {
      var result = await ReadNextRawPacketOrCloseAsync(stream, timeout);
      return result.Packet;
   }

   private static async Task<(byte[]? Packet, bool Closed)> ReadNextRawPacketOrCloseAsync(
      NetworkStream stream,
      TimeSpan timeout)
   {
      using var cts = new CancellationTokenSource(timeout);
      var header = new List<byte>(5);
      var one = new byte[1];

      try
      {
         var firstRead = await stream.ReadAsync(one, cts.Token);
         if (firstRead == 0)
         {
            return (null, true);
         }

         header.Add(one[0]);

         var remaining = 0;
         var multiplier = 1;
         byte encoded;
         do
         {
            var n = await stream.ReadAsync(one, cts.Token);
            if (n == 0)
            {
               return (null, true);
            }

            encoded = one[0];
            header.Add(encoded);
            remaining += (encoded & 0x7F) * multiplier;
            multiplier *= 128;
         }
         while ((encoded & 0x80) != 0);

         var packet = new byte[header.Count + remaining];
         header.CopyTo(packet);

         var read = 0;
         while (read < remaining)
         {
            var n = await stream.ReadAsync(packet.AsMemory(header.Count + read, remaining - read), cts.Token);
            if (n == 0)
            {
               return (null, true);
            }

            read += n;
         }

         return (packet, false);
      }
      catch (IOException)
      {
         return (null, true);
      }
   }

   private static async Task<bool> WaitForConnectionCloseAsync(NetworkStream stream, TimeSpan timeout)
   {
      using var cts = new CancellationTokenSource(timeout);
      var buf = new byte[1];
      try
      {
         return await stream.ReadAsync(buf, cts.Token) == 0;
      }
      catch (IOException)
      {
         return true;
      }
      catch (OperationCanceledException)
      {
         return false;
      }
   }
}
