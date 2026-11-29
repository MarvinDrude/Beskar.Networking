using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Beskar.Memory.Results;
using Beskar.Memory.Writers;
using Beskar.Mqtt.Client;
using Beskar.Mqtt.Common.Builders.Connecting;
using Beskar.Mqtt.Common.Builders.Disconnecting;
using Beskar.Mqtt.Common.Builders.Publishing;
using Beskar.Mqtt.Common.Builders.Subscribing;
using Beskar.Mqtt.Common.Encoders.Properties;
using Beskar.Mqtt.Common.Encoders.Version5;
using Beskar.Mqtt.Common.Interfaces;
using Beskar.Mqtt.Common.Parsers;
using Beskar.Mqtt.Common.Tests.Helpers;
using Beskar.Mqtt.Protocol.Collections;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Protocol.Models;
using Beskar.Mqtt.Protocol.Packets;
using Beskar.Mqtt.Protocol.Parsing.Results;
using Beskar.Mqtt.Protocol.Results;
using Beskar.Mqtt.Server;
using Beskar.Mqtt.Server.Internal;
using Beskar.Mqtt.Server.Options;
using Beskar.Networking.Abstractions.Backoffs;
using Beskar.Networking.Abstractions.Enums;
using Beskar.Networking.Abstractions.Errors;
using Beskar.Networking.Abstractions.Interfaces;
using Beskar.Networking.Abstractions.Models;
using Beskar.Networking.Abstractions.Options;
using Beskar.Networking.Abstractions.Threading;

namespace Beskar.Mqtt.Common.Tests.Internal;

[NotInParallel]
public sealed class MqttCredentialsCapabilitiesAndAckEdgeTests
{
   [Test]
   public async Task CredentialsProvider_OverridesStaticCredentialsWithoutMutatingCallerOptions_AndRotatesOnReconnect()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var observedCredentials = new ConcurrentQueue<(string User, string Pass)>();
      server.Events.OnConnectIntercept.Add((ctx, _) =>
      {
         var user = Encoding.UTF8.GetString(ctx.ConnectOptions.UsernameUtf8Bytes.Span);
         var pass = Encoding.UTF8.GetString(ctx.ConnectOptions.PasswordBytes.Span);
         observedCredentials.Enqueue((user, pass));
         return ValueTask.CompletedTask;
      });

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var endpoint = new IPEndPoint(IPAddress.Loopback, ((IPEndPoint)server.Listeners[0].LocalAddress).Port);

      var invocationCount = 0;
      var provider = new DelegateCredentialsProvider((_, _) =>
      {
         var n = Interlocked.Increment(ref invocationCount);
         return ValueTask.FromResult(new MqttCredentials($"dyn-user-{n}", Encoding.UTF8.GetBytes($"token-{n}")));
      });

      var callerOptions = new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("cred-rotate-client")
         .WithUsername("static-user")
         .WithPassword("static-pass")
         .WithCredentialsProvider(provider)
         .WithAutoReconnect(new AutoReconnectOptions
         {
            IsEnabled = true,
            MaxRetryAttempts = 5,
            BackoffPolicy = new ConstantBackoffPolicy(TimeSpan.FromMilliseconds(40))
         })
         .Build();

      await using var client = (MqttClient)MqttClientFactory.CreateTcp();
      var reconnectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var connectEvents = 0;
      client.AddConnectedHandler((_, _) =>
      {
         if (Interlocked.Increment(ref connectEvents) == 2)
         {
            reconnectedTcs.TrySetResult();
         }

         return ValueTask.CompletedTask;
      });

      // 1. Initial connect -> provider returns dyn-user-1 / token-1
      var conn1 = await client.ConnectAsync(callerOptions);
      await Assert.That(conn1.Failed).IsFalse();

      // Caller's original ConnectOptions must remain unmutated
      await Assert.That(Encoding.UTF8.GetString(callerOptions.UsernameUtf8Bytes.Span)).IsEqualTo("static-user");
      await Assert.That(Encoding.UTF8.GetString(callerOptions.PasswordBytes.Span)).IsEqualTo("static-pass");

      // 2. Force transport drop -> AutoReconnect re-invokes provider -> dyn-user-2 / token-2
      using (var serverClients = await server.ClientSessions.GetClients())
      {
         await serverClients.WrittenSpan[0].Session.DisposeAsync();
      }

      await reconnectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
      await Assert.That(client.IsConnected).IsTrue();

      // 3. Explicit disconnect + manual reconnect -> provider returns dyn-user-3 / token-3
      await client.DisconnectAsync(new DisconnectOptions());
      var conn3 = await client.ConnectAsync(callerOptions);
      await Assert.That(conn3.Failed).IsFalse();

      var all = observedCredentials.ToArray();
      await Assert.That(all.Length).IsEqualTo(3);
      await Assert.That(all[0]).IsEqualTo(("dyn-user-1", "token-1"));
      await Assert.That(all[1]).IsEqualTo(("dyn-user-2", "token-2"));
      await Assert.That(all[2]).IsEqualTo(("dyn-user-3", "token-3"));
      await Assert.That(Encoding.UTF8.GetString(callerOptions.UsernameUtf8Bytes.Span)).IsEqualTo("static-user");
      await Assert.That(Encoding.UTF8.GetString(callerOptions.PasswordBytes.Span)).IsEqualTo("static-pass");

      await client.DisconnectAsync(new DisconnectOptions());
   }

   [Test]
   public async Task CredentialsProvider_WhenThrowing_ShouldFailConnectCleanlyAndLeaveDisconnectedState()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var endpoint = new IPEndPoint(IPAddress.Loopback, ((IPEndPoint)server.Listeners[0].LocalAddress).Port);

      var throwingProvider = new DelegateCredentialsProvider((_, _) =>
         throw new InvalidOperationException("Token vault unavailable"));

      await using var client = MqttClientFactory.CreateTcp();
      var failRes = await client.ConnectAsync(new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("cred-throw-client")
         .WithCredentialsProvider(throwingProvider)
         .Build());

      await Assert.That(failRes.Failed).IsTrue();
      await Assert.That(failRes.Error.Detail).Contains("Token vault unavailable");
      await Assert.That(client.IsConnected).IsFalse();

      // Verify client is cleanly in Disconnected state and can connect afterwards
      var okRes = await client.ConnectAsync(new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("cred-throw-client")
         .Build());

      await Assert.That(okRes.Failed).IsFalse();
      await Assert.That(client.IsConnected).IsTrue();
      await client.DisconnectAsync(new DisconnectOptions());
   }

   [Test]
   public async Task ClientCapabilityGuard_SubscriptionIdentifiersUnavailable_ShouldRejectNonZeroAndAllowZero()
   {
      var sentSubscribeCount = 0;
      var harness = new MockBrokerHarness(async (_, packetType, packetBytes, sendPacket) =>
      {
         switch (packetType)
         {
            case MqttPacketType.Connect:
               await sendPacket(EncodeConnAck(new ConnAckPacket
               {
                  ReasonCode = ConnectReasonCode.Success,
                  IsSubscriptionIdentifierAvailable = false
               }));
               break;

            case MqttPacketType.Subscribe:
               Interlocked.Increment(ref sentSubscribeCount);
               var subId = ReadPacketIdAtVariableHeader(packetBytes);
               await sendPacket(EncodeSubAck(subId, SubscribeReasonCode.GrantedQos1));
               break;
         }
      });

      await using var client = new MqttClient(harness.CreateClient());
      var connectResult = await client.ConnectAsync(new ConnectOptionsBuilder(new IPEndPoint(IPAddress.Loopback, 1883))
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("no-sub-id-client")
         .Build());

      await Assert.That(connectResult.Failed).IsFalse();
      await Assert.That(connectResult.Success!.IsSubscriptionIdentifierAvailable).IsFalse();

      // SubscriptionIdentifier > 0 must fail locally without sending SUBSCRIBE
      var rejected = await client.SubscribeAsync(SubscribeOptions.Create()
         .WithTopicFilter("cap/subid", QualityOfServiceType.AtLeastOnce)
         .WithSubscriptionIdentifier(7)
         .Build());

      await Assert.That(rejected.Failed).IsTrue();
      await Assert.That(Volatile.Read(ref sentSubscribeCount)).IsEqualTo(0);

      // SubscriptionIdentifier == 0 must succeed
      var allowed = await client.SubscribeAsync(SubscribeOptions.Create()
         .WithTopicFilter("cap/subid", QualityOfServiceType.AtLeastOnce)
         .Build());

      await Assert.That(allowed.Failed).IsFalse();
      await Assert.That(Volatile.Read(ref sentSubscribeCount)).IsEqualTo(1);

      await client.DisconnectAsync(new DisconnectOptions());
   }

   [Test]
   public async Task ClientConnectResult_Create_ShouldPreserveAllCapabilityFlagsAndV5Properties()
   {
      var expectedAuthData = new byte[] { 0x11, 0x22, 0x33, 0x44 };

      var propBuffer = new byte[512];
      var propWriter = new ByteWriter(propBuffer);
      int propLen;
      try
      {
         var pe = propWriter.AsConnAckPropertyEncoder();
         try
         {
            pe.WriteSessionExpiryInterval(1800);
            pe.WriteReceiveMaximum(25);
            pe.WriteMaximumQoS(QualityOfServiceType.AtLeastOnce);
            pe.WriteRetainAvailable(false);
            pe.WriteMaximumPacketSize(16384);
            pe.WriteAssignedClientIdentifier("assigned-id-99"u8);
            pe.WriteTopicAliasMaximum(12);
            pe.WriteReasonString("full-caps-ok"u8);
            pe.WriteUserProperty("env"u8, "prod"u8);
            pe.WriteUserProperty("env"u8, "canary"u8);
            pe.WriteWildcardSubscriptionAvailable(false);
            pe.WriteSubscriptionIdentifiersAvailable(false);
            pe.WriteSharedSubscriptionAvailable(false);
            pe.WriteServerKeepAlive(45);
            pe.WriteResponseInformation("resp/prefix"u8);
            pe.WriteServerReference("broker-2.local"u8);
            pe.WriteAuthenticationMethod("SCRAM-SHA-256"u8);
            pe.WriteAuthenticationData(expectedAuthData);
         }
         finally
         {
            propWriter = pe.Encoder.Writer;
         }

         propLen = propWriter.Position;
      }
      finally
      {
         propWriter.Dispose();
      }

      var rawConnAck = new ConnAckPacket
      {
         IsSessionPresent = true,
         ReasonCode = ConnectReasonCode.Success,
         PropertiesBytes = new ReadOnlySequence<byte>(propBuffer[..propLen])
      };

      var encoded = EncodeConnAck(rawConnAck);

      ClientConnectResult? created = null;
      var handler = new TestPacketHandler
      {
         OnConnAck = (in p) => created = ClientConnectResult.Create(in p)
      };

      var parser = new PacketParser(new DummyNetworkStream(), handler, MqttProtocolVersion.V50);
      var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(encoded));
      var dispatchRes = await parser.TryDispatch(ref reader, out _);

      await Assert.That(dispatchRes.Failed).IsFalse();
      await Assert.That(dispatchRes.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(created).IsNotNull();

      var res = created!;
      await Assert.That(res.IsSessionPresent).IsTrue();
      await Assert.That(res.ReasonCode).IsEqualTo(ConnectReasonCode.Success);
      await Assert.That(res.ReturnCode).IsEqualTo(ConnectReturnCode.Accepted);
      await Assert.That(res.SessionExpiryInterval).IsEqualTo(1800u);
      await Assert.That(res.ReceiveMaximum).IsEqualTo((ushort)25);
      await Assert.That(res.MaximumQualityOfService).IsEqualTo(QualityOfServiceType.AtLeastOnce);
      await Assert.That(res.IsRetainAvailable).IsFalse();
      await Assert.That(res.MaximumPacketSize).IsEqualTo(16384u);
      await Assert.That(res.AssignedClientIdentifier).IsEqualTo("assigned-id-99");
      await Assert.That(res.TopicAliasMaximum).IsEqualTo((ushort)12);
      await Assert.That(res.ReasonString).IsEqualTo("full-caps-ok");
      await Assert.That(res.IsWildcardSubscriptionAvailable).IsFalse();
      await Assert.That(res.IsSubscriptionIdentifierAvailable).IsFalse();
      await Assert.That(res.IsSharedSubscriptionAvailable).IsFalse();
      await Assert.That(res.ServerKeepAlive).IsEqualTo((ushort)45);
      await Assert.That(res.ResponseInfo).IsEqualTo("resp/prefix");
      await Assert.That(res.ServerReference).IsEqualTo("broker-2.local");
      await Assert.That(res.AuthenticationMethod).IsEqualTo("SCRAM-SHA-256");
      await Assert.That(res.AuthenticationData.HasValue).IsTrue();
      await Assert.That(res.AuthenticationData!.Value.ToArray()).IsEquivalentTo(expectedAuthData);
      await Assert.That(res.UserProperties.Count).IsEqualTo(2);
      await Assert.That(res.UserProperties[0].Name).IsEqualTo("env");
      await Assert.That(Encoding.UTF8.GetString(res.UserProperties[0].Value.Span)).IsEqualTo("prod");
      await Assert.That(res.UserProperties[1].Name).IsEqualTo("env");
      await Assert.That(Encoding.UTF8.GetString(res.UserProperties[1].Value.Span)).IsEqualTo("canary");
   }

   [Test]
   public async Task MessageReceiveContext_HasFailed_ShouldSuppressAckDecrementInFlightAndCleanUpQos2Tracking()
   {
      var receivedClientPackets = new ConcurrentQueue<(MqttPacketType Type, byte[] Bytes)>();
      var pubAckFor11Tcs = new TaskCompletionSource<ushort>(TaskCreationOptions.RunContinuationsAsynchronously);
      var pubRecFor20Tcs = new TaskCompletionSource<ushort>(TaskCreationOptions.RunContinuationsAsynchronously);
      var pubCompFor20Tcs = new TaskCompletionSource<ushort>(TaskCreationOptions.RunContinuationsAsynchronously);

      var harness = new MockBrokerHarness(async (_, packetType, packetBytes, sendPacket) =>
      {
         receivedClientPackets.Enqueue((packetType, packetBytes));
         switch (packetType)
         {
            case MqttPacketType.Connect:
               await sendPacket(EncodeConnAck(new ConnAckPacket { ReasonCode = ConnectReasonCode.Success }));
               break;

            case MqttPacketType.PubAck:
               var ackPid = ReadPacketIdAtVariableHeader(packetBytes);
               if (ackPid == 11) pubAckFor11Tcs.TrySetResult(ackPid);
               break;

            case MqttPacketType.PubRec:
               var recPid = ReadPacketIdAtVariableHeader(packetBytes);
               if (recPid == 20) pubRecFor20Tcs.TrySetResult(recPid);
               break;

            case MqttPacketType.PubComp:
               var compPid = ReadPacketIdAtVariableHeader(packetBytes);
               if (compPid == 20) pubCompFor20Tcs.TrySetResult(compPid);
               break;
         }
      });

      await using var client = new MqttClient(harness.CreateClient());

      var qos1Handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var qos2FailHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var qos2RetryCount = 0;

      client.AddMessageReceiveHandler((ctx, _) =>
      {
         var payload = Encoding.UTF8.GetString(ctx.Message.Payload.Span);
         if (payload == "fail-qos1")
         {
            ctx.HasFailed = true;
            qos1Handled.TrySetResult();
         }
         else if (payload == "fail-qos2")
         {
            ctx.HasFailed = true;
            qos2FailHandled.TrySetResult();
         }
         else if (payload == "retry-qos2")
         {
            Interlocked.Increment(ref qos2RetryCount);
         }

         return ValueTask.CompletedTask;
      });

      // ReceiveMaximum = 1 so any leaked incoming in-flight slot causes ReceiveMaximumExceeded disconnect on next PUBLISH!
      var connRes = await client.ConnectAsync(new ConnectOptionsBuilder(new IPEndPoint(IPAddress.Loopback, 1883))
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("has-failed-client")
         .WithReceiveMaximum(1)
         .Build());
      await Assert.That(connRes.Failed).IsFalse();

      // 1. Incoming QoS 1 with HasFailed = true -> suppresses PUBACK(10) and decrements in-flight count
      await harness.SendToClientAsync(EncodePublishV5("edge/qos1", "fail-qos1"u8, QualityOfServiceType.AtLeastOnce, packetId: 10));
      await qos1Handled.Task.WaitAsync(TimeSpan.FromSeconds(5));
      await Task.Delay(100);

      var ack10Sent = receivedClientPackets.Any(p => p.Type == MqttPacketType.PubAck && ReadPacketIdAtVariableHeader(p.Bytes) == 10);
      await Assert.That(ack10Sent).IsFalse();

      // Follow-up QoS 1 must succeed without hitting ReceiveMaximum=1 disconnect
      await harness.SendToClientAsync(EncodePublishV5("edge/qos1", "ok-qos1"u8, QualityOfServiceType.AtLeastOnce, packetId: 11));
      var acked11 = await pubAckFor11Tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
      await Assert.That(acked11).IsEqualTo((ushort)11);
      await Assert.That(client.IsConnected).IsTrue();

      // 2. Incoming QoS 2 with HasFailed = true -> suppresses PUBREC(20), frees in-flight slot, removes packetId 20 from _incomingQos2Packets
      await harness.SendToClientAsync(EncodePublishV5("edge/qos2", "fail-qos2"u8, QualityOfServiceType.ExactlyOnce, packetId: 20));
      await qos2FailHandled.Task.WaitAsync(TimeSpan.FromSeconds(5));
      await Task.Delay(100);

      var rec20SentBeforeRetry = receivedClientPackets.Any(p => p.Type == MqttPacketType.PubRec && ReadPacketIdAtVariableHeader(p.Bytes) == 20);
      await Assert.That(rec20SentBeforeRetry).IsFalse();

      // Re-sending QoS 2 with the SAME packetId 20 must invoke handler (not treated as duplicate!) and succeed without ReceiveMaximumExceeded
      await harness.SendToClientAsync(EncodePublishV5("edge/qos2", "retry-qos2"u8, QualityOfServiceType.ExactlyOnce, packetId: 20));
      var rec20 = await pubRecFor20Tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
      await Assert.That(rec20).IsEqualTo((ushort)20);
      await Assert.That(Volatile.Read(ref qos2RetryCount)).IsEqualTo(1);
      await Assert.That(client.IsConnected).IsTrue();

      // Complete QoS 2 handshake with PUBREL(20) -> PUBCOMP(20)
      await harness.SendToClientAsync(EncodePubRelV5(20));
      var comp20 = await pubCompFor20Tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
      await Assert.That(comp20).IsEqualTo((ushort)20);

      await client.DisconnectAsync(new DisconnectOptions());
   }

   [Test]
   public async Task MessageReceiveContext_CustomReasonCodeReasonStringAndUserProperties_ShouldEncodeIntoPubAckAndPubRec()
   {
      var pubAckBytesTcs = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
      var pubRecBytesTcs = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);

      var harness = new MockBrokerHarness(async (_, packetType, packetBytes, sendPacket) =>
      {
         switch (packetType)
         {
            case MqttPacketType.Connect:
               await sendPacket(EncodeConnAck(new ConnAckPacket { ReasonCode = ConnectReasonCode.Success }));
               break;

            case MqttPacketType.PubAck:
               pubAckBytesTcs.TrySetResult(packetBytes);
               break;

            case MqttPacketType.PubRec:
               pubRecBytesTcs.TrySetResult(packetBytes);
               break;
         }
      });

      await using var client = new MqttClient(harness.CreateClient());
      client.AddMessageReceiveHandler((ctx, _) =>
      {
         if (ctx.Message.QualityOfService == QualityOfServiceType.AtLeastOnce)
         {
            ctx.ReasonCode = PubAckReasonCode.ImplementationSpecificError;
            ctx.ReasonString = "qos1-custom-reason";
            ctx.ResponseUserProperties.Add("err-tag", "Q1-ERR");
         }
         else if (ctx.Message.QualityOfService == QualityOfServiceType.ExactlyOnce)
         {
            ctx.ReasonCode = PubAckReasonCode.NotAuthorized;
            ctx.ReasonString = "qos2-custom-reason";
            ctx.ResponseUserProperties.Add("err-tag", "Q2-DENY");
         }

         return ValueTask.CompletedTask;
      });

      var connRes = await client.ConnectAsync(new ConnectOptionsBuilder(new IPEndPoint(IPAddress.Loopback, 1883))
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("custom-ack-client")
         .WithReceiveMaximum(1)
         .Build());
      await Assert.That(connRes.Failed).IsFalse();

      // Send incoming QoS 1
      await harness.SendToClientAsync(EncodePublishV5("custom/qos1", "p1"u8, QualityOfServiceType.AtLeastOnce, packetId: 31));
      var rawPubAck = await pubAckBytesTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

      ushort ackPid = 0;
      PubAckReasonCode ackReason = default;
      string? ackReasonStr = null;
      UserPropertyCollection? ackProps = null;
      var ackParserHandler = new TestPacketHandler
      {
         OnPubAck = (in p) =>
         {
            ackPid = p.PacketIdentifier;
            ackReason = p.ReasonCode;
            ackReasonStr = Encoding.UTF8.GetString(p.ReasonStringUtf8Bytes.Span);
            ackProps = UserPropertyCollection.Create(p.PropertiesBytes);
         }
      };

      var ackParser = new PacketParser(new DummyNetworkStream(), ackParserHandler, MqttProtocolVersion.V50);
      var ackReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(rawPubAck));
      var ackDispatch = await ackParser.TryDispatch(ref ackReader, out _);
      await Assert.That(ackDispatch.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(ackPid).IsEqualTo((ushort)31);
      await Assert.That(ackReason).IsEqualTo(PubAckReasonCode.ImplementationSpecificError);
      await Assert.That(ackReasonStr).IsEqualTo("qos1-custom-reason");
      await Assert.That(ackProps!.Count).IsEqualTo(1);
      await Assert.That(ackProps[0].Name).IsEqualTo("err-tag");
      await Assert.That(Encoding.UTF8.GetString(ackProps[0].Value.Span)).IsEqualTo("Q1-ERR");

      // Send incoming QoS 2
      await harness.SendToClientAsync(EncodePublishV5("custom/qos2", "p2"u8, QualityOfServiceType.ExactlyOnce, packetId: 32));
      var rawPubRec = await pubRecBytesTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

      ushort recPid = 0;
      PubRecReasonCode recReason = default;
      string? recReasonStr = null;
      UserPropertyCollection? recProps = null;
      var recParserHandler = new TestPacketHandler
      {
         OnPubRec = (in p) =>
         {
            recPid = p.PacketIdentifier;
            recReason = p.ReasonCode;
            recReasonStr = Encoding.UTF8.GetString(p.ReasonStringUtf8Bytes.Span);
            recProps = UserPropertyCollection.Create(p.PropertiesBytes);
         }
      };

      var recParser = new PacketParser(new DummyNetworkStream(), recParserHandler, MqttProtocolVersion.V50);
      var recReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(rawPubRec));
      var recDispatch = await recParser.TryDispatch(ref recReader, out _);
      await Assert.That(recDispatch.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(recPid).IsEqualTo((ushort)32);
      await Assert.That(recReason).IsEqualTo(PubRecReasonCode.NotAuthorized);
      await Assert.That(recReasonStr).IsEqualTo("qos2-custom-reason");
      await Assert.That(recProps!.Count).IsEqualTo(1);
      await Assert.That(recProps[0].Name).IsEqualTo("err-tag");
      await Assert.That(Encoding.UTF8.GetString(recProps[0].Value.Span)).IsEqualTo("Q2-DENY");

      await client.DisconnectAsync(new DisconnectOptions());
   }

   [Test]
   public async Task Server_ClientSendsFailedPubRec_ShouldAbortQos2FreeReceiveMaxSlotDrainQueueAndFireOnPublishAcknowledged()
   {
      await using var server = MqttServerFactory.CreateBuilder(new MqttServerOptions
         {
            SupportPersistentSessions = true
         })
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var acknowledgedPayloads = new ConcurrentQueue<string>();
      var twoAcksTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      server.Events.OnPublishAcknowledged.Add((ctx, _) =>
      {
         acknowledgedPayloads.Enqueue(Encoding.UTF8.GetString(ctx.PendingPublish.Message.Payload.Span));
         if (acknowledgedPayloads.Count >= 2)
         {
            twoAcksTcs.TrySetResult();
         }

         return ValueTask.CompletedTask;
      });

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var port = ((IPEndPoint)server.Listeners[0].LocalAddress).Port;
      var endpoint = new IPEndPoint(IPAddress.Loopback, port);

      // Raw V5 subscriber with ReceiveMaximum = 1 so msg-2 is queued while msg-1 is in flight
      using var rawSub = new TcpClient();
      await rawSub.ConnectAsync(IPAddress.Loopback, port);
      await using var subStream = rawSub.GetStream();

      var connectWriter = new ArrayBufferWriter<byte>();
      new PacketVersion5Encoder(connectWriter).WriteConnect(new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("qos2-abort-sub")
         .WithReceiveMaximum(1)
         .WithCleanSession(true)
         .Build());
      await subStream.WriteAsync(connectWriter.WrittenMemory);
      var connAck = await ReadNextRawPacketAsync(subStream, TimeSpan.FromSeconds(5));
      await Assert.That((MqttPacketType)(connAck[0] >> 4)).IsEqualTo(MqttPacketType.ConnAck);

      var subWriter = new ArrayBufferWriter<byte>();
      new PacketVersion5Encoder(subWriter).WriteSubscribe(SubscribeOptions.Create()
         .WithTopicFilter("qos2/abort", QualityOfServiceType.ExactlyOnce)
         .Build(), packetIdentifier: 1);
      await subStream.WriteAsync(subWriter.WrittenMemory);
      var subAck = await ReadNextRawPacketAsync(subStream, TimeSpan.FromSeconds(5));
      await Assert.That((MqttPacketType)(subAck[0] >> 4)).IsEqualTo(MqttPacketType.SubAck);

      await using var publisher = MqttClientFactory.CreateTcp();
      await Assert.That((await publisher.ConnectAsync(new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("qos2-abort-pub")
         .Build())).Failed).IsFalse();

      // Publish msg-1 (fills the single ReceiveMaximum slot) and msg-2 (queued)
      await Assert.That((await publisher.PublishAsync(PublishOptions.Create()
         .WithTopic("qos2/abort")
         .WithPayload("msg-1")
         .WithQualityOfService(QualityOfServiceType.ExactlyOnce)
         .Build())).Failed).IsFalse();

      var firstPublish = await ReadNextRawPacketAsync(subStream, TimeSpan.FromSeconds(5));
      await Assert.That((MqttPacketType)(firstPublish[0] >> 4)).IsEqualTo(MqttPacketType.Publish);
      var firstPid = ReadPublishPacketIdV5(firstPublish);
      await Assert.That(ReadPublishPayloadUtf8V5(firstPublish)).IsEqualTo("msg-1");

      await Assert.That((await publisher.PublishAsync(PublishOptions.Create()
         .WithTopic("qos2/abort")
         .WithPayload("msg-2")
         .WithQualityOfService(QualityOfServiceType.ExactlyOnce)
         .Build())).Failed).IsFalse();

      var subSession = await GetServerSessionAsync(server, "qos2-abort-sub");
      await Assert.That(subSession).IsNotNull();
      await WaitUntilAsync(() => Task.FromResult(subSession!.OfflineQueueCount == 1), TimeSpan.FromSeconds(3));

      // Send failed PUBREC (QuotaExceeded >= UnspecifiedError) for msg-1
      var failPubRecWriter = new ArrayBufferWriter<byte>();
      new PacketVersion5Encoder(failPubRecWriter).WritePubRec(new PubRecPacket
      {
         PacketIdentifier = firstPid,
         ReasonCode = PubRecReasonCode.QuotaExceeded
      });
      await subStream.WriteAsync(failPubRecWriter.WrittenMemory);

      // Next packet from server MUST be PUBLISH("msg-2"), NOT PUBREL(firstPid)!
      var nextPacket = await ReadNextRawPacketAsync(subStream, TimeSpan.FromSeconds(5));
      await Assert.That((MqttPacketType)(nextPacket[0] >> 4)).IsEqualTo(MqttPacketType.Publish);
      var secondPid = ReadPublishPacketIdV5(nextPacket);
      await Assert.That(ReadPublishPayloadUtf8V5(nextPacket)).IsEqualTo("msg-2");

      // Complete msg-2 normally
      var okPubRecWriter = new ArrayBufferWriter<byte>();
      new PacketVersion5Encoder(okPubRecWriter).WritePubRec(new PubRecPacket
      {
         PacketIdentifier = secondPid,
         ReasonCode = PubRecReasonCode.Success
      });
      await subStream.WriteAsync(okPubRecWriter.WrittenMemory);

      var pubRel = await ReadNextRawPacketAsync(subStream, TimeSpan.FromSeconds(5));
      await Assert.That((MqttPacketType)(pubRel[0] >> 4)).IsEqualTo(MqttPacketType.PubRel);
      await Assert.That(ReadPacketIdAtVariableHeader(pubRel)).IsEqualTo(secondPid);

      var pubCompWriter = new ArrayBufferWriter<byte>();
      new PacketVersion5Encoder(pubCompWriter).WritePubComp(new PubCompPacket
      {
         PacketIdentifier = secondPid,
         ReasonCode = PubCompReasonCode.Success
      });
      await subStream.WriteAsync(pubCompWriter.WrittenMemory);

      await twoAcksTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
      await WaitUntilAsync(() => Task.FromResult(subSession!.GetUnacknowledgedPublishCount() == 0), TimeSpan.FromSeconds(3));

      await Assert.That(acknowledgedPayloads.ToArray()).IsEquivalentTo(["msg-1", "msg-2"]);
      await Assert.That(subSession!.OfflineQueueCount).IsEqualTo(0);

      await publisher.DisconnectAsync(new DisconnectOptions());
   }

   [Test]
   public async Task Client_PublishQos2_WhenBrokerReturnsPubCompPacketIdentifierNotFound_ShouldReturnUnspecifiedErrorWithMetadata()
   {
      var harness = new MockBrokerHarness(async (_, packetType, packetBytes, sendPacket) =>
      {
         switch (packetType)
         {
            case MqttPacketType.Connect:
               await sendPacket(EncodeConnAck(new ConnAckPacket { ReasonCode = ConnectReasonCode.Success }));
               break;

            case MqttPacketType.Publish:
               var pubPid = ReadPublishPacketIdV5(packetBytes);
               await sendPacket(EncodePubRecV5(pubPid, PubRecReasonCode.Success));
               break;

            case MqttPacketType.PubRel:
               var relPid = ReadPacketIdAtVariableHeader(packetBytes);
               var userProps = new Common.Builders.Common.UserPropertyListBuilder();
               userProps.Add("source", "mock-broker");
               var compWriter = new ArrayBufferWriter<byte>();
               new PacketVersion5Encoder(compWriter).WritePubComp(new PubCompPacket
               {
                  PacketIdentifier = relPid,
                  ReasonCode = PubCompReasonCode.PacketIdentifierNotFound,
                  ReasonStringUtf8Bytes = Encoding.UTF8.GetBytes("packet-id-expired"),
                  PropertiesBytes = userProps.WrittenMemory
               });
               await sendPacket(compWriter.WrittenSpan.ToArray());
               break;
         }
      });

      await using var client = new MqttClient(harness.CreateClient());
      var connRes = await client.ConnectAsync(new ConnectOptionsBuilder(new IPEndPoint(IPAddress.Loopback, 1883))
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("pubcomp-notfound-client")
         .Build());
      await Assert.That(connRes.Failed).IsFalse();

      var pubRes = await client.PublishAsync(PublishOptions.Create()
         .WithTopic("qos2/pubcomp-notfound")
         .WithPayload("hello-qos2")
         .WithQualityOfService(QualityOfServiceType.ExactlyOnce)
         .Build());

      await Assert.That(pubRes.Failed).IsFalse();
      await Assert.That(pubRes.Success.ReasonCode).IsEqualTo(PubAckReasonCode.UnspecifiedError);
      await Assert.That(pubRes.Success.ReasonString).IsEqualTo("packet-id-expired");
      await Assert.That(pubRes.Success.UserProperties.Count).IsEqualTo(1);
      await Assert.That(pubRes.Success.UserProperties[0].Name).IsEqualTo("source");
      await Assert.That(Encoding.UTF8.GetString(pubRes.Success.UserProperties[0].Value.Span)).IsEqualTo("mock-broker");

      await client.DisconnectAsync(new DisconnectOptions());
   }

   [Test]
   public async Task LastWill_GracefulNormalDisconnectCancelsWill_WhileDisconnectWithWillMessagePublishesWill()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var endpoint = new IPEndPoint(IPAddress.Loopback, ((IPEndPoint)server.Listeners[0].LocalAddress).Port);

      var receivedWills = new ConcurrentQueue<string>();
      var withWillTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

      await using var monitor = MqttClientFactory.CreateTcp();
      monitor.AddMessageReceiveHandler((ctx, _) =>
      {
         var payload = Encoding.UTF8.GetString(ctx.Message.Payload.Span);
         receivedWills.Enqueue(payload);
         if (payload == "will-on-0x04")
         {
            withWillTcs.TrySetResult(payload);
         }

         return ValueTask.CompletedTask;
      });

      await Assert.That((await monitor.ConnectAsync(new ConnectOptionsBuilder(endpoint).WithClientId("will-edge-monitor").Build())).Failed).IsFalse();
      await Assert.That((await monitor.SubscribeAsync(SubscribeOptions.Create()
         .WithTopicFilter("will/graceful/+", QualityOfServiceType.AtLeastOnce)
         .Build())).Failed).IsFalse();

      // 1. NormalDisconnection (0x00) cancels Will
      await using (var normalClient = MqttClientFactory.CreateTcp())
      {
         await Assert.That((await normalClient.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("will-normal-disc")
            .WithWill("will/graceful/normal", "must-not-fire"u8.ToArray(), QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         await normalClient.DisconnectAsync(new DisconnectOptions
         {
            ReasonCode = DisconnectReasonCode.NormalDisconnection
         });
      }

      await Task.Delay(300);
      await Assert.That(receivedWills.ToArray()).IsEmpty();

      // 2. DisconnectWithWillMessage (0x04) publishes Will even on graceful DISCONNECT
      await using (var willClient = MqttClientFactory.CreateTcp())
      {
         await Assert.That((await willClient.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("will-0x04-disc")
            .WithWill("will/graceful/explicit", "will-on-0x04"u8.ToArray(), QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         await willClient.DisconnectAsync(new DisconnectOptions
         {
            ReasonCode = DisconnectReasonCode.DisconnectWithWillMessage
         });
      }

      var firedPayload = await withWillTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
      await Assert.That(firedPayload).IsEqualTo("will-on-0x04");
      await Assert.That(receivedWills.ToArray()).IsEquivalentTo(["will-on-0x04"]);

      await monitor.DisconnectAsync(new DisconnectOptions());
   }

   [Test]
   public async Task LastWill_PersistentSessionExpiryShorterThanWillDelay_ShouldPublishWillOnSessionExpiry()
   {
      var serverOptions = new MqttServerOptionsBuilder()
         .WithSupportPersistentSessions(true)
         .WithKeepAliveInterval(TimeSpan.FromMilliseconds(100))
         .Build();

      await using var server = MqttServerFactory.CreateBuilder(serverOptions)
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();
      var endpoint = new IPEndPoint(IPAddress.Loopback, ((IPEndPoint)server.Listeners[0].LocalAddress).Port);

      var willTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
      await using var monitor = MqttClientFactory.CreateTcp();
      monitor.AddMessageReceiveHandler((ctx, _) =>
      {
         willTcs.TrySetResult(Encoding.UTF8.GetString(ctx.Message.Payload.Span));
         return ValueTask.CompletedTask;
      });

      await Assert.That((await monitor.ConnectAsync(new ConnectOptionsBuilder(endpoint).WithClientId("will-expiry-monitor").Build())).Failed).IsFalse();
      await Assert.That((await monitor.SubscribeAsync(SubscribeOptions.Create()
         .WithTopicFilter("will/session-expiry", QualityOfServiceType.AtLeastOnce)
         .Build())).Failed).IsFalse();

      var worker = MqttClientFactory.CreateTcp();
      await Assert.That((await worker.ConnectAsync(new ConnectOptionsBuilder(endpoint)
         .WithProtocolVersion(MqttProtocolVersion.V50)
         .WithClientId("will-expiry-worker")
         .WithCleanSession(false)
         .WithSessionExpiryInterval(1)
         .WithWill("will/session-expiry", "expired-before-will-delay"u8.ToArray(), QualityOfServiceType.AtLeastOnce)
         .WithWillDelayInterval(30)
         .Build())).Failed).IsFalse();

      // Ungraceful drop starts 30s WillDelay timer, while session expires after 1s
      var sw = Stopwatch.StartNew();
      await worker.DisposeAsync();

      var willPayload = await willTcs.Task.WaitAsync(TimeSpan.FromSeconds(6));
      sw.Stop();

      await Assert.That(willPayload).IsEqualTo("expired-before-will-delay");
      // Must fire due to ~1s SessionExpiryInterval rather than waiting 30s WillDelayInterval
      await Assert.That(sw.Elapsed).IsGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(800));
      await Assert.That(sw.Elapsed).IsLessThan(TimeSpan.FromSeconds(6));

      await monitor.DisconnectAsync(new DisconnectOptions());
   }

   private sealed class DelegateCredentialsProvider(
      Func<ConnectOptions, CancellationToken, ValueTask<MqttCredentials>> factory)
      : IMqttCredentialsProvider
   {
      public ValueTask<MqttCredentials> GetCredentialsAsync(
         ConnectOptions options,
         CancellationToken cancellationToken = default)
         => factory(options, cancellationToken);
   }

   private static async Task<MqttSession?> GetServerSessionAsync(MqttServer server, string clientId)
   {
      var clientIdBytes = Encoding.UTF8.GetBytes(clientId);
      using var clients = await server.ClientSessions.GetClients();
      foreach (var client in clients.WrittenSpan)
      {
         if (client.ClientIdUtf8Bytes.Span.SequenceEqual(clientIdBytes))
         {
            return client.MqttSession;
         }
      }

      return null;
   }

   private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan timeout)
   {
      var deadline = DateTime.UtcNow + timeout;
      while (DateTime.UtcNow < deadline)
      {
         if (await condition())
         {
            return;
         }

         await Task.Delay(20);
      }

      throw new TimeoutException($"Condition was not met within {timeout.TotalSeconds:F1}s.");
   }

   private static byte[] EncodeConnAck(ConnAckPacket packet)
   {
      var buffer = new ArrayBufferWriter<byte>();
      new PacketVersion5Encoder(buffer).WriteConnAck(in packet);
      return buffer.WrittenSpan.ToArray();
   }

   private static byte[] EncodeSubAck(ushort packetId, SubscribeReasonCode reasonCode)
   {
      var buffer = new ArrayBufferWriter<byte>();
      new PacketVersion5Encoder(buffer).WriteSubAck(new SubAckPacket
      {
         PacketIdentifier = packetId,
         ReturnCodesBytes = new[] { (byte)reasonCode }
      });
      return buffer.WrittenSpan.ToArray();
   }

   private static byte[] EncodePublishV5(string topic, ReadOnlySpan<byte> payload, QualityOfServiceType qos, ushort packetId)
   {
      var buffer = new ArrayBufferWriter<byte>();
      new PacketVersion5Encoder(buffer).WritePublish(new PublishPacket
      {
         TopicUtf8Bytes = new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(topic)),
         Payload = new ReadOnlySequence<byte>(payload.ToArray()),
         QualityOfService = qos,
         PacketIdentifier = packetId
      });
      return buffer.WrittenSpan.ToArray();
   }

   private static byte[] EncodePubRecV5(ushort packetId, PubRecReasonCode reasonCode)
   {
      var buffer = new ArrayBufferWriter<byte>();
      new PacketVersion5Encoder(buffer).WritePubRec(new PubRecPacket
      {
         PacketIdentifier = packetId,
         ReasonCode = reasonCode
      });
      return buffer.WrittenSpan.ToArray();
   }

   private static byte[] EncodePubRelV5(ushort packetId)
   {
      var buffer = new ArrayBufferWriter<byte>();
      new PacketVersion5Encoder(buffer).WritePubRel(new PubRelPacket
      {
         PacketIdentifier = packetId,
         ReasonCode = PubRelReasonCode.Success
      });
      return buffer.WrittenSpan.ToArray();
   }

   private static ushort ReadPacketIdAtVariableHeader(ReadOnlySpan<byte> packet)
   {
      var offset = 1;
      byte b;
      do
      {
         b = packet[offset++];
      }
      while ((b & 0x80) != 0);

      return (ushort)((packet[offset] << 8) | packet[offset + 1]);
   }

   private static ushort ReadPublishPacketIdV5(ReadOnlySpan<byte> packet)
   {
      var offset = 1;
      byte b;
      do
      {
         b = packet[offset++];
      }
      while ((b & 0x80) != 0);

      var topicLen = (packet[offset] << 8) | packet[offset + 1];
      offset += 2 + topicLen;
      return (ushort)((packet[offset] << 8) | packet[offset + 1]);
   }

   private static string ReadPublishPayloadUtf8V5(ReadOnlySpan<byte> packet)
   {
      var offset = 1;
      byte b;
      do
      {
         b = packet[offset++];
      }
      while ((b & 0x80) != 0);

      var qos = (packet[0] >> 1) & 0x03;
      var topicLen = (packet[offset] << 8) | packet[offset + 1];
      offset += 2 + topicLen;
      if (qos > 0)
      {
         offset += 2;
      }

      var propsLen = 0;
      var multiplier = 1;
      do
      {
         b = packet[offset++];
         propsLen += (b & 0x7F) * multiplier;
         multiplier *= 128;
      }
      while ((b & 0x80) != 0);

      offset += propsLen;
      return Encoding.UTF8.GetString(packet[offset..]);
   }

   private static async Task<byte[]> ReadNextRawPacketAsync(NetworkStream stream, TimeSpan timeout)
   {
      using var cts = new CancellationTokenSource(timeout);
      var header = new List<byte>(5);
      var one = new byte[1];

      var first = await stream.ReadAsync(one, cts.Token);
      if (first == 0)
      {
         throw new EndOfStreamException("Connection closed before packet header.");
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
            throw new EndOfStreamException("Connection closed while reading VBI remaining length.");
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
            throw new EndOfStreamException("Connection closed before full packet body.");
         }

         read += n;
      }

      return packet;
   }

   private sealed class MockBrokerHarness(
      Func<MockBrokerHarness, MqttPacketType, byte[], Func<byte[], Task>, Task> onClientPacket)
   {
      private MockStream? _activeStream;
      private readonly AsyncLock _writeLock = new();

      public INetworkClient CreateClient() => new MockNetworkClient(this);

      public async Task SendToClientAsync(byte[] bytes)
      {
         if (_activeStream is { } stream)
         {
            using (await _writeLock.LockAsync())
            {
               await stream.ServerToClientWriter.WriteAsync(bytes);
               await stream.ServerToClientWriter.FlushAsync();
            }
         }
      }

      private async Task PumpClientPacketsAsync(MockStream stream)
      {
         var reader = stream.ClientToServerReader;
         try
         {
            while (true)
            {
               var result = await reader.ReadAsync();
               var buffer = result.Buffer;
               if (result.IsCanceled || (buffer.IsEmpty && result.IsCompleted)) break;

               var consumed = buffer.Start;
               var examined = buffer.End;

               while (TryReadFrame(ref buffer, out var frame))
               {
                  var packetType = (MqttPacketType)(frame[0] >> 4);
                  await onClientPacket(this, packetType, frame, SendToClientAsync);
                  consumed = buffer.Start;
               }

               reader.AdvanceTo(consumed, examined);
               if (result.IsCompleted) break;
            }
         }
         catch
         {
            // ignored on teardown
         }
      }

      private static bool TryReadFrame(ref ReadOnlySequence<byte> buffer, out byte[] frame)
      {
         frame = [];
         if (buffer.Length < 2) return false;

         var sr = new SequenceReader<byte>(buffer);
         if (!sr.TryRead(out _)) return false;

         var multiplier = 1;
         var remaining = 0;
         byte encoded;
         do
         {
            if (!sr.TryRead(out encoded)) return false;
            remaining += (encoded & 0x7F) * multiplier;
            multiplier *= 128;
         }
         while ((encoded & 0x80) != 0);

         var headerLen = (int)sr.Consumed;
         if (buffer.Length < headerLen + remaining) return false;

         frame = buffer.Slice(0, headerLen + remaining).ToArray();
         buffer = buffer.Slice(headerLen + remaining);
         return true;
      }

      private sealed class MockNetworkClient(MockBrokerHarness harness) : INetworkClient
      {
         public TransportKind Transport => TransportKind.Unknown;
         public bool IsConnected => Session is not null;
         public NetworkClientStats Stats => default;
         public INetworkSession? Session { get; private set; }
         public EndPoint? LocalAddress => new IPEndPoint(IPAddress.Loopback, 0);
         public EndPoint? RemoteAddress => new IPEndPoint(IPAddress.Loopback, 1883);

         public ValueTask<Result<INetworkSession, NetworkCodeError>> ConnectAsync(EndPoint endPoint, CancellationToken ct = default)
         {
            var session = new MockSession(harness);
            Session = session;
            return ValueTask.FromResult<Result<INetworkSession, NetworkCodeError>>(session);
         }

         public async ValueTask DisconnectAsync(CancellationToken ct = default)
         {
            if (Session is { } session)
            {
               Session = null;
               await session.DisposeAsync();
            }
         }

         public ValueTask DisposeAsync() => DisconnectAsync();
      }

      private sealed class MockSession(MockBrokerHarness harness) : INetworkSession
      {
         public Guid Id { get; } = Guid.NewGuid();
         public EndPoint RemoteAddress => new IPEndPoint(IPAddress.Loopback, 1883);
         public EndPoint LocalAddress => new IPEndPoint(IPAddress.Loopback, 0);
         public bool IsSupportingMultiplexing => false;
         public bool IsSupportingUnidirectional => false;
         public CancellationToken SessionClosedToken => CancellationToken.None;
         public INetworkPropertyStore Properties { get; } = new NetworkPropertyStore();
         public NetworkStats Stats => default;
         public DateTimeOffset CreatedAt { get; } = DateTimeOffset.UtcNow;
         public TransportKind Transport => TransportKind.Unknown;
         public NetworkSecurityInfo SecurityInfo => new(IsEncrypted: false);
         public NetworkSessionStats SessionStats => default;
         public IReadOnlyCollection<INetworkStream> ActiveStreams => [];

         public ValueTask<Result<INetworkStream, NetworkCodeError>> AcceptStreamAsync(CancellationToken ct = default)
            => throw new NotSupportedException();

         public ValueTask<Result<INetworkStream, NetworkCodeError>> OpenStreamAsync(
            NetworkStreamDirection direction = NetworkStreamDirection.Bidirectional, CancellationToken ct = default)
         {
            var stream = new MockStream(this);
            harness._activeStream = stream;
            _ = Task.Run(() => harness.PumpClientPacketsAsync(stream));
            return ValueTask.FromResult<Result<INetworkStream, NetworkCodeError>>(stream);
         }

         public async ValueTask DisposeAsync()
         {
            if (harness._activeStream is { } stream)
            {
               await stream.DisposeAsync();
            }
         }
      }

      private sealed class MockStream : INetworkStream
      {
         private readonly AsyncLock _clientWriterLock = new();
         private readonly Pipe _clientToServer = new();
         private readonly Pipe _serverToClient = new();
         private readonly DuplexPipePair _transport;

         public MockStream(INetworkSession session)
         {
            Session = session;
            _transport = new DuplexPipePair(_serverToClient.Reader, _clientToServer.Writer);
         }

         public long StreamId => 1;
         public INetworkSession Session { get; }
         public NetworkStreamDirection Direction => NetworkStreamDirection.Bidirectional;
         public IDuplexPipe Transport => _transport;
         public NetworkStats Stats { get; set; }
         public DateTimeOffset CreatedAt { get; } = DateTimeOffset.UtcNow;

         public PipeReader ClientToServerReader => _clientToServer.Reader;
         public PipeWriter ServerToClientWriter => _serverToClient.Writer;

         public ValueTask<LockReleaser> AcquireWriterLock(CancellationToken cancellationToken = default)
            => _clientWriterLock.LockAsync(cancellationToken);

         public async ValueTask DisposeAsync()
         {
            await _clientToServer.Writer.CompleteAsync();
            await _serverToClient.Writer.CompleteAsync();
         }
      }

      private sealed class DuplexPipePair(PipeReader input, PipeWriter output) : IDuplexPipe
      {
         public PipeReader Input { get; } = input;
         public PipeWriter Output { get; } = output;
      }
   }
}
