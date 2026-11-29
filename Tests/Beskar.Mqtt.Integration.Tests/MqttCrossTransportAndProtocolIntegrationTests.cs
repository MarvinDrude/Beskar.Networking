using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Quic;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using Beskar.Mqtt.Client;
using Beskar.Mqtt.Common.Builders.Connecting;
using Beskar.Mqtt.Common.Builders.Disconnecting;
using Beskar.Mqtt.Common.Builders.Publishing;
using Beskar.Mqtt.Common.Builders.Subscribing;
using Beskar.Mqtt.Common.Builders.Unsubscribing;
using Beskar.Mqtt.Common.Interfaces;
using Beskar.Mqtt.Common.Telemetry;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Protocol.Models;
using Beskar.Mqtt.Server;
using Beskar.Mqtt.Server.Options;
using Beskar.Networking.Abstractions.Backoffs;
using Beskar.Networking.Abstractions.Options;
using Beskar.Networking.Transports.Quic;
using MQTTnet;
using MQTTnet.Protocol;
using BeskarProtocolVersion = Beskar.Mqtt.Protocol.Enums.MqttProtocolVersion;
using MqttNetFactory = MQTTnet.MqttClientFactory;
using MqttNetProtocolVersion = MQTTnet.Formatter.MqttProtocolVersion;

namespace Beskar.Mqtt.Integration.Tests;

[NotInParallel]
public sealed class MqttCrossTransportAndProtocolIntegrationTests
{
   [Test]
   public async Task SingleServer_TcpAndWebSocket_ShouldBridgeQos012RetainedPropertiesAndRequestResponse()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .UseWs(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var tcpEndpoint = (IPEndPoint)server.Listeners[0].LocalAddress;
         var wsEndpoint = (IPEndPoint)server.Listeners[1].LocalAddress;

         await using var tcpClient = Beskar.Mqtt.Client.MqttClientFactory.CreateTcp();
         await using var wsClient = Beskar.Mqtt.Client.MqttClientFactory.CreateWs();

         await Assert.That((await tcpClient.ConnectAsync(new ConnectOptionsBuilder(tcpEndpoint)
            .WithProtocolVersion(BeskarProtocolVersion.V50)
            .WithClientId("bridge-tcp")
            .WithTimeout(TimeSpan.FromSeconds(5))
            .Build())).Failed).IsFalse();

         await Assert.That((await wsClient.ConnectAsync(new ConnectOptionsBuilder(wsEndpoint)
            .WithProtocolVersion(BeskarProtocolVersion.V50)
            .WithClientId("bridge-ws")
            .WithTimeout(TimeSpan.FromSeconds(5))
            .Build())).Failed).IsFalse();

         // --- 1. TCP -> WS across QoS 0, 1, 2 with V5 properties & retained ---
         var wsReceived = new ConcurrentDictionary<string, MqttPublishMessage>();
         var wsAllReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         wsClient.AddMessageReceiveHandler(async (ctx, ct) =>
         {
            if (ctx.Message.Topic == "rpc/tcp-to-ws")
            {
               var req = Encoding.UTF8.GetString(ctx.Message.Payload.Span);
               await ctx.RespondAsync($"WS-REPLY:{req}", QualityOfServiceType.AtLeastOnce, ct);
               return;
            }

            if (ctx.Message.Topic.StartsWith("cross/tcp-to-ws/", StringComparison.Ordinal))
            {
               wsReceived[ctx.Message.Topic] = ctx.Message;
               if (wsReceived.Count == 3)
               {
                  wsAllReceived.TrySetResult();
               }
            }
         });

         await Assert.That((await wsClient.SubscribeAsync(SubscribeOptions.Create()
            .WithTopicFilter("cross/tcp-to-ws/+", QualityOfServiceType.ExactlyOnce)
            .WithTopicFilter("rpc/tcp-to-ws", QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         var tcpCorr = new byte[] { 0x0A, 0x0B, 0x0C };
         foreach (var qos in new[] { QualityOfServiceType.AtMostOnce, QualityOfServiceType.AtLeastOnce, QualityOfServiceType.ExactlyOnce })
         {
            var isRetained = qos == QualityOfServiceType.ExactlyOnce;
            var pubRes = await tcpClient.PublishAsync(PublishOptions.Create()
               .WithTopic($"cross/tcp-to-ws/qos{(int)qos}")
               .WithPayload($"from-tcp-qos{(int)qos}")
               .WithQualityOfService(qos)
               .WithRetain(isRetained)
               .WithPayloadFormat(PayloadFormat.CharacterData)
               .WithContentType("text/plain")
               .WithMessageExpiryInterval(120)
               .WithResponseTopic("cross/ack")
               .WithCorrelationData(tcpCorr)
               .WithUserProperty("origin", "tcp")
               .WithUserProperty("qos", ((int)qos).ToString())
               .Build());
            await Assert.That(pubRes.Failed).IsFalse();
         }

         await wsAllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));

         foreach (var qos in new[] { QualityOfServiceType.AtMostOnce, QualityOfServiceType.AtLeastOnce, QualityOfServiceType.ExactlyOnce })
         {
            var msg = wsReceived[$"cross/tcp-to-ws/qos{(int)qos}"];
            await Assert.That(Encoding.UTF8.GetString(msg.Payload.Span)).IsEqualTo($"from-tcp-qos{(int)qos}");
            await Assert.That(msg.QualityOfService).IsEqualTo(qos);
            await Assert.That(msg.PayloadFormat).IsEqualTo(PayloadFormat.CharacterData);
            await Assert.That(msg.ContentType).IsEqualTo("text/plain");
            await Assert.That(msg.MessageExpiryInterval).IsGreaterThan(0u);
            await Assert.That(msg.ResponseTopic).IsEqualTo("cross/ack");
            await Assert.That(msg.CorrelationData!.Value.ToArray()).IsEquivalentTo(tcpCorr);

            var props = msg.UserProperties.ToDictionary(p => p.Name, p => Encoding.UTF8.GetString(p.Value.Span));
            await Assert.That(props["origin"]).IsEqualTo("tcp");
            await Assert.That(props["qos"]).IsEqualTo(((int)qos).ToString());
         }

         // Verify retained message published by TCP is delivered to late WS subscriber
         var lateRetainedTcs = new TaskCompletionSource<MqttPublishMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
         await using (var lateWs = Beskar.Mqtt.Client.MqttClientFactory.CreateWs())
         {
            lateWs.AddMessageReceiveHandler((ctx, _) =>
            {
               lateRetainedTcs.TrySetResult(ctx.Message);
               return ValueTask.CompletedTask;
            });

            await Assert.That((await lateWs.ConnectAsync(new ConnectOptionsBuilder(wsEndpoint)
               .WithProtocolVersion(BeskarProtocolVersion.V50)
               .WithClientId("bridge-ws-late")
               .Build())).Failed).IsFalse();

            await Assert.That((await lateWs.SubscribeAsync(SubscribeOptions.Create()
               .WithTopicFilter("cross/tcp-to-ws/qos2", QualityOfServiceType.AtLeastOnce)
               .Build())).Failed).IsFalse();

            var retainedMsg = await lateRetainedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.That(retainedMsg.Retain).IsTrue();
            await Assert.That(Encoding.UTF8.GetString(retainedMsg.Payload.Span)).IsEqualTo("from-tcp-qos2");
            await lateWs.DisconnectAsync(new DisconnectOptions());
         }

         // --- 2. WS -> TCP across QoS 0, 1, 2 with V5 properties ---
         var tcpReceived = new ConcurrentDictionary<string, MqttPublishMessage>();
         var tcpAllReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         tcpClient.AddMessageReceiveHandler(async (ctx, ct) =>
         {
            if (ctx.Message.Topic == "rpc/ws-to-tcp")
            {
               var req = Encoding.UTF8.GetString(ctx.Message.Payload.Span);
               await ctx.RespondAsync($"TCP-REPLY:{req}", QualityOfServiceType.AtLeastOnce, ct);
               return;
            }

            if (ctx.Message.Topic.StartsWith("cross/ws-to-tcp/", StringComparison.Ordinal))
            {
               tcpReceived[ctx.Message.Topic] = ctx.Message;
               if (tcpReceived.Count == 3)
               {
                  tcpAllReceived.TrySetResult();
               }
            }
         });

         await Assert.That((await tcpClient.SubscribeAsync(SubscribeOptions.Create()
            .WithTopicFilter("cross/ws-to-tcp/+", QualityOfServiceType.ExactlyOnce)
            .WithTopicFilter("rpc/ws-to-tcp", QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         foreach (var qos in new[] { QualityOfServiceType.AtMostOnce, QualityOfServiceType.AtLeastOnce, QualityOfServiceType.ExactlyOnce })
         {
            var pubRes = await wsClient.PublishAsync(PublishOptions.Create()
               .WithTopic($"cross/ws-to-tcp/qos{(int)qos}")
               .WithPayload($"from-ws-qos{(int)qos}")
               .WithQualityOfService(qos)
               .WithContentType("application/octet-stream")
               .WithUserProperty("origin", "ws")
               .Build());
            await Assert.That(pubRes.Failed).IsFalse();
         }

         await tcpAllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
         foreach (var qos in new[] { QualityOfServiceType.AtMostOnce, QualityOfServiceType.AtLeastOnce, QualityOfServiceType.ExactlyOnce })
         {
            var msg = tcpReceived[$"cross/ws-to-tcp/qos{(int)qos}"];
            await Assert.That(Encoding.UTF8.GetString(msg.Payload.Span)).IsEqualTo($"from-ws-qos{(int)qos}");
            await Assert.That(msg.ContentType).IsEqualTo("application/octet-stream");
            await Assert.That(msg.UserProperties[0].Name).IsEqualTo("origin");
            await Assert.That(Encoding.UTF8.GetString(msg.UserProperties[0].Value.Span)).IsEqualTo("ws");
         }

         // --- 3. Bidirectional Request/Response across TCP <-> WS ---
         var tcpToWsResp = await tcpClient.RequestAsync("rpc/tcp-to-ws", "PING-1"u8.ToArray(), TimeSpan.FromSeconds(5));
         await Assert.That(tcpToWsResp.Failed).IsFalse();
         await Assert.That(Encoding.UTF8.GetString(tcpToWsResp.Success!.Payload.Span)).IsEqualTo("WS-REPLY:PING-1");

         var wsToTcpResp = await wsClient.RequestAsync("rpc/ws-to-tcp", "PING-2"u8.ToArray(), TimeSpan.FromSeconds(5));
         await Assert.That(wsToTcpResp.Failed).IsFalse();
         await Assert.That(Encoding.UTF8.GetString(wsToTcpResp.Success!.Payload.Span)).IsEqualTo("TCP-REPLY:PING-2");

         await tcpClient.DisconnectAsync(new DisconnectOptions());
         await wsClient.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task Quic_EndToEnd_ConnectSubscribePublishQos012AndDisconnect_ShouldSucceed()
   {
      if (!QuicConnection.IsSupported || !QuicListener.IsSupported)
      {
         return;
      }

      await using var server = MqttServerFactory.CreateBuilder()
         .UseQuic(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var quicEndpoint = (IPEndPoint)server.Listeners[0].LocalAddress;

         static QuicTransportOptions CreateClientQuicOptions() => new()
         {
            SslClientOptions = new SslClientAuthenticationOptions
            {
               ApplicationProtocols = [new SslApplicationProtocol("beskar-quic")],
               RemoteCertificateValidationCallback = (_, _, _, _) => true
            }
         };

         await using var sub = Beskar.Mqtt.Client.MqttClientFactory.CreateQuic(CreateClientQuicOptions());
         await using var pub = Beskar.Mqtt.Client.MqttClientFactory.CreateQuic(CreateClientQuicOptions());

         var received = new ConcurrentDictionary<string, string>();
         var allReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         sub.AddMessageReceiveHandler((ctx, _) =>
         {
            received[ctx.Message.Topic] = Encoding.UTF8.GetString(ctx.Message.Payload.Span);
            if (received.Count == 3)
            {
               allReceived.TrySetResult();
            }

            return ValueTask.CompletedTask;
         });

         await Assert.That((await sub.ConnectAsync(new ConnectOptionsBuilder(quicEndpoint)
            .WithProtocolVersion(BeskarProtocolVersion.V50)
            .WithClientId("quic-sub")
            .WithTimeout(TimeSpan.FromSeconds(5))
            .Build())).Failed).IsFalse();

         await Assert.That((await pub.ConnectAsync(new ConnectOptionsBuilder(quicEndpoint)
            .WithProtocolVersion(BeskarProtocolVersion.V50)
            .WithClientId("quic-pub")
            .WithTimeout(TimeSpan.FromSeconds(5))
            .Build())).Failed).IsFalse();

         await Assert.That((await sub.SubscribeAsync(SubscribeOptions.Create()
            .WithTopicFilter("quic/qos/+", QualityOfServiceType.ExactlyOnce)
            .Build())).Failed).IsFalse();

         foreach (var qos in new[] { QualityOfServiceType.AtMostOnce, QualityOfServiceType.AtLeastOnce, QualityOfServiceType.ExactlyOnce })
         {
            var pubRes = await pub.PublishAsync(PublishOptions.Create()
               .WithTopic($"quic/qos/{(int)qos}")
               .WithPayload($"quic-payload-{(int)qos}")
               .WithQualityOfService(qos)
               .Build());
            await Assert.That(pubRes.Failed).IsFalse();
         }

         await allReceived.Task.WaitAsync(TimeSpan.FromSeconds(10));
         await Assert.That(received["quic/qos/0"]).IsEqualTo("quic-payload-0");
         await Assert.That(received["quic/qos/1"]).IsEqualTo("quic-payload-1");
         await Assert.That(received["quic/qos/2"]).IsEqualTo("quic-payload-2");

         await sub.DisconnectAsync(new DisconnectOptions());
         await pub.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task Mqtt311_TcpEndToEnd_PersistentSessionOfflineQueuingAndLastWill_ShouldWork()
   {
      await using var server = MqttServerFactory.CreateBuilder(new MqttServerOptions
         {
            SupportPersistentSessions = true
         })
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var endpoint = (IPEndPoint)server.Listeners[0].LocalAddress;

         // 1. V3.1.1 persistent subscriber connects with CleanSession=false, subscribes, then disconnects
         await using (var sub1 = Beskar.Mqtt.Client.MqttClientFactory.CreateTcp())
         {
            var c1 = await sub1.ConnectAsync(new ConnectOptionsBuilder(endpoint)
               .WithProtocolVersion(BeskarProtocolVersion.V311)
               .WithClientId("v311-persistent-sub")
               .WithCleanSession(false)
               .Build());
            await Assert.That(c1.Failed).IsFalse();
            await Assert.That(c1.Success!.IsSessionPresent).IsFalse();

            var s1 = await sub1.SubscribeAsync(SubscribeOptions.Create()
               .WithTopicFilter("v311/offline", QualityOfServiceType.AtLeastOnce)
               .Build());
            await Assert.That(s1.Failed).IsFalse();

            await sub1.DisconnectAsync(new DisconnectOptions());
         }

         await WaitUntilAsync(async () =>
         {
            using var clients = await server.ClientSessions.GetClients();
            return clients.WrittenSpan.Length == 0;
         }, TimeSpan.FromSeconds(3));

         // 2. Publish 2 QoS 1 messages while V3.1.1 subscriber is offline
         await using (var pub = Beskar.Mqtt.Client.MqttClientFactory.CreateTcp())
         {
            await Assert.That((await pub.ConnectAsync(new ConnectOptionsBuilder(endpoint)
               .WithProtocolVersion(BeskarProtocolVersion.V311)
               .WithClientId("v311-pub")
               .WithCleanSession(true)
               .Build())).Failed).IsFalse();

            await Assert.That((await pub.PublishAsync(PublishOptions.Create()
               .WithTopic("v311/offline")
               .WithPayload("offline-1")
               .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
               .Build())).Failed).IsFalse();

            await Assert.That((await pub.PublishAsync(PublishOptions.Create()
               .WithTopic("v311/offline")
               .WithPayload("offline-2")
               .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
               .Build())).Failed).IsFalse();

            await pub.DisconnectAsync(new DisconnectOptions());
         }

         // 3. Reconnect V3.1.1 subscriber without re-subscribing -> IsSessionPresent == true & both offline messages delivered
         var offlineReceived = new ConcurrentQueue<string>();
         var bothReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         await using (var sub2 = Beskar.Mqtt.Client.MqttClientFactory.CreateTcp())
         {
            sub2.AddMessageReceiveHandler((ctx, _) =>
            {
               offlineReceived.Enqueue(Encoding.UTF8.GetString(ctx.Message.Payload.Span));
               if (offlineReceived.Count >= 2)
               {
                  bothReceived.TrySetResult();
               }

               return ValueTask.CompletedTask;
            });

            var c2 = await sub2.ConnectAsync(new ConnectOptionsBuilder(endpoint)
               .WithProtocolVersion(BeskarProtocolVersion.V311)
               .WithClientId("v311-persistent-sub")
               .WithCleanSession(false)
               .Build());
            await Assert.That(c2.Failed).IsFalse();
            await Assert.That(c2.Success!.IsSessionPresent).IsTrue();

            await bothReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.That(offlineReceived.ToArray()).IsEquivalentTo(["offline-1", "offline-2"]);

            await sub2.DisconnectAsync(new DisconnectOptions());
         }

         // 4. V3.1.1 ungraceful crash triggers Last Will
         var willTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
         await using var monitor = Beskar.Mqtt.Client.MqttClientFactory.CreateTcp();
         monitor.AddMessageReceiveHandler((ctx, _) =>
         {
            willTcs.TrySetResult(Encoding.UTF8.GetString(ctx.Message.Payload.Span));
            return ValueTask.CompletedTask;
         });

         await Assert.That((await monitor.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(BeskarProtocolVersion.V311)
            .WithClientId("v311-will-monitor")
            .Build())).Failed).IsFalse();

         await Assert.That((await monitor.SubscribeAsync(SubscribeOptions.Create()
            .WithTopicFilter("v311/will", QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         var crashingClient = Beskar.Mqtt.Client.MqttClientFactory.CreateTcp();
         await Assert.That((await crashingClient.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(BeskarProtocolVersion.V311)
            .WithClientId("v311-will-worker")
            .WithWill("v311/will", "v311-died"u8.ToArray(), QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         await crashingClient.DisposeAsync();

         var willMsg = await willTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
         await Assert.That(willMsg).IsEqualTo("v311-died");

         await monitor.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task MqttNetV311_InteropAgainstMqttServer_Qos012RetainedUnsubscribeWillAndPersistentSession_ShouldWork()
   {
      await using var server = MqttServerFactory.CreateBuilder(new MqttServerOptions
         {
            SupportPersistentSessions = true
         })
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var port = ((IPEndPoint)server.Listeners[0].LocalAddress).Port;
         var factory = new MqttNetFactory();

         using var pub = factory.CreateMqttClient();
         using var sub = factory.CreateMqttClient();

         var received = new ConcurrentQueue<(string Topic, string Payload, bool Retain)>();
         var qosAllTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
         var willTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
         var qosCount = 0;

         sub.ApplicationMessageReceivedAsync += e =>
         {
            var payload = Encoding.UTF8.GetString(e.ApplicationMessage.Payload);
            received.Enqueue((e.ApplicationMessage.Topic, payload, e.ApplicationMessage.Retain));

            if (e.ApplicationMessage.Topic.StartsWith("v311net/qos/", StringComparison.Ordinal))
            {
               if (Interlocked.Increment(ref qosCount) == 3)
               {
                  qosAllTcs.TrySetResult();
               }
            }
            else if (e.ApplicationMessage.Topic == "v311net/will")
            {
               willTcs.TrySetResult(payload);
            }

            return Task.CompletedTask;
         };

         var pubConn = await pub.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", port)
            .WithProtocolVersion(MqttNetProtocolVersion.V311)
            .WithClientId("mqttnet-v311-pub")
            .WithCleanSession(true)
            .Build());
         await Assert.That(pubConn.ResultCode).IsEqualTo(MqttClientConnectResultCode.Success);

         var subConn = await sub.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", port)
            .WithProtocolVersion(MqttNetProtocolVersion.V311)
            .WithClientId("mqttnet-v311-sub")
            .WithCleanSession(true)
            .Build());
         await Assert.That(subConn.ResultCode).IsEqualTo(MqttClientConnectResultCode.Success);

         // 1. QoS 0, 1, 2
         await sub.SubscribeAsync(factory.CreateSubscribeOptionsBuilder()
            .WithTopicFilter(f => f.WithTopic("v311net/qos/+").WithQualityOfServiceLevel(MqttQualityOfServiceLevel.ExactlyOnce))
            .WithTopicFilter(f => f.WithTopic("v311net/will").WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce))
            .Build());

         foreach (var level in new[] { MqttQualityOfServiceLevel.AtMostOnce, MqttQualityOfServiceLevel.AtLeastOnce, MqttQualityOfServiceLevel.ExactlyOnce })
         {
            await pub.PublishAsync(new MqttApplicationMessageBuilder()
               .WithTopic($"v311net/qos/{(int)level}")
               .WithPayload($"net-qos-{(int)level}")
               .WithQualityOfServiceLevel(level)
               .Build());
         }

         await qosAllTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

         // 2. Unsubscribe stops further delivery
         await sub.UnsubscribeAsync(factory.CreateUnsubscribeOptionsBuilder()
            .WithTopicFilter("v311net/qos/+")
            .Build());

         var countAfterUnsub = received.Count;
         await pub.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("v311net/qos/after-unsub")
            .WithPayload("should-not-arrive")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .Build());
         await Task.Delay(200);
         await Assert.That(received.Count).IsEqualTo(countAfterUnsub);

         // 3. Retained message delivered to late V3.1.1 client
         await pub.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("v311net/retained")
            .WithPayload("retained-v311-val")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .WithRetainFlag(true)
            .Build());

         var retainedTcs = new TaskCompletionSource<(string Payload, bool Retain)>(TaskCreationOptions.RunContinuationsAsynchronously);
         using (var late = factory.CreateMqttClient())
         {
            late.ApplicationMessageReceivedAsync += e =>
            {
               retainedTcs.TrySetResult((Encoding.UTF8.GetString(e.ApplicationMessage.Payload), e.ApplicationMessage.Retain));
               return Task.CompletedTask;
            };

            await late.ConnectAsync(new MqttClientOptionsBuilder()
               .WithTcpServer("127.0.0.1", port)
               .WithProtocolVersion(MqttNetProtocolVersion.V311)
               .WithClientId("mqttnet-v311-late")
               .WithCleanSession(true)
               .Build());

            await late.SubscribeAsync(factory.CreateSubscribeOptionsBuilder()
               .WithTopicFilter(f => f.WithTopic("v311net/retained").WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce))
               .Build());

            var (retPayload, retFlag) = await retainedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.That(retPayload).IsEqualTo("retained-v311-val");
            await Assert.That(retFlag).IsTrue();
            await late.DisconnectAsync();
         }

         // 4. LWT on abrupt disconnect
         var crashingNode = factory.CreateMqttClient();
         await crashingNode.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", port)
            .WithProtocolVersion(MqttNetProtocolVersion.V311)
            .WithClientId("mqttnet-v311-will-node")
            .WithCleanSession(true)
            .WithWillTopic("v311net/will")
            .WithWillPayload("mqttnet-v311-crashed"u8.ToArray())
            .WithWillQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .Build());

         crashingNode.Dispose();
         var willReceived = await willTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
         await Assert.That(willReceived).IsEqualTo("mqttnet-v311-crashed");

         // 5. Persistent session resume (CleanSession = false)
         using (var p1 = factory.CreateMqttClient())
         {
            var r1 = await p1.ConnectAsync(new MqttClientOptionsBuilder()
               .WithTcpServer("127.0.0.1", port)
               .WithProtocolVersion(MqttNetProtocolVersion.V311)
               .WithClientId("mqttnet-v311-persist")
               .WithCleanSession(false)
               .Build());
            await Assert.That(r1.IsSessionPresent).IsFalse();

            await p1.SubscribeAsync(factory.CreateSubscribeOptionsBuilder()
               .WithTopicFilter(f => f.WithTopic("v311net/persist").WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce))
               .Build());

            await p1.DisconnectAsync();
         }

         await WaitUntilAsync(async () =>
         {
            using var clients = await server.ClientSessions.GetClients();
            return clients.WrittenSpan.Length == 2; // pub + sub only
         }, TimeSpan.FromSeconds(3));

         await pub.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("v311net/persist")
            .WithPayload("queued-for-mqttnet")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .Build());

         var queuedTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
         using (var p2 = factory.CreateMqttClient())
         {
            p2.ApplicationMessageReceivedAsync += e =>
            {
               queuedTcs.TrySetResult(Encoding.UTF8.GetString(e.ApplicationMessage.Payload));
               return Task.CompletedTask;
            };

            var r2 = await p2.ConnectAsync(new MqttClientOptionsBuilder()
               .WithTcpServer("127.0.0.1", port)
               .WithProtocolVersion(MqttNetProtocolVersion.V311)
               .WithClientId("mqttnet-v311-persist")
               .WithCleanSession(false)
               .Build());
            await Assert.That(r2.IsSessionPresent).IsTrue();

            var deliveredOffline = await queuedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.That(deliveredOffline).IsEqualTo("queued-for-mqttnet");
            await p2.DisconnectAsync();
         }

         await pub.DisconnectAsync();
         await sub.DisconnectAsync();
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task MqttMetrics_EndToEnd_TopicAliasWillQosRetriesAndNetZeroGauges_ShouldRecordAccurately()
   {
      long topicAliasHits = 0;
      long lastWillTriggered = 0;
      long qosRetries = 0;
      long clientsConnectedDelta = 0;
      long sessionsActiveDelta = 0;
      long subscriptionsActiveDelta = 0;

      using var meterListener = new MeterListener();
      meterListener.InstrumentPublished = (instrument, listener) =>
      {
         if (instrument.Meter.Name == MqttMetrics.MeterName)
         {
            listener.EnableMeasurementEvents(instrument);
         }
      };
      meterListener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
      {
         switch (instrument.Name)
         {
            case "beskar.mqtt.topic_alias.hits":
               Interlocked.Add(ref topicAliasHits, measurement);
               break;
            case "beskar.mqtt.last_will.triggered":
               Interlocked.Add(ref lastWillTriggered, measurement);
               break;
            case "beskar.mqtt.qos.retries":
               Interlocked.Add(ref qosRetries, measurement);
               break;
            case "beskar.mqtt.server.clients.connected":
               Interlocked.Add(ref clientsConnectedDelta, measurement);
               break;
            case "beskar.mqtt.server.sessions.active":
               Interlocked.Add(ref sessionsActiveDelta, measurement);
               break;
            case "beskar.mqtt.subscriptions.active":
               Interlocked.Add(ref subscriptionsActiveDelta, measurement);
               break;
         }
      });
      meterListener.Start();

      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var endpoint = (IPEndPoint)server.Listeners[0].LocalAddress;

         var aliasResolvedTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
         var willReceivedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
         var dupReceivedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         var sub = Beskar.Mqtt.Client.MqttClientFactory.CreateTcp();
         sub.AddMessageReceiveHandler((ctx, _) =>
         {
            var payload = Encoding.UTF8.GetString(ctx.Message.Payload.Span);
            if (payload == "via-alias")
            {
               aliasResolvedTcs.TrySetResult(ctx.Message.Topic);
            }
            else if (ctx.Message.Topic == "metrics/will")
            {
               willReceivedTcs.TrySetResult();
            }
            else if (payload == "dup-retry")
            {
               dupReceivedTcs.TrySetResult();
            }

            return ValueTask.CompletedTask;
         });

         var pub = Beskar.Mqtt.Client.MqttClientFactory.CreateTcp();

         await Assert.That((await sub.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(BeskarProtocolVersion.V50)
            .WithClientId("metrics-sub")
            .Build())).Failed).IsFalse();

         await Assert.That((await pub.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(BeskarProtocolVersion.V50)
            .WithClientId("metrics-pub")
            .Build())).Failed).IsFalse();

         await Assert.That((await sub.SubscribeAsync(SubscribeOptions.Create()
            .WithTopicFilter("metrics/alias", QualityOfServiceType.AtLeastOnce)
            .WithTopicFilter("metrics/will", QualityOfServiceType.AtLeastOnce)
            .WithTopicFilter("metrics/dup", QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         // Verify positive gauges while connected & subscribed
         await Assert.That(Volatile.Read(ref clientsConnectedDelta)).IsEqualTo(2);
         await Assert.That(Volatile.Read(ref sessionsActiveDelta)).IsEqualTo(2);
         await Assert.That(Volatile.Read(ref subscriptionsActiveDelta)).IsEqualTo(3);

         // 1. TopicAlias hit: register alias 1, then publish with empty topic + alias 1
         await Assert.That((await pub.PublishAsync(PublishOptions.Create()
            .WithTopic("metrics/alias")
            .WithTopicAlias(1)
            .WithPayload("register-alias")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         await Assert.That((await pub.PublishAsync(PublishOptions.Create()
            .WithTopic(string.Empty)
            .WithTopicAlias(1)
            .WithPayload("via-alias")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         var resolvedTopic = await aliasResolvedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
         await Assert.That(resolvedTopic).IsEqualTo("metrics/alias");

         // 2. QoS retry (DUP=1 on QoS 1)
         await Assert.That((await pub.PublishAsync(PublishOptions.Create()
            .WithTopic("metrics/dup")
            .WithPayload("dup-retry")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .WithDup(true)
            .Build())).Failed).IsFalse();

         await dupReceivedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

         // 3. Last Will triggered
         var willNode = Beskar.Mqtt.Client.MqttClientFactory.CreateTcp();
         await Assert.That((await willNode.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(BeskarProtocolVersion.V50)
            .WithClientId("metrics-will-node")
            .WithWill("metrics/will", "died"u8.ToArray(), QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         await willNode.DisposeAsync();
         await willReceivedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

         // Clean unsubscribe & disconnect all clients
         await Assert.That((await sub.UnsubscribeAsync(UnsubscribeOptions.Create()
            .WithTopicFilter("metrics/alias")
            .WithTopicFilter("metrics/will")
            .WithTopicFilter("metrics/dup")
            .Build())).Failed).IsFalse();

         await sub.DisconnectAsync(new DisconnectOptions());
         await pub.DisconnectAsync(new DisconnectOptions());
         await sub.DisposeAsync();
         await pub.DisposeAsync();

         await WaitUntilAsync(() => Task.FromResult(
            Volatile.Read(ref clientsConnectedDelta) == 0 &&
            Volatile.Read(ref sessionsActiveDelta) == 0 &&
            Volatile.Read(ref subscriptionsActiveDelta) == 0),
            TimeSpan.FromSeconds(5));

         await Assert.That(Volatile.Read(ref topicAliasHits)).IsGreaterThanOrEqualTo(1);
         await Assert.That(Volatile.Read(ref lastWillTriggered)).IsGreaterThanOrEqualTo(1);
         await Assert.That(Volatile.Read(ref qosRetries)).IsGreaterThanOrEqualTo(1);
         await Assert.That(Volatile.Read(ref clientsConnectedDelta)).IsEqualTo(0);
         await Assert.That(Volatile.Read(ref sessionsActiveDelta)).IsEqualTo(0);
         await Assert.That(Volatile.Read(ref subscriptionsActiveDelta)).IsEqualTo(0);
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task AutoReconnect_WithRotatingCredentialsProviderAcrossServerRestart_ShouldReconnectAndResumeStream()
   {
      var port = ReserveFreeLoopbackPort();
      var endpoint = new IPEndPoint(IPAddress.Loopback, port);

      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(endpoint)
         .WithDefaultClientIdGenerator()
         .Build();

      var acceptedTokens = new ConcurrentQueue<string>();
      var minValidToken = 1;
      server.Events.OnConnectIntercept.Add((ctx, _) =>
      {
         var user = Encoding.UTF8.GetString(ctx.ConnectOptions.UsernameUtf8Bytes.Span);
         var pass = Encoding.UTF8.GetString(ctx.ConnectOptions.PasswordBytes.Span);

         if (user == "reconnecting-svc")
         {
            if (pass.StartsWith("tok-", StringComparison.Ordinal) &&
                int.TryParse(pass.AsSpan(4), out var tokenNum) &&
                tokenNum >= Volatile.Read(ref minValidToken))
            {
               acceptedTokens.Enqueue(pass);
            }
            else
            {
               ctx.ReasonCode = ConnectReasonCode.NotAuthorized;
            }
         }

         return ValueTask.CompletedTask;
      });

      var start1 = await server.StartAsync();
      await Assert.That(start1.Failed).IsFalse();

      try
      {
         var tokenCounter = 0;
         var credentialsProvider = new DelegateCredentialsProvider((_, _) =>
         {
            var next = Interlocked.Increment(ref tokenCounter);
            return ValueTask.FromResult(new MqttCredentials("reconnecting-svc", Encoding.UTF8.GetBytes($"tok-{next}")));
         });

         await using var client = Beskar.Mqtt.Client.MqttClientFactory.CreateTcp();
         var connectCount = 0;
         var reconnectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
         client.AddConnectedHandler((_, _) =>
         {
            if (Interlocked.Increment(ref connectCount) == 2)
            {
               reconnectedTcs.TrySetResult();
            }

            return ValueTask.CompletedTask;
         });

         var connectOptions = new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(BeskarProtocolVersion.V50)
            .WithClientId("restart-stream-client")
            .WithCleanSession(true)
            .WithCredentialsProvider(credentialsProvider)
            .WithAutoReconnect(new AutoReconnectOptions
            {
               IsEnabled = true,
               MaxRetryAttempts = 30,
               BackoffPolicy = new ConstantBackoffPolicy(TimeSpan.FromMilliseconds(50))
            })
            .Build();

         var conn1 = await client.ConnectAsync(connectOptions);
         await Assert.That(conn1.Failed).IsFalse();

         using var streamCts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
         var streamItems = new ConcurrentQueue<string>();
         var firstItemTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
         var secondItemTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         var streamTask = Task.Run(async () =>
         {
            await foreach (var item in client.SubscribeStream(
               "restart/stream",
               b => Encoding.UTF8.GetString(b.Span),
               QualityOfServiceType.AtLeastOnce,
               ct: streamCts.Token))
            {
               streamItems.Enqueue(item);
               if (item == "before-restart") firstItemTcs.TrySetResult();
               if (item == "after-restart")
               {
                  secondItemTcs.TrySetResult();
                  break;
               }
            }
         });

         await Task.Delay(120);

         // Publish before restart
         await Assert.That((await client.PublishAsync(PublishOptions.Create()
            .WithTopic("restart/stream")
            .WithPayload("before-restart")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         await firstItemTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

         // Require a rotated token (> 1) after restart and shut down server with ServerShuttingDown
         Volatile.Write(ref minValidToken, 2);
         var stopRes = await server.StopAsync(new DisconnectOptions
         {
            ReasonCode = DisconnectReasonCode.ServerShuttingDown
         });
         await Assert.That(stopRes.Failed).IsFalse();

         await Task.Delay(120);

         // Restart server on the exact same port
         var start2 = await server.StartAsync();
         await Assert.That(start2.Failed).IsFalse();

         // Client must auto-reconnect with fresh rotated token and auto-resubscribe active SubscribeStream
         await reconnectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(10));
         await Assert.That(client.IsConnected).IsTrue();

         // Brief pause to ensure MqttSubscriptionManager's OnClientConnected auto-resubscribe finishes
         await Task.Delay(150);

         await Assert.That((await client.PublishAsync(PublishOptions.Create()
            .WithTopic("restart/stream")
            .WithPayload("after-restart")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         await secondItemTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
         await streamTask.WaitAsync(TimeSpan.FromSeconds(5));

         var tokens = acceptedTokens.ToArray();
         await Assert.That(tokens.Length).IsGreaterThanOrEqualTo(2);
         await Assert.That(tokens[0]).IsEqualTo("tok-1");
         await Assert.That(tokens[^1]).IsNotEqualTo("tok-1");
         await Assert.That(streamItems.ToArray()).IsEquivalentTo(["before-restart", "after-restart"]);

         await client.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         if (server.State == Beskar.Mqtt.Server.Enums.MqttServerState.Running)
         {
            await server.StopAsync();
         }
      }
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

   private static int ReserveFreeLoopbackPort()
   {
      using var listener = new TcpListener(IPAddress.Loopback, 0);
      listener.Start();
      var port = ((IPEndPoint)listener.LocalEndpoint).Port;
      listener.Stop();
      return port;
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

         await Task.Delay(25);
      }

      throw new TimeoutException($"Condition was not met within {timeout.TotalSeconds:F1}s.");
   }
}
