using System.Collections.Concurrent;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Beskar.Mqtt.Client;
using Beskar.Mqtt.Common.Builders.Connecting;
using Beskar.Mqtt.Common.Builders.Disconnecting;
using Beskar.Mqtt.Common.Builders.Publishing;
using Beskar.Mqtt.Common.Builders.Subscribing;
using Beskar.Mqtt.Common.Extensions;
using Beskar.Mqtt.Common.Options;
using Beskar.Mqtt.Common.Serialization;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Protocol.Models;
using Beskar.Mqtt.Server;

namespace Beskar.Mqtt.Integration.Tests;

public sealed record TelemetryReading(string DeviceId, double Celsius, int Sequence);

[JsonSerializable(typeof(TelemetryReading))]
internal sealed partial class TelemetryJsonContext : JsonSerializerContext;

[NotInParallel]
public sealed class MqttRequestResponseAndStreamingEdgeIntegrationTests
{
   [Test]
   public async Task RequestAsync_OnV311_ShouldFailImmediatelyWithV5RequirementError()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var endpoint = (IPEndPoint)server.Listeners[0].LocalAddress;
         await using var client = MqttClientFactory.CreateTcp();

         var connRes = await client.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("rpc-v311-client")
            .Build());
         await Assert.That(connRes.Failed).IsFalse();

         var reqRes = await client.RequestAsync("rpc/v311", "ping"u8.ToArray(), TimeSpan.FromSeconds(5));
         await Assert.That(reqRes.Failed).IsTrue();
         await Assert.That(reqRes.Error.Detail).Contains("RequestAsync requires MQTT 5.0");

         await client.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task RequestAsync_CallerCancellation_ShouldCleanUpPendingRequestAndAllowCorrelationReuse()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var endpoint = (IPEndPoint)server.Listeners[0].LocalAddress;
         await using var requester = MqttClientFactory.CreateTcp();
         await using var responder = MqttClientFactory.CreateTcp();

         await Assert.That((await requester.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("rpc-cancel-req")
            .Build())).Failed).IsFalse();

         await Assert.That((await responder.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("rpc-cancel-resp")
            .Build())).Failed).IsFalse();

         var shouldRespond = false;
         responder.AddMessageReceiveHandler(async (ctx, ct) =>
         {
            if (Volatile.Read(ref shouldRespond))
            {
               await ctx.RespondAsync("REUSED-OK", QualityOfServiceType.AtLeastOnce, ct);
            }
         });

         await Assert.That((await responder.SubscribeAsync(SubscribeOptions.Create()
            .WithTopicFilter("rpc/cancel-test", QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         var corrBytes = "corr-reusable-1"u8.ToArray();
         var options = PublishOptions.Create()
            .WithTopic("rpc/cancel-test")
            .WithPayload("REQ-1")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .WithResponseTopic("rpc/cancel-reply")
            .WithCorrelationData(corrBytes)
            .Build();

         using var cancelCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
         var cancelledRes = await requester.RequestAsync(options, TimeSpan.FromSeconds(10), cancelCts.Token);
         await Assert.That(cancelledRes.Failed).IsTrue();
         await Assert.That(cancelledRes.Error.Detail).Contains("cancelled");

         // Enable responder and immediately reuse the exact same CorrelationData -> succeeds only if cleanup ran
         Volatile.Write(ref shouldRespond, true);
         var reusedRes = await requester.RequestAsync(options, TimeSpan.FromSeconds(5));
         await Assert.That(reusedRes.Failed).IsFalse();
         await Assert.That(Encoding.UTF8.GetString(reusedRes.Success!.Payload.Span)).IsEqualTo("REUSED-OK");

         await requester.DisconnectAsync(new DisconnectOptions());
         await responder.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task RequestAsync_ExplicitPublishOptionsMetadata_And_DuplicateConcurrentCorrelation_ShouldBehaveCorrectly()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var endpoint = (IPEndPoint)server.Listeners[0].LocalAddress;
         await using var requester = MqttClientFactory.CreateTcp();
         await using var responder = MqttClientFactory.CreateTcp();

         await Assert.That((await requester.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("rpc-meta-req")
            .Build())).Failed).IsFalse();

         await Assert.That((await responder.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("rpc-meta-resp")
            .Build())).Failed).IsFalse();

         var capturedExplicitMsg = new TaskCompletionSource<MqttPublishMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
         var capturedPartialMsg = new TaskCompletionSource<MqttPublishMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
         var dupFirstArrived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
         var releaseDupFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         responder.AddMessageReceiveHandler(async (ctx, ct) =>
         {
            switch (ctx.Message.Topic)
            {
               case "rpc/meta/full":
                  capturedExplicitMsg.TrySetResult(ctx.Message);
                  await ctx.RespondAsync("META-FULL-OK", QualityOfServiceType.AtLeastOnce, ct);
                  break;

               case "rpc/meta/partial":
                  capturedPartialMsg.TrySetResult(ctx.Message);
                  await ctx.RespondAsync("META-PARTIAL-OK", QualityOfServiceType.AtLeastOnce, ct);
                  break;

               case "rpc/dup-corr":
                  dupFirstArrived.TrySetResult();
                  await releaseDupFirst.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
                  await ctx.RespondAsync("FIRST-WIN", QualityOfServiceType.AtLeastOnce, ct);
                  break;
            }
         });

         await Assert.That((await responder.SubscribeAsync(SubscribeOptions.Create()
            .WithTopicFilter("rpc/#", QualityOfServiceType.AtLeastOnce)
            .Build())).Failed).IsFalse();

         // 1. Explicit ResponseTopic + CorrelationData + ContentType + PayloadFormat + MessageExpiryInterval + UserProperties
         var explicitCorr = new byte[] { 0xDE, 0xAD, 0x01, 0x02 };
         var fullOptions = PublishOptions.Create()
            .WithTopic("rpc/meta/full")
            .WithPayload("{\"cmd\":\"status\"}")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .WithResponseTopic("custom/replies/meta")
            .WithCorrelationData(explicitCorr)
            .WithContentType("application/json")
            .WithPayloadFormat(PayloadFormat.CharacterData)
            .WithMessageExpiryInterval(90)
            .WithUserProperty("trace-id", "tr-100")
            .WithUserProperty("caller", "integration-test")
            .Build();

         var fullResp = await requester.RequestAsync(fullOptions, TimeSpan.FromSeconds(5));
         await Assert.That(fullResp.Failed).IsFalse();
         await Assert.That(Encoding.UTF8.GetString(fullResp.Success!.Payload.Span)).IsEqualTo("META-FULL-OK");

         var fullReqMsg = await capturedExplicitMsg.Task.WaitAsync(TimeSpan.FromSeconds(5));
         await Assert.That(fullReqMsg.ResponseTopic).IsEqualTo("custom/replies/meta");
         await Assert.That(fullReqMsg.CorrelationData!.Value.ToArray()).IsEquivalentTo(explicitCorr);
         await Assert.That(fullReqMsg.ContentType).IsEqualTo("application/json");
         await Assert.That(fullReqMsg.PayloadFormat).IsEqualTo(PayloadFormat.CharacterData);
         await Assert.That(fullReqMsg.MessageExpiryInterval).IsGreaterThan(0u);
         var fullProps = fullReqMsg.UserProperties.ToDictionary(p => p.Name, p => Encoding.UTF8.GetString(p.Value.Span));
         await Assert.That(fullProps["trace-id"]).IsEqualTo("tr-100");
         await Assert.That(fullProps["caller"]).IsEqualTo("integration-test");

         // 2. Partial explicit (only ResponseTopic set, auto-generate CorrelationData) -> exercises RequestAsync options rebuild branch
         var partialOptions = PublishOptions.Create()
            .WithTopic("rpc/meta/partial")
            .WithPayload("partial-req")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .WithResponseTopic("custom/replies/partial")
            .WithContentType("text/plain")
            .WithPayloadFormat(PayloadFormat.CharacterData)
            .WithMessageExpiryInterval(45)
            .WithUserProperty("mode", "cloned")
            .Build();

         var partialResp = await requester.RequestAsync(partialOptions, TimeSpan.FromSeconds(5));
         await Assert.That(partialResp.Failed).IsFalse();
         await Assert.That(Encoding.UTF8.GetString(partialResp.Success!.Payload.Span)).IsEqualTo("META-PARTIAL-OK");

         var partialReqMsg = await capturedPartialMsg.Task.WaitAsync(TimeSpan.FromSeconds(5));
         await Assert.That(partialReqMsg.ResponseTopic).IsEqualTo("custom/replies/partial");
         await Assert.That(partialReqMsg.CorrelationData.HasValue).IsTrue();
         await Assert.That(partialReqMsg.ContentType).IsEqualTo("text/plain");
         await Assert.That(partialReqMsg.PayloadFormat).IsEqualTo(PayloadFormat.CharacterData);
         await Assert.That(partialReqMsg.MessageExpiryInterval).IsGreaterThan(0u);
         await Assert.That(partialReqMsg.UserProperties[0].Name).IsEqualTo("mode");
         await Assert.That(Encoding.UTF8.GetString(partialReqMsg.UserProperties[0].Value.Span)).IsEqualTo("cloned");

         // 3. Duplicate concurrent CorrelationData fails 2nd call without breaking 1st
         var dupCorr = "concurrent-corr-id"u8.ToArray();
         var dupOptions = PublishOptions.Create()
            .WithTopic("rpc/dup-corr")
            .WithPayload("REQ-DUP")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .WithResponseTopic("custom/replies/dup")
            .WithCorrelationData(dupCorr)
            .Build();

         var firstTask = requester.RequestAsync(dupOptions, TimeSpan.FromSeconds(5));
         await dupFirstArrived.Task.WaitAsync(TimeSpan.FromSeconds(5));

         var secondRes = await requester.RequestAsync(dupOptions, TimeSpan.FromSeconds(5));
         await Assert.That(secondRes.Failed).IsTrue();
         await Assert.That(secondRes.Error.Detail).Contains("already in progress");

         releaseDupFirst.TrySetResult();
         var firstRes = await firstTask.WaitAsync(TimeSpan.FromSeconds(5));
         await Assert.That(firstRes.Failed).IsFalse();
         await Assert.That(Encoding.UTF8.GetString(firstRes.Success!.Payload.Span)).IsEqualTo("FIRST-WIN");

         await requester.DisconnectAsync(new DisconnectOptions());
         await responder.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task RawSubscribeStream_ShouldPreserveFullMqttPublishMessageMetadata()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var endpoint = (IPEndPoint)server.Listeners[0].LocalAddress;
         await using var publisher = MqttClientFactory.CreateTcp();
         await using var subscriber = MqttClientFactory.CreateTcp();

         await Assert.That((await publisher.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("raw-stream-pub")
            .Build())).Failed).IsFalse();

         await Assert.That((await subscriber.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("raw-stream-sub")
            .Build())).Failed).IsFalse();

         // Publish a retained QoS 2 message with ContentType and UserProperties before subscriber subscribes
         await Assert.That((await publisher.PublishAsync(PublishOptions.Create()
            .WithTopic("raw/meta/sensor-1")
            .WithPayload("{\"temp\":24.5}")
            .WithQualityOfService(QualityOfServiceType.ExactlyOnce)
            .WithRetain(true)
            .WithContentType("application/json")
            .WithUserProperty("unit", "celsius")
            .WithUserProperty("room", "lab-3")
            .Build())).Failed).IsFalse();

         using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
         MqttPublishMessage? received = null;

         await foreach (var message in subscriber.SubscribeStream(
            "raw/meta/+",
            qos: QualityOfServiceType.ExactlyOnce,
            ct: cts.Token))
         {
            received = message;
            break;
         }

         await Assert.That(received).IsNotNull();
         await Assert.That(received!.Topic).IsEqualTo("raw/meta/sensor-1");
         await Assert.That(received.Retain).IsTrue();
         await Assert.That(received.QualityOfService).IsEqualTo(QualityOfServiceType.ExactlyOnce);
         await Assert.That(received.ContentType).IsEqualTo("application/json");
         await Assert.That(Encoding.UTF8.GetString(received.Payload.Span)).IsEqualTo("{\"temp\":24.5}");

         var props = received.UserProperties.ToDictionary(p => p.Name, p => Encoding.UTF8.GetString(p.Value.Span));
         await Assert.That(props["unit"]).IsEqualTo("celsius");
         await Assert.That(props["room"]).IsEqualTo("lab-3");

         await publisher.DisconnectAsync(new DisconnectOptions());
         await subscriber.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task SourceGeneratedJsonTypeInfoOverloads_StreamTopicAndWaitForMessage_ShouldWorkEndToEnd()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var endpoint = (IPEndPoint)server.Listeners[0].LocalAddress;
         await using var publisher = MqttClientFactory.CreateTcp();
         await using var subscriber = MqttClientFactory.CreateTcp();

         await Assert.That((await publisher.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("aot-json-pub")
            .Build())).Failed).IsFalse();

         await Assert.That((await subscriber.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("aot-json-sub")
            .Build())).Failed).IsFalse();

         var typeInfo = TelemetryJsonContext.Default.TelemetryReading;
         using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

         // 1. SubscribeJsonStream with JsonTypeInfo<T>
         var streamItems = new List<TelemetryReading>();
         var streamTask = Task.Run(async () =>
         {
            await foreach (var reading in subscriber.SubscribeJsonStream("aot/stream", typeInfo, ct: cts.Token))
            {
               streamItems.Add(reading);
               if (streamItems.Count == 2) break;
            }
         });

         await Task.Delay(120);

         foreach (var item in new[] { new TelemetryReading("d1", 21.5, 1), new TelemetryReading("d1", 22.0, 2) })
         {
            await publisher.PublishAsync(PublishOptions.Create()
               .WithTopic("aot/stream")
               .WithPayload(JsonSerializer.Serialize(item, typeInfo))
               .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
               .Build(), cts.Token);
         }

         await streamTask.WaitAsync(TimeSpan.FromSeconds(5));
         await Assert.That(streamItems.Count).IsEqualTo(2);
         await Assert.That(streamItems[0]).IsEqualTo(new TelemetryReading("d1", 21.5, 1));
         await Assert.That(streamItems[1]).IsEqualTo(new TelemetryReading("d1", 22.0, 2));

         // 2. SubscribeJsonTopicAsync with JsonTypeInfo<T>
         var callbackTcs = new TaskCompletionSource<TelemetryReading>(TaskCreationOptions.RunContinuationsAsynchronously);
         await using (await subscriber.SubscribeJsonTopicAsync(
            "aot/topic",
            (reading, _, _) =>
            {
               callbackTcs.TrySetResult(reading);
               return ValueTask.CompletedTask;
            },
            typeInfo,
            ct: cts.Token))
         {
            var expected = new TelemetryReading("d2", 19.75, 10);
            await publisher.PublishAsync(PublishOptions.Create()
               .WithTopic("aot/topic")
               .WithPayload(JsonSerializer.Serialize(expected, typeInfo))
               .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
               .Build(), cts.Token);

            var got = await callbackTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.That(got).IsEqualTo(expected);
         }

         // 3. WaitForJsonMessageAsync with JsonTypeInfo<T> + predicate
         var waitTask = subscriber.WaitForJsonMessageAsync(
            "aot/wait",
            typeInfo,
            predicate: r => r.Sequence == 3,
            timeout: TimeSpan.FromSeconds(5),
            ct: cts.Token);

         await Task.Delay(120);

         foreach (var seq in new[] { 1, 2, 3 })
         {
            var reading = new TelemetryReading("d3", 20 + seq, seq);
            await publisher.PublishAsync(PublishOptions.Create()
               .WithTopic("aot/wait")
               .WithPayload(JsonSerializer.Serialize(reading, typeInfo))
               .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
               .Build(), cts.Token);
         }

         var matched = await waitTask;
         await Assert.That(matched).IsEqualTo(new TelemetryReading("d3", 23, 3));

         await publisher.DisconnectAsync(new DisconnectOptions());
         await subscriber.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task TypedCallbacks_SubscribeJsonTopicAndSubscribeTopic_ShouldIsolateDecoderErrorsResubscribeOnReconnectAndUnsubscribeOnDispose()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var endpoint = (IPEndPoint)server.Listeners[0].LocalAddress;
         await using var publisher = MqttClientFactory.CreateTcp();
         await using var subscriber = MqttClientFactory.CreateTcp();

         var subConnectOptions = new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("typed-cb-sub")
            .WithCleanSession(true)
            .Build();

         await Assert.That((await publisher.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("typed-cb-pub")
            .Build())).Failed).IsFalse();

         await Assert.That((await subscriber.ConnectAsync(subConnectOptions)).Failed).IsFalse();

         var jsonReceived = new ConcurrentQueue<TelemetryReading>();
         var jsonFirstTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
         var jsonAfterReconnectTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         var intReceived = new ConcurrentQueue<int>();
         var intFirstTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
         var intAfterReconnectTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

         var jsonSub = await subscriber.SubscribeJsonTopicAsync<TelemetryReading>(
            "cb/json",
            (reading, _, _) =>
            {
               jsonReceived.Enqueue(reading);
               if (reading.Sequence == 1) jsonFirstTcs.TrySetResult();
               if (reading.Sequence == 2) jsonAfterReconnectTcs.TrySetResult();
               return ValueTask.CompletedTask;
            },
            new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

         var intSub = await subscriber.SubscribeTopicAsync(
            "cb/int",
            (value, _, _) =>
            {
               intReceived.Enqueue(value);
               if (value == 100) intFirstTcs.TrySetResult();
               if (value == 200) intAfterReconnectTcs.TrySetResult();
               return ValueTask.CompletedTask;
            },
            new IntPayloadDecoder());

         // 1. Send malformed payloads first -> decoder exceptions must be isolated
         await publisher.PublishAsync(PublishOptions.Create()
            .WithTopic("cb/json")
            .WithPayload("{not-valid-json")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build());

         await publisher.PublishAsync(PublishOptions.Create()
            .WithTopic("cb/int")
            .WithPayload("not-an-integer")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build());

         // Follow with valid payloads -> must still be received
         await publisher.PublishAsync(PublishOptions.Create()
            .WithTopic("cb/json")
            .WithPayload("""{"deviceId":"dev-1","celsius":25.0,"sequence":1}""")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build());

         await publisher.PublishAsync(PublishOptions.Create()
            .WithTopic("cb/int")
            .WithPayload("100")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build());

         await Task.WhenAll(
            jsonFirstTcs.Task.WaitAsync(TimeSpan.FromSeconds(5)),
            intFirstTcs.Task.WaitAsync(TimeSpan.FromSeconds(5)));

         // 2. Disconnect & reconnect -> both callbacks auto-resubscribe
         await subscriber.DisconnectAsync(new DisconnectOptions());
         await Assert.That((await subscriber.ConnectAsync(subConnectOptions)).Failed).IsFalse();
         await Task.Delay(150);

         await publisher.PublishAsync(PublishOptions.Create()
            .WithTopic("cb/json")
            .WithPayload("""{"deviceId":"dev-1","celsius":26.5,"sequence":2}""")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build());

         await publisher.PublishAsync(PublishOptions.Create()
            .WithTopic("cb/int")
            .WithPayload("200")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build());

         await Task.WhenAll(
            jsonAfterReconnectTcs.Task.WaitAsync(TimeSpan.FromSeconds(5)),
            intAfterReconnectTcs.Task.WaitAsync(TimeSpan.FromSeconds(5)));

         // 3. Dispose tokens -> unsubscribes so subsequent messages are NOT delivered
         await jsonSub.DisposeAsync();
         await intSub.DisposeAsync();

         await publisher.PublishAsync(PublishOptions.Create()
            .WithTopic("cb/json")
            .WithPayload("""{"deviceId":"dev-1","celsius":99.0,"sequence":3}""")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build());

         await publisher.PublishAsync(PublishOptions.Create()
            .WithTopic("cb/int")
            .WithPayload("300")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build());

         await Task.Delay(200);

         await Assert.That(jsonReceived.Select(static r => r.Sequence).ToArray()).IsEquivalentTo([1, 2]);
         await Assert.That(intReceived.ToArray()).IsEquivalentTo([100, 200]);

         await publisher.DisconnectAsync(new DisconnectOptions());
         await subscriber.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   [Arguments(BoundedChannelFullMode.DropNewest, new[] { "MSG-1", "MSG-5" })]
   [Arguments(BoundedChannelFullMode.DropWrite, new[] { "MSG-1", "MSG-2" })]
   public async Task SubscribeStream_BackpressureDropNewestAndDropWrite_ShouldKeepExpectedMessages(
      BoundedChannelFullMode fullMode,
      string[] expectedItems)
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var endpoint = (IPEndPoint)server.Listeners[0].LocalAddress;
         await using var publisher = MqttClientFactory.CreateTcp();
         await using var subscriber = MqttClientFactory.CreateTcp();

         await Assert.That((await publisher.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId($"bp-pub-{fullMode}")
            .Build())).Failed).IsFalse();

         await Assert.That((await subscriber.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId($"bp-sub-{fullMode}")
            .Build())).Failed).IsFalse();

         using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
         var topic = $"backpressure/{fullMode}";
         var stream = subscriber.SubscribeStream(
            topic,
            decoder: b => Encoding.UTF8.GetString(b.Span),
            options: new StreamSubscriptionOptions
            {
               BoundedCapacity = 2,
               FullMode = fullMode
            },
            ct: cts.Token);

         await Task.Delay(120);

         for (var i = 1; i <= 5; i++)
         {
            await Assert.That((await publisher.PublishAsync(PublishOptions.Create()
               .WithTopic(topic)
               .WithPayload($"MSG-{i}")
               .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
               .Build(), cts.Token)).Failed).IsFalse();
         }

         await Task.Delay(200);

         var received = new List<string>();
         await foreach (var item in stream)
         {
            received.Add(item);
            if (received.Count == expectedItems.Length)
            {
               break;
            }
         }

         await Assert.That(received.ToArray()).IsEquivalentTo(expectedItems);

         await publisher.DisconnectAsync(new DisconnectOptions());
         await subscriber.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   [Test]
   public async Task SubscriptionManager_QosDowngradeCleanup_AfterDisposingQos2Stream_ShouldAutoResubscribeAtQos0()
   {
      await using var server = MqttServerFactory.CreateBuilder()
         .UseTcp(new IPEndPoint(IPAddress.Loopback, 0))
         .WithDefaultClientIdGenerator()
         .Build();

      var observedSubQos = new ConcurrentQueue<QualityOfServiceType>();
      var firstSubTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var reconnectSubTcs = new TaskCompletionSource<QualityOfServiceType>(TaskCreationOptions.RunContinuationsAsynchronously);
      var subCount = 0;

      server.Events.OnSubscribe.Add((ctx, _) =>
      {
         if (ctx.TopicFilter == "qos/downgrade")
         {
            observedSubQos.Enqueue(ctx.QualityOfService);
            var n = Interlocked.Increment(ref subCount);
            if (n == 1)
            {
               firstSubTcs.TrySetResult();
            }
            else if (n >= 2)
            {
               reconnectSubTcs.TrySetResult(ctx.QualityOfService);
            }
         }

         return ValueTask.CompletedTask;
      });

      var startRes = await server.StartAsync();
      await Assert.That(startRes.Failed).IsFalse();

      try
      {
         var endpoint = (IPEndPoint)server.Listeners[0].LocalAddress;
         await using var publisher = MqttClientFactory.CreateTcp();
         await using var subscriber = MqttClientFactory.CreateTcp();

         var subConnectOptions = new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("qos-downgrade-sub")
            .WithCleanSession(true)
            .Build();

         await Assert.That((await publisher.ConnectAsync(new ConnectOptionsBuilder(endpoint)
            .WithProtocolVersion(MqttProtocolVersion.V50)
            .WithClientId("qos-downgrade-pub")
            .Build())).Failed).IsFalse();

         await Assert.That((await subscriber.ConnectAsync(subConnectOptions)).Failed).IsFalse();

         using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

         // Register QoS 2 stream first (subscribes broker at QoS 2)
         var streamQos2 = subscriber.SubscribeStream(
            "qos/downgrade",
            b => Encoding.UTF8.GetString(b.Span),
            qos: QualityOfServiceType.ExactlyOnce,
            ct: cts.Token);

         await firstSubTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

         // Register QoS 0 stream on the same topic (no upgrade needed; entry MaxQos stays QoS 2)
         var streamQos0 = subscriber.SubscribeStream(
            "qos/downgrade",
            b => Encoding.UTF8.GetString(b.Span),
            qos: QualityOfServiceType.AtMostOnce,
            ct: cts.Token);

         // Dispose QoS 2 stream -> entry recalculates MaxQos down to QoS 0
         await using (var enum2 = streamQos2.GetAsyncEnumerator(cts.Token))
         {
            // Disposing enumerator triggers RemoveSinkAsync for QoS 2 stream
         }

         // Disconnect & reconnect -> MqttSubscriptionManager must auto-resubscribe remaining stream at QoS 0
         await subscriber.DisconnectAsync(new DisconnectOptions());
         await Assert.That((await subscriber.ConnectAsync(subConnectOptions)).Failed).IsFalse();

         var resubscribedQos = await reconnectSubTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
         await Assert.That(resubscribedQos).IsEqualTo(QualityOfServiceType.AtMostOnce);

         var qosHistory = observedSubQos.ToArray();
         await Assert.That(qosHistory[0]).IsEqualTo(QualityOfServiceType.ExactlyOnce);
         await Assert.That(qosHistory[^1]).IsEqualTo(QualityOfServiceType.AtMostOnce);

         // Verify remaining QoS 0 stream still receives messages after reconnect
         var receivedAfterReconnect = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
         var consumerTask = Task.Run(async () =>
         {
            await foreach (var item in streamQos0)
            {
               receivedAfterReconnect.TrySetResult(item);
               break;
            }
         });

         await Assert.That((await publisher.PublishAsync(PublishOptions.Create()
            .WithTopic("qos/downgrade")
            .WithPayload("after-downgrade")
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build(), cts.Token)).Failed).IsFalse();

         var delivered = await receivedAfterReconnect.Task.WaitAsync(TimeSpan.FromSeconds(5));
         await consumerTask.WaitAsync(TimeSpan.FromSeconds(5));
         await Assert.That(delivered).IsEqualTo("after-downgrade");

         await publisher.DisconnectAsync(new DisconnectOptions());
         await subscriber.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await server.StopAsync();
      }
   }

   private sealed class IntPayloadDecoder : IMqttPayloadDecoder<int>
   {
      public int Decode(ReadOnlyMemory<byte> payload)
         => int.Parse(Encoding.UTF8.GetString(payload.Span));
   }
}
