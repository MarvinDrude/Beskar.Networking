using System.Buffers;
using System.Collections;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Beskar.Memory.Results;
using Beskar.Memory.Results.Errors;
using Beskar.Memory.Writers;
using Beskar.Mqtt.Common.Builders.Subscribing;
using Beskar.Mqtt.Common.Encoders;
using Beskar.Mqtt.Common.Encoders.Properties;
using Beskar.Mqtt.Common.Encoders.Version3;
using Beskar.Mqtt.Common.Encoders.Version5;
using Beskar.Mqtt.Common.Generators;
using Beskar.Mqtt.Common.Parsers;
using Beskar.Mqtt.Common.Serialization;
using Beskar.Mqtt.Common.Tests.Helpers;
using Beskar.Mqtt.Protocol.Collections;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Protocol.Extensions;
using Beskar.Mqtt.Protocol.Models;
using Beskar.Mqtt.Protocol.Packets;
using Beskar.Mqtt.Protocol.Parsing.Results;
using Beskar.Mqtt.Protocol.Validators.Common;
using ServerConnectReasonExtensions = Beskar.Mqtt.Server.Extensions.ConnectReasonCodeExtensions;

namespace Beskar.Mqtt.Common.Tests.Protocol;

public sealed record DecoderSamplePayload(string Sensor, double Value);

[JsonSerializable(typeof(DecoderSamplePayload))]
internal sealed partial class DecoderSampleJsonContext : JsonSerializerContext;

public sealed class MqttProtocolComplianceAndUtilitiesTests
{
   [Test]
   public async Task Version31_ConnectAndConnAck_ShouldRoundTripAndRejectNonZeroConnAckFlags()
   {
      // 1. CONNECT roundtrip under MQTT 3.1 ("MQIsdp", level 3)
      var connectBuffer = new MemoryBuffer();
      var connectPacket = new ConnectPacket
      {
         IsCleanSession = true,
         KeepAliveInterval = 45,
         ClientIdUtf8Bytes = new ReadOnlySequence<byte>("v31-client"u8.ToArray()),
         UsernameUtf8Bytes = new ReadOnlySequence<byte>("user31"u8.ToArray()),
         PasswordBytes = new ReadOnlySequence<byte>("pass31"u8.ToArray())
      };

      new PacketVersion3Encoder(connectBuffer, MqttProtocolVersion.V31).WriteConnect(in connectPacket);

      // Verify wire header carries "MQIsdp" (6 bytes) + level 3
      var rawConnect = connectBuffer.WrittenSpan.ToArray();
      await Assert.That(Encoding.ASCII.GetString(rawConnect, 4, 6)).IsEqualTo("MQIsdp");
      await Assert.That(rawConnect[10]).IsEqualTo((byte)3);

      string? parsedClientId = null;
      string? parsedUser = null;
      ushort parsedKeepAlive = 0;
      var connectHandler = new TestPacketHandler
      {
         OnConnect = (in p) =>
         {
            parsedClientId = Encoding.UTF8.GetString(p.ClientIdUtf8Bytes);
            parsedUser = Encoding.UTF8.GetString(p.UsernameUtf8Bytes);
            parsedKeepAlive = p.KeepAliveInterval;
         }
      };

      ValueTask<Result<PacketDispatchResult, StringError>> dispatchTask;
      MqttProtocolVersion detectedVersion;
      bool tryPrivate;
      {
         var parser = new PacketParser(new DummyNetworkStream(), connectHandler, MqttProtocolVersion.Unknown);
         var reader = new SequenceReader<byte>(connectBuffer.WrittenSequence);
         dispatchTask = parser.TryDispatch(ref reader, out _);
         detectedVersion = parser.ProtocolVersion;
         tryPrivate = parser.TryPrivate;
      }

      var connectRes = await dispatchTask;
      await Assert.That(connectRes.Failed).IsFalse();
      await Assert.That(connectRes.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(detectedVersion).IsEqualTo(MqttProtocolVersion.V31);
      await Assert.That(tryPrivate).IsFalse();
      await Assert.That(parsedClientId).IsEqualTo("v31-client");
      await Assert.That(parsedUser).IsEqualTo("user31");
      await Assert.That(parsedKeepAlive).IsEqualTo((ushort)45);

      // 2. CONNACK with flags == 0 succeeds under V3.1
      var validConnAck = new byte[] { 0x20, 0x02, 0x00, 0x00 };
      var connAckInvoked = false;
      var connAckHandler = new TestPacketHandler { OnConnAck = (in _) => connAckInvoked = true };
      var validV31Res = await DispatchRawAsync(validConnAck, MqttProtocolVersion.V31, connAckHandler);
      await Assert.That(validV31Res.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(connAckInvoked).IsTrue();

      // 3. CONNACK with flags == 0x01 (SessionPresent) is REJECTED under V3.1, ALLOWED under V3.1.1
      var sessionPresentConnAck = new byte[] { 0x20, 0x02, 0x01, 0x00 };
      var v31Rejected = await DispatchRawAsync(sessionPresentConnAck, MqttProtocolVersion.V31, new TestPacketHandler());
      await Assert.That(v31Rejected.Success).IsEqualTo(PacketDispatchResult.ProtocolError);

      var v311SessionPresent = false;
      var v311Handler = new TestPacketHandler { OnConnAck = (in p) => v311SessionPresent = p.IsSessionPresent };
      var v311Accepted = await DispatchRawAsync(sessionPresentConnAck, MqttProtocolVersion.V311, v311Handler);
      await Assert.That(v311Accepted.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(v311SessionPresent).IsTrue();
   }

   [Test]
   [Arguments("MQTT", (byte)0x84, MqttProtocolVersion.V311)]
   [Arguments("MQIsdp", (byte)0x83, MqttProtocolVersion.V31)]
   public async Task TryPrivate_RawWireFlag_ShouldSetTryPrivateTrueAndDetectVersion(
      string protocolName,
      byte rawProtocolLevel,
      MqttProtocolVersion expectedVersion)
   {
      var packet = BuildRawV3Connect(protocolName, rawProtocolLevel, connectFlags: 0x02, clientId: "bridge-node");

      var connectInvoked = false;
      var handler = new TestPacketHandler { OnConnect = (in _) => connectInvoked = true };

      ValueTask<Result<PacketDispatchResult, StringError>> dispatchTask;
      MqttProtocolVersion parsedVersion;
      bool parsedTryPrivate;
      {
         var parser = new PacketParser(new DummyNetworkStream(), handler, MqttProtocolVersion.Unknown);
         var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(packet));
         dispatchTask = parser.TryDispatch(ref reader, out _);
         parsedVersion = parser.ProtocolVersion;
         parsedTryPrivate = parser.TryPrivate;
      }

      var result = await dispatchTask;
      await Assert.That(result.Failed).IsFalse();
      await Assert.That(result.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(connectInvoked).IsTrue();
      await Assert.That(parsedVersion).IsEqualTo(expectedVersion);
      await Assert.That(parsedTryPrivate).IsTrue();
   }

   [Test]
   public async Task Version311_ConnectNegativeCompliance_ShouldRejectMalformedFlagsAndClientId()
   {
      // Password flag (0x40) without Username flag (0x80)
      var pwWithoutUser = BuildRawV3Connect("MQTT", 4, connectFlags: 0x42, clientId: "c1", password: "pw"u8);
      await AssertProtocolErrorAsync(pwWithoutUser, MqttProtocolVersion.Unknown);

      // !CleanSession (0x00) + empty ClientId
      var persistentEmptyId = BuildRawV3Connect("MQTT", 4, connectFlags: 0x00, clientId: string.Empty);
      await AssertProtocolErrorAsync(persistentEmptyId, MqttProtocolVersion.Unknown);

      // Reserved bit 0 set (0x03 = CleanSession | Reserved)
      var reservedBit = BuildRawV3Connect("MQTT", 4, connectFlags: 0x03, clientId: "c1");
      await AssertProtocolErrorAsync(reservedBit, MqttProtocolVersion.Unknown);

      // WillFlag = 0 with WillQoS > 0 (0x0A)
      var noWillWithQos = BuildRawV3Connect("MQTT", 4, connectFlags: 0x0A, clientId: "c1");
      await AssertProtocolErrorAsync(noWillWithQos, MqttProtocolVersion.Unknown);

      // WillFlag = 0 with WillRetain = 1 (0x22)
      var noWillWithRetain = BuildRawV3Connect("MQTT", 4, connectFlags: 0x22, clientId: "c1");
      await AssertProtocolErrorAsync(noWillWithRetain, MqttProtocolVersion.Unknown);

      // WillFlag = 1 with WillQoS = 3 (0x1E = CleanSession | WillFlag | WillQoS=3)
      var willQos3 = BuildRawV3Connect("MQTT", 4, connectFlags: 0x1E, clientId: "c1", willTopic: "w/t", willPayload: "x"u8);
      await AssertProtocolErrorAsync(willQos3, MqttProtocolVersion.Unknown);
   }

   [Test]
   public async Task Version311_ControlPacketsNegativeCompliance_ShouldRejectViolations()
   {
      // CONNACK ReturnCode > 5
      await AssertProtocolErrorAsync([0x20, 0x02, 0x00, 0x06], MqttProtocolVersion.V311);
      // CONNACK BodyLength != 2
      await AssertProtocolErrorAsync([0x20, 0x01, 0x00], MqttProtocolVersion.V311);
      await AssertProtocolErrorAsync([0x20, 0x03, 0x00, 0x00, 0x00], MqttProtocolVersion.V311);
      // CONNACK reserved flags 0xFE
      await AssertProtocolErrorAsync([0x20, 0x02, 0x02, 0x00], MqttProtocolVersion.V311);
      await AssertProtocolErrorAsync([0x20, 0x02, 0xFE, 0x00], MqttProtocolVersion.V311);

      // PUBLISH QoS 3 (fixed header 0x36)
      await AssertProtocolErrorAsync([0x36, 0x05, 0x00, 0x01, (byte)'a', 0x00, 0x01], MqttProtocolVersion.V311);
      // PUBLISH DUP=1 on QoS 0 (fixed header 0x38)
      await AssertProtocolErrorAsync([0x38, 0x03, 0x00, 0x01, (byte)'a'], MqttProtocolVersion.V311);
      // PUBLISH PacketId=0 on QoS 1 (fixed header 0x32)
      await AssertProtocolErrorAsync([0x32, 0x05, 0x00, 0x01, (byte)'a', 0x00, 0x00], MqttProtocolVersion.V311);

      // SUBACK invalid return code 0x03
      await AssertProtocolErrorAsync([0x90, 0x03, 0x00, 0x01, 0x03], MqttProtocolVersion.V311);
      // SUBACK empty payload
      await AssertProtocolErrorAsync([0x90, 0x02, 0x00, 0x01], MqttProtocolVersion.V311);

      // Invalid fixed-header reserved bits AND PacketId=0 across PUBACK/PUBREC/PUBREL/PUBCOMP/SUBSCRIBE/UNSUBSCRIBE/UNSUBACK
      await AssertProtocolErrorAsync([0x41, 0x02, 0x00, 0x01], MqttProtocolVersion.V311); // PUBACK bad flags
      await AssertProtocolErrorAsync([0x40, 0x02, 0x00, 0x00], MqttProtocolVersion.V311); // PUBACK pid=0

      await AssertProtocolErrorAsync([0x51, 0x02, 0x00, 0x01], MqttProtocolVersion.V311); // PUBREC bad flags
      await AssertProtocolErrorAsync([0x50, 0x02, 0x00, 0x00], MqttProtocolVersion.V311); // PUBREC pid=0

      await AssertProtocolErrorAsync([0x60, 0x02, 0x00, 0x01], MqttProtocolVersion.V311); // PUBREL bad flags (must be 0x02)
      await AssertProtocolErrorAsync([0x62, 0x02, 0x00, 0x00], MqttProtocolVersion.V311); // PUBREL pid=0

      await AssertProtocolErrorAsync([0x71, 0x02, 0x00, 0x01], MqttProtocolVersion.V311); // PUBCOMP bad flags
      await AssertProtocolErrorAsync([0x70, 0x02, 0x00, 0x00], MqttProtocolVersion.V311); // PUBCOMP pid=0

      await AssertProtocolErrorAsync([0x80, 0x06, 0x00, 0x01, 0x00, 0x01, (byte)'a', 0x00], MqttProtocolVersion.V311); // SUBSCRIBE bad flags
      await AssertProtocolErrorAsync([0x82, 0x06, 0x00, 0x00, 0x00, 0x01, (byte)'a', 0x00], MqttProtocolVersion.V311); // SUBSCRIBE pid=0

      await AssertProtocolErrorAsync([0xA0, 0x05, 0x00, 0x01, 0x00, 0x01, (byte)'a'], MqttProtocolVersion.V311); // UNSUBSCRIBE bad flags
      await AssertProtocolErrorAsync([0xA2, 0x05, 0x00, 0x00, 0x00, 0x01, (byte)'a'], MqttProtocolVersion.V311); // UNSUBSCRIBE pid=0

      await AssertProtocolErrorAsync([0xB1, 0x02, 0x00, 0x01], MqttProtocolVersion.V311); // UNSUBACK bad flags
      await AssertProtocolErrorAsync([0xB0, 0x02, 0x00, 0x00], MqttProtocolVersion.V311); // UNSUBACK pid=0

      // Packet type 15 (AUTH) rejected under V3 with InvalidPacketType
      var authRes = await DispatchRawAsync([0xF0, 0x00], MqttProtocolVersion.V311, new TestPacketHandler());
      await Assert.That(authRes.Failed).IsFalse();
      await Assert.That(authRes.Success).IsEqualTo(PacketDispatchResult.InvalidPacketType);
   }

   [Test]
   public async Task Version5_FixedHeaderReservedBitsAndPublishSubscribeConnAckNegativeCompliance_ShouldRejectViolations()
   {
      // Non-zero / invalid fixed-header reserved bits across V5 control packets
      await AssertProtocolErrorAsync([0x21, 0x03, 0x00, 0x00, 0x00], MqttProtocolVersion.V50); // CONNACK
      await AssertProtocolErrorAsync([0x41, 0x02, 0x00, 0x01], MqttProtocolVersion.V50);       // PUBACK
      await AssertProtocolErrorAsync([0x51, 0x02, 0x00, 0x01], MqttProtocolVersion.V50);       // PUBREC
      await AssertProtocolErrorAsync([0x60, 0x02, 0x00, 0x01], MqttProtocolVersion.V50);       // PUBREL (needs 0x62)
      await AssertProtocolErrorAsync([0x71, 0x02, 0x00, 0x01], MqttProtocolVersion.V50);       // PUBCOMP
      await AssertProtocolErrorAsync([0x80, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, (byte)'a', 0x00], MqttProtocolVersion.V50); // SUBSCRIBE (needs 0x82)
      await AssertProtocolErrorAsync([0x91, 0x04, 0x00, 0x01, 0x00, 0x00], MqttProtocolVersion.V50); // SUBACK
      await AssertProtocolErrorAsync([0xA0, 0x06, 0x00, 0x01, 0x00, 0x00, 0x01, (byte)'a'], MqttProtocolVersion.V50);       // UNSUBSCRIBE (needs 0xA2)
      await AssertProtocolErrorAsync([0xB1, 0x04, 0x00, 0x01, 0x00, 0x00], MqttProtocolVersion.V50); // UNSUBACK
      await AssertProtocolErrorAsync([0xE1, 0x00], MqttProtocolVersion.V50);                   // DISCONNECT
      await AssertProtocolErrorAsync([0xF1, 0x00], MqttProtocolVersion.V50);                   // AUTH

      // PUBLISH QoS 3
      await AssertProtocolErrorAsync([0x36, 0x06, 0x00, 0x01, (byte)'a', 0x00, 0x01, 0x00], MqttProtocolVersion.V50);
      // PUBLISH DUP=1 on QoS 0
      await AssertProtocolErrorAsync([0x38, 0x04, 0x00, 0x01, (byte)'a', 0x00], MqttProtocolVersion.V50);
      // PUBLISH PacketId=0 on QoS 1
      await AssertProtocolErrorAsync([0x32, 0x06, 0x00, 0x01, (byte)'a', 0x00, 0x00, 0x00], MqttProtocolVersion.V50);
      // PUBLISH PacketId=0 on QoS 2
      await AssertProtocolErrorAsync([0x34, 0x06, 0x00, 0x01, (byte)'a', 0x00, 0x00, 0x00], MqttProtocolVersion.V50);
      // PUBLISH empty topic with TopicAlias=0
      await AssertProtocolErrorAsync([0x30, 0x03, 0x00, 0x00, 0x00], MqttProtocolVersion.V50);
      // PUBLISH invalid property ID (SessionExpiryInterval 0x11)
      await AssertProtocolErrorAsync([0x30, 0x09, 0x00, 0x01, (byte)'a', 0x05, 0x11, 0x00, 0x00, 0x00, 0x0A], MqttProtocolVersion.V50);

      // SUBSCRIBE SubscriptionIdentifier = 0
      await AssertProtocolErrorAsync(
         [0x82, 0x09, 0x00, 0x01, 0x02, (byte)PropertyIdentifier.SubscriptionIdentifier, 0x00, 0x00, 0x01, (byte)'a', 0x00],
         MqttProtocolVersion.V50);

      // CONNACK MaximumQos = 2 rejected
      await AssertProtocolErrorAsync(
         [0x20, 0x05, 0x00, 0x00, 0x02, (byte)PropertyIdentifier.MaximumQos, 0x02],
         MqttProtocolVersion.V50);
   }

   [Test]
   public async Task Version5_PublishWithMultipleSubscriptionIdentifiers_ShouldPreserveAllIdsInPacketAndMessage()
   {
      var propBuf = new byte[64];
      var propWriter = new ByteWriter(propBuf);
      int propLen;
      try
      {
         var pe = propWriter.AsPublishPropertyEncoder();
         try
         {
            pe.WriteSubscriptionIdentifier(7);
            pe.WriteSubscriptionIdentifier(42);
            pe.WriteSubscriptionIdentifier(16384);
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

      var rawBuf = new MemoryBuffer();
      var publish = new PublishPacket
      {
         TopicUtf8Bytes = new ReadOnlySequence<byte>("multi/subid"u8.ToArray()),
         Payload = new ReadOnlySequence<byte>("data"u8.ToArray()),
         QualityOfService = QualityOfServiceType.AtMostOnce,
         PropertiesBytes = new ReadOnlySequence<byte>(propBuf[..propLen])
      };
      new PacketVersion5Encoder(rawBuf).WritePublish(in publish);

      uint firstSubId = 0;
      var hasMultiple = false;
      MqttPublishMessage? message = null;

      var handler = new TestPacketHandler
      {
         OnPublish = (in p) =>
         {
            firstSubId = p.SubscriptionIdentifier;
            hasMultiple = p.HasMultipleSubscriptionIdentifiers;
            message = new MqttPublishMessage(in p);
         }
      };

      var res = await DispatchRawAsync(rawBuf.WrittenSpan.ToArray(), MqttProtocolVersion.V50, handler);
      await Assert.That(res.Failed).IsFalse();
      await Assert.That(res.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(firstSubId).IsEqualTo(7u);
      await Assert.That(hasMultiple).IsTrue();
      await Assert.That(message).IsNotNull();
      await Assert.That(message!.SubscriptionIdentifiers).IsEquivalentTo([7u, 42u, 16384u]);
   }

   [Test]
   public async Task Version5_DisconnectAckAndAuth_BodyLengthAndDuplicatePropertyRules_ShouldMatchSpec()
   {
      // --- DISCONNECT ---
      // BodyLength = 0 -> implicit NormalDisconnection
      var discReason = DisconnectReasonCode.UnspecifiedError;
      var discHandler = new TestPacketHandler { OnDisconnect = (in p) => discReason = p.ReasonCode };
      var disc0 = await DispatchRawAsync([0xE0, 0x00], MqttProtocolVersion.V50, discHandler);
      await Assert.That(disc0.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(discReason).IsEqualTo(DisconnectReasonCode.NormalDisconnection);

      // BodyLength = 1 -> explicit reason code
      var disc1 = await DispatchRawAsync([0xE0, 0x01, (byte)DisconnectReasonCode.DisconnectWithWillMessage], MqttProtocolVersion.V50, discHandler);
      await Assert.That(disc1.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(discReason).IsEqualTo(DisconnectReasonCode.DisconnectWithWillMessage);

      // Duplicate SessionExpiryInterval
      await AssertProtocolErrorAsync(
         [0xE0, 0x0C, 0x00, 0x0A, 0x11, 0x00, 0x00, 0x00, 0x01, 0x11, 0x00, 0x00, 0x00, 0x02],
         MqttProtocolVersion.V50);

      // Duplicate ReasonString
      await AssertProtocolErrorAsync(
         [0xE0, 0x0A, 0x00, 0x08, 0x1F, 0x00, 0x01, (byte)'a', 0x1F, 0x00, 0x01, (byte)'b'],
         MqttProtocolVersion.V50);

      // Duplicate ServerReference
      await AssertProtocolErrorAsync(
         [0xE0, 0x0A, 0x00, 0x08, 0x1C, 0x00, 0x01, (byte)'a', 0x1C, 0x00, 0x01, (byte)'b'],
         MqttProtocolVersion.V50);

      // --- PUBACK / PUBREC / PUBREL / PUBCOMP ---
      var ackSpecs = new (byte FixedHeader, string Name)[]
      {
         (0x40, "PUBACK"),
         (0x50, "PUBREC"),
         (0x62, "PUBREL"),
         (0x70, "PUBCOMP")
      };

      foreach (var (fh, _) in ackSpecs)
      {
         // BodyLength < 2 -> ProtocolError
         await AssertProtocolErrorAsync([fh, 0x01, 0x00], MqttProtocolVersion.V50);

         // BodyLength == 2 -> Success (implicit reason code 0x00)
         var invoked2 = false;
         var h2 = new TestPacketHandler
         {
            OnPubAck = (in p) => { invoked2 = p.PacketIdentifier == 5 && p.ReasonCode == PubAckReasonCode.Success; },
            OnPubRec = (in p) => { invoked2 = p.PacketIdentifier == 5 && p.ReasonCode == PubRecReasonCode.Success; },
            OnPubRel = (in p) => { invoked2 = p.PacketIdentifier == 5 && p.ReasonCode == PubRelReasonCode.Success; },
            OnPubComp = (in p) => { invoked2 = p.PacketIdentifier == 5 && p.ReasonCode == PubCompReasonCode.Success; }
         };
         var res2 = await DispatchRawAsync([fh, 0x02, 0x00, 0x05], MqttProtocolVersion.V50, h2);
         await Assert.That(res2.Success).IsEqualTo(PacketDispatchResult.Success);
         await Assert.That(invoked2).IsTrue();

         // BodyLength == 3 -> explicit reason code (0x92 = PacketIdentifierNotFound)
         var invoked3 = false;
         var h3 = new TestPacketHandler
         {
            OnPubAck = (in p) => { invoked3 = p.PacketIdentifier == 6 && (byte)p.ReasonCode == 0x92; },
            OnPubRec = (in p) => { invoked3 = p.PacketIdentifier == 6 && (byte)p.ReasonCode == 0x92; },
            OnPubRel = (in p) => { invoked3 = p.PacketIdentifier == 6 && p.ReasonCode == PubRelReasonCode.PacketIdentifierNotFound; },
            OnPubComp = (in p) => { invoked3 = p.PacketIdentifier == 6 && p.ReasonCode == PubCompReasonCode.PacketIdentifierNotFound; }
         };
         var res3 = await DispatchRawAsync([fh, 0x03, 0x00, 0x06, 0x92], MqttProtocolVersion.V50, h3);
         await Assert.That(res3.Success).IsEqualTo(PacketDispatchResult.Success);
         await Assert.That(invoked3).IsTrue();

         // Duplicate ReasonString -> ProtocolError
         await AssertProtocolErrorAsync(
            [fh, 0x0C, 0x00, 0x07, 0x00, 0x08, 0x1F, 0x00, 0x01, (byte)'x', 0x1F, 0x00, 0x01, (byte)'y'],
            MqttProtocolVersion.V50);
      }

      // --- AUTH ---
      // BodyLength = 0 -> implicit Success
      var authReason = AuthenticateReasonCode.ReAuthenticate;
      var authHandler = new TestPacketHandler { OnAuth = (in p) => authReason = p.ReasonCode };
      var auth0 = await DispatchRawAsync([0xF0, 0x00], MqttProtocolVersion.V50, authHandler);
      await Assert.That(auth0.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(authReason).IsEqualTo(AuthenticateReasonCode.Success);

      // BodyLength = 1 -> explicit ContinueAuthentication
      var auth1 = await DispatchRawAsync([0xF0, 0x01, (byte)AuthenticateReasonCode.ContinueAuthentication], MqttProtocolVersion.V50, authHandler);
      await Assert.That(auth1.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(authReason).IsEqualTo(AuthenticateReasonCode.ContinueAuthentication);

      // Invalid property in AUTH (SessionExpiryInterval 0x11)
      await AssertProtocolErrorAsync(
         [0xF0, 0x07, 0x18, 0x05, 0x11, 0x00, 0x00, 0x00, 0x05],
         MqttProtocolVersion.V50);
   }

   [Test]
   public async Task MultiSegment_ParsingAndEncoding_ShouldHandleFragmentedSequencesCorrectly()
   {
      // 1. SequenceReaderExtensions.TryReadString: <=256B and >256B slow paths across multi-segment buffers
      var smallStr = "multi-segment-utf8-äöü-string-under-256";
      var largeStr = new string('Z', 320) + "-end-äöü";

      var smallBytes = EncodeLengthPrefixedUtf8(smallStr);
      var smallReader = new SequenceReader<byte>(CreateChunkedSequence(smallBytes, chunkSize: 3));
      var smallReadOk = smallReader.TryReadString(out var parsedSmall);
      await Assert.That(smallReadOk).IsTrue();
      await Assert.That(parsedSmall).IsEqualTo(smallStr);

      var largeBytes = EncodeLengthPrefixedUtf8(largeStr);
      var largeReader = new SequenceReader<byte>(CreateChunkedSequence(largeBytes, chunkSize: 13));
      var largeReadOk = largeReader.TryReadString(out var parsedLarge);
      await Assert.That(largeReadOk).IsTrue();
      await Assert.That(parsedLarge).IsEqualTo(largeStr);

      // 2. TryReadVariableByteInteger across 1-byte segments
      uint[] vbiValues = [0, 127, 128, 16383, 16384, 2097151, 2097152, 268435455];
      foreach (var expected in vbiValues)
      {
         var vbiBuf = new byte[4];
         var bw = new ByteWriter(vbiBuf);
         PacketEncoder.WriteVariableByteInteger(ref bw, expected);
         var chunked = CreateChunkedSequence(vbiBuf[..bw.Position], chunkSize: 1);
         var sr = new SequenceReader<byte>(chunked);
         var vbiRes = sr.TryReadVariableByteInteger(out var actual);
         await Assert.That(vbiRes).IsEqualTo(VariableByteIntegerResult.Success);
         await Assert.That(actual).IsEqualTo(expected);
      }

      // VBI NotEnoughData & ExceedMaxValue across 1-byte segments
      var incompleteVbiReader = new SequenceReader<byte>(CreateChunkedSequence([0x80, 0x80], chunkSize: 1));
      await Assert.That(incompleteVbiReader.TryReadVariableByteInteger(out _)).IsEqualTo(VariableByteIntegerResult.NotEnoughData);

      var overflowVbiReader = new SequenceReader<byte>(CreateChunkedSequence([0xFF, 0xFF, 0xFF, 0x80], chunkSize: 1));
      await Assert.That(overflowVbiReader.TryReadVariableByteInteger(out _)).IsEqualTo(VariableByteIntegerResult.ExceedMaxValue);

      // 3. TopicStringValidator.ValidateForSubscribe(ReadOnlySequence<byte>) multi-segment (<=256B and >256B)
      var validShortFilter = CreateChunkedSequence("sensors/+/room/#"u8.ToArray(), chunkSize: 3);
      await Assert.That(TopicStringValidator.ValidateForSubscribe(validShortFilter).Failed).IsFalse();

      var validLongFilter = CreateChunkedSequence(Encoding.UTF8.GetBytes("a/" + new string('b', 300) + "/+/#"), chunkSize: 19);
      await Assert.That(TopicStringValidator.ValidateForSubscribe(validLongFilter).Failed).IsFalse();

      var invalidHashFilter = CreateChunkedSequence("sensors/#/temp"u8.ToArray(), chunkSize: 2);
      await Assert.That(TopicStringValidator.ValidateForSubscribe(invalidHashFilter).Failed).IsTrue();

      var invalidPlusFilter = CreateChunkedSequence("sensors/a+b/temp"u8.ToArray(), chunkSize: 2);
      await Assert.That(TopicStringValidator.ValidateForSubscribe(invalidPlusFilter).Failed).IsTrue();

      var nullCharFilter = CreateChunkedSequence(new byte[] { (byte)'a', 0x00, (byte)'b' }, chunkSize: 1);
      await Assert.That(TopicStringValidator.ValidateForSubscribe(nullCharFilter).Failed).IsTrue();

      await Assert.That(TopicStringValidator.ValidateForSubscribe(ReadOnlySequence<byte>.Empty).Failed).IsTrue();

      // 4. Multi-segment encoding + multi-segment PacketParser roundtrip in BOTH V3.1.1 and V5.0
      var multiTopic = CreateChunkedSequence("chunked/topic/name"u8.ToArray(), chunkSize: 4);
      var multiPayload = CreateChunkedSequence(Encoding.UTF8.GetBytes("chunked-payload-" + new string('X', 300)), chunkSize: 11);

      // V3.1.1 multi-segment encode -> multi-segment parse
      var v3Buffer = new MemoryBuffer();
      var v3Publish = new PublishPacket
      {
         QualityOfService = QualityOfServiceType.AtLeastOnce,
         PacketIdentifier = 123,
         TopicUtf8Bytes = multiTopic,
         Payload = multiPayload
      };
      new PacketVersion3Encoder(v3Buffer, MqttProtocolVersion.V311).WritePublish(in v3Publish);

      string? v3ParsedTopic = null;
      string? v3ParsedPayload = null;
      var v3Handler = new TestPacketHandler
      {
         OnPublish = (in p) =>
         {
            v3ParsedTopic = Encoding.UTF8.GetString(p.TopicUtf8Bytes);
            v3ParsedPayload = Encoding.UTF8.GetString(p.Payload);
         }
      };

      var v3ChunkedWire = CreateChunkedSequence(v3Buffer.WrittenSpan.ToArray(), chunkSize: 2);
      var v3Parser = new PacketParser(new DummyNetworkStream(), v3Handler, MqttProtocolVersion.V311);
      var v3Reader = new SequenceReader<byte>(v3ChunkedWire);
      var v3Dispatch = await v3Parser.TryDispatch(ref v3Reader, out var v3Consumed);
      await Assert.That(v3Dispatch.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(v3Consumed).IsEqualTo((int)v3ChunkedWire.Length);
      await Assert.That(v3ParsedTopic).IsEqualTo("chunked/topic/name");
      await Assert.That(v3ParsedPayload).IsEqualTo("chunked-payload-" + new string('X', 300));

      // V5.0 multi-segment encode (topic + properties + payload) -> multi-segment parse
      var v5PropBuf = new byte[64];
      var v5PropWriter = new ByteWriter(v5PropBuf);
      var pe = v5PropWriter.AsPublishPropertyEncoder();
      pe.WriteContentType("text/plain"u8);
      pe.WriteUserProperty("k"u8, "v"u8);
      v5PropWriter = pe.Encoder.Writer;
      var multiProps = CreateChunkedSequence(v5PropBuf[..v5PropWriter.Position], chunkSize: 3);
      v5PropWriter.Dispose();

      var v5Buffer = new MemoryBuffer();
      var v5Publish = new PublishPacket
      {
         QualityOfService = QualityOfServiceType.ExactlyOnce,
         PacketIdentifier = 456,
         TopicUtf8Bytes = multiTopic,
         Payload = multiPayload,
         PropertiesBytes = multiProps
      };
      new PacketVersion5Encoder(v5Buffer).WritePublish(in v5Publish);

      string? v5ParsedTopic = null;
      string? v5ParsedPayload = null;
      string? v5ParsedContentType = null;
      var v5Handler = new TestPacketHandler
      {
         OnPublish = (in p) =>
         {
            v5ParsedTopic = Encoding.UTF8.GetString(p.TopicUtf8Bytes);
            v5ParsedPayload = Encoding.UTF8.GetString(p.Payload);
            v5ParsedContentType = Encoding.UTF8.GetString(p.ContentTypeUtf8Bytes);
         }
      };

      var v5ChunkedWire = CreateChunkedSequence(v5Buffer.WrittenSpan.ToArray(), chunkSize: 2);
      var v5Parser = new PacketParser(new DummyNetworkStream(), v5Handler, MqttProtocolVersion.V50);
      var v5Reader = new SequenceReader<byte>(v5ChunkedWire);
      var v5Dispatch = await v5Parser.TryDispatch(ref v5Reader, out var v5Consumed);
      await Assert.That(v5Dispatch.Success).IsEqualTo(PacketDispatchResult.Success);
      await Assert.That(v5Consumed).IsEqualTo((int)v5ChunkedWire.Length);
      await Assert.That(v5ParsedTopic).IsEqualTo("chunked/topic/name");
      await Assert.That(v5ParsedPayload).IsEqualTo("chunked-payload-" + new string('X', 300));
      await Assert.That(v5ParsedContentType).IsEqualTo("text/plain");
   }

   [Test]
   public async Task ConnectReasonCodeExtensions_ExhaustiveMapping_ShouldMatchSpecAndAgreeBetweenProtocolAndServer()
   {
      foreach (var reasonCode in Enum.GetValues<ConnectReasonCode>())
      {
         var expected = reasonCode switch
         {
            ConnectReasonCode.Success => ConnectReturnCode.Accepted,
            ConnectReasonCode.BadAuthenticationMethod or ConnectReasonCode.BadUserNameOrPassword
               => ConnectReturnCode.BadUserNameOrPassword,
            ConnectReasonCode.Banned or ConnectReasonCode.NotAuthorized
               => ConnectReturnCode.NotAuthorized,
            ConnectReasonCode.ClientIdentifierNotValid
               => ConnectReturnCode.IdentifierRejected,
            ConnectReasonCode.UseAnotherServer or ConnectReasonCode.ServerUnavailable
               or ConnectReasonCode.ServerBusy or ConnectReasonCode.ServerMoved
               => ConnectReturnCode.ServerUnavailable,
            _ => ConnectReturnCode.UnacceptableProtocolVersion
         };

         var protocolMapped = reasonCode.ToV3ReturnCode();
         var serverMapped = ServerConnectReasonExtensions.get_ToReturnCode(reasonCode);

         await Assert.That(protocolMapped).IsEqualTo(expected);
         await Assert.That(serverMapped).IsEqualTo(expected);
      }
   }

   [Test]
   public async Task PacketIdentifierGenerator_SequentialWrapResetAndConcurrentUniqueness_ShouldHoldInvariants()
   {
      var gen = new PacketIdentifierGenerator();

      // Sequential 1..65535
      for (var i = 1; i <= 65535; i++)
      {
         var id = gen.GenerateNextIdentifier();
         if (id != i)
         {
            Assert.Fail($"Expected {i}, got {id}.");
         }
      }

      // Wrap 65535 -> 1 (never 0)
      await Assert.That(gen.GenerateNextIdentifier()).IsEqualTo((ushort)1);
      await Assert.That(gen.GenerateNextIdentifier()).IsEqualTo((ushort)2);

      // Reset returns to 1
      gen.Reset();
      await Assert.That(gen.GenerateNextIdentifier()).IsEqualTo((ushort)1);

      // Concurrent uniqueness: 8 tasks x 5,000 IDs = 40,000 (< 65,535), all distinct, never 0
      gen.Reset();
      var bag = new ConcurrentBag<ushort>();
      var tasks = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
      {
         for (var j = 0; j < 5000; j++)
         {
            bag.Add(gen.GenerateNextIdentifier());
         }
      }));

      await Task.WhenAll(tasks);

      var all = bag.ToArray();
      await Assert.That(all.Length).IsEqualTo(40000);
      await Assert.That(all.Contains((ushort)0)).IsFalse();
      await Assert.That(all.Distinct().Count()).IsEqualTo(40000);
   }

   [Test]
   public async Task UserPropertyCollection_ConstructorsMixedPropertiesDuplicatesAndEnumerators_ShouldWorkCorrectly()
   {
      // Empty singleton
      await Assert.That(UserPropertyCollection.Empty.Count).IsEqualTo(0);

      // Encode mixed properties: ContentType (non-user), UserProperty("k1","v1"), MessageExpiryInterval (non-user), UserProperty("k1","v2"), UserProperty("k2","v3")
      var propBuf = new byte[256];
      var bw = new ByteWriter(propBuf);
      int propLen;
      try
      {
         var pe = bw.AsPublishPropertyEncoder();
         try
         {
            pe.WriteContentType("application/json"u8);
            pe.WriteUserProperty("k1"u8, "v1"u8);
            pe.WriteMessageExpiryInterval(90);
            pe.WriteUserProperty("k1"u8, "v2"u8);
            pe.WriteUserProperty("k2"u8, "v3"u8);
         }
         finally
         {
            bw = pe.Encoder.Writer;
         }

         propLen = bw.Position;
      }
      finally
      {
         bw.Dispose();
      }

      var raw = propBuf[..propLen];
      var fromSpan = UserPropertyCollection.Create(raw.AsSpan());
      var fromMemory = UserPropertyCollection.Create(raw.AsMemory());
      var fromSequence = UserPropertyCollection.Create(CreateChunkedSequence(raw, chunkSize: 5));

      foreach (var collection in new[] { fromSpan, fromMemory, fromSequence })
      {
         // Only the 3 UserProperties are materialized, preserving duplicates and order
         await Assert.That(collection.Count).IsEqualTo(3);
         await Assert.That(collection[0].Name).IsEqualTo("k1");
         await Assert.That(Encoding.UTF8.GetString(collection[0].Value.Span)).IsEqualTo("v1");
         await Assert.That(collection[1].Name).IsEqualTo("k1");
         await Assert.That(Encoding.UTF8.GetString(collection[1].Value.Span)).IsEqualTo("v2");
         await Assert.That(collection[2].Name).IsEqualTo("k2");
         await Assert.That(Encoding.UTF8.GetString(collection[2].Value.Span)).IsEqualTo("v3");

         // Non-generic IEnumerable.GetEnumerator
         var nonGenericCount = 0;
         foreach (var item in (IEnumerable)collection)
         {
            await Assert.That(item).IsAssignableTo<MqttUserProperty>();
            nonGenericCount++;
         }
         await Assert.That(nonGenericCount).IsEqualTo(3);

         // Direct enumerator sees all 5 raw properties (including non-user ContentType and MessageExpiryInterval)
         var directIds = new List<PropertyIdentifier>();
         var direct = collection.GetDirectEnumerator();
         while (direct.MoveNext())
         {
            directIds.Add(direct.Current.Identifier);
         }

         await Assert.That(directIds).IsEquivalentTo([
            PropertyIdentifier.ContentType,
            PropertyIdentifier.UserProperty,
            PropertyIdentifier.MessageExpiryInterval,
            PropertyIdentifier.UserProperty,
            PropertyIdentifier.UserProperty
         ]);
      }
   }

   [Test]
   public async Task SubscribeOptionsValidator_And_JsonPayloadDecoder_ShouldValidateAndDecodeCorrectly()
   {
      // SubscribeOptionsValidator.Validate
      var validOptions = SubscribeOptions.Create()
         .WithTopicFilter("sensors/+/temp", QualityOfServiceType.AtLeastOnce)
         .WithTopicFilter("alerts/#", QualityOfServiceType.AtMostOnce)
         .Build();
      await Assert.That(SubscribeOptionsValidator.Validate(validOptions).Failed).IsFalse();

      var invalidHashOptions = SubscribeOptions.Create()
         .WithTopicFilter("sensors/#/temp", QualityOfServiceType.AtLeastOnce)
         .Build();
      await Assert.That(SubscribeOptionsValidator.Validate(invalidHashOptions).Failed).IsTrue();

      var invalidPlusOptions = SubscribeOptions.Create()
         .WithTopicFilter("sensors/room+/temp", QualityOfServiceType.AtLeastOnce)
         .Build();
      await Assert.That(SubscribeOptionsValidator.Validate(invalidPlusOptions).Failed).IsTrue();

      var emptyOptions = SubscribeOptions.Create().Build();
      await Assert.That(SubscribeOptionsValidator.Validate(emptyOptions).Failed).IsFalse();

      // JsonPayloadDecoder<T> with JsonSerializerOptions (case-insensitive)
      var optionsDecoder = new JsonPayloadDecoder<DecoderSamplePayload>(
         new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
      var decoded1 = optionsDecoder.Decode("""{"sensor":"thermo-1","value":21.5}"""u8.ToArray());
      await Assert.That(decoded1.Sensor).IsEqualTo("thermo-1");
      await Assert.That(decoded1.Value).IsEqualTo(21.5);

      // JsonPayloadDecoder<T> with source-generated JsonTypeInfo<T>
      var typeInfoDecoder = new JsonPayloadDecoder<DecoderSamplePayload>(
         DecoderSampleJsonContext.Default.DecoderSamplePayload);
      var decoded2 = typeInfoDecoder.Decode("""{"Sensor":"thermo-2","Value":19.25}"""u8.ToArray());
      await Assert.That(decoded2.Sensor).IsEqualTo("thermo-2");
      await Assert.That(decoded2.Value).IsEqualTo(19.25);

      // Null JsonTypeInfo<T> guard
      await Assert.ThrowsAsync<ArgumentNullException>(() =>
      {
         _ = new JsonPayloadDecoder<DecoderSamplePayload>((System.Text.Json.Serialization.Metadata.JsonTypeInfo<DecoderSamplePayload>)null!);
         return Task.CompletedTask;
      });
   }

   private static async Task AssertProtocolErrorAsync(byte[] rawPacket, MqttProtocolVersion protocolVersion)
   {
      var invoked = false;
      var handler = new TestPacketHandler
      {
         OnConnect = (in _) => invoked = true,
         OnConnAck = (in _) => invoked = true,
         OnPublish = (in _) => invoked = true,
         OnPubAck = (in _) => invoked = true,
         OnPubRec = (in _) => invoked = true,
         OnPubRel = (in _) => invoked = true,
         OnPubComp = (in _) => invoked = true,
         OnSubscribe = (in _) => invoked = true,
         OnSubAck = (in _) => invoked = true,
         OnUnsubscribe = (in _) => invoked = true,
         OnUnsubAck = (in _) => invoked = true,
         OnDisconnect = (in _) => invoked = true,
         OnAuth = (in _) => invoked = true
      };

      var result = await DispatchRawAsync(rawPacket, protocolVersion, handler);
      await Assert.That(result.Failed || result.Success != PacketDispatchResult.Success).IsTrue();
      await Assert.That(invoked).IsFalse();
   }

   private static ValueTask<Result<PacketDispatchResult, StringError>> DispatchRawAsync(
      byte[] rawPacket,
      MqttProtocolVersion protocolVersion,
      TestPacketHandler handler)
   {
      var parser = new PacketParser(new DummyNetworkStream(), handler, protocolVersion);
      var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(rawPacket));
      return parser.TryDispatch(ref reader, out _);
   }

   private static byte[] BuildRawV3Connect(
      string protocolName,
      byte protocolLevel,
      byte connectFlags,
      string clientId,
      string? willTopic = null,
      ReadOnlySpan<byte> willPayload = default,
      string? username = null,
      ReadOnlySpan<byte> password = default)
   {
      var body = new byte[256];
      var bw = new ByteWriter(body);
      var protoBytes = Encoding.ASCII.GetBytes(protocolName);
      bw.WriteBigEndian((ushort)protoBytes.Length);
      bw.WriteBytes(protoBytes);
      bw.WriteByte(protocolLevel);
      bw.WriteByte(connectFlags);
      bw.WriteBigEndian((ushort)60);

      var clientBytes = Encoding.UTF8.GetBytes(clientId);
      bw.WriteBigEndian((ushort)clientBytes.Length);
      if (clientBytes.Length > 0) bw.WriteBytes(clientBytes);

      if ((connectFlags & 0x04) != 0)
      {
         var wt = Encoding.UTF8.GetBytes(willTopic ?? string.Empty);
         bw.WriteBigEndian((ushort)wt.Length);
         if (wt.Length > 0) bw.WriteBytes(wt);
         bw.WriteBigEndian((ushort)willPayload.Length);
         if (!willPayload.IsEmpty) bw.WriteBytes(willPayload);
      }

      if ((connectFlags & 0x80) != 0)
      {
         var u = Encoding.UTF8.GetBytes(username ?? string.Empty);
         bw.WriteBigEndian((ushort)u.Length);
         if (u.Length > 0) bw.WriteBytes(u);
      }

      if ((connectFlags & 0x40) != 0)
      {
         bw.WriteBigEndian((ushort)password.Length);
         if (!password.IsEmpty) bw.WriteBytes(password);
      }

      var bodyLen = bw.Position;
      bw.Dispose();

      var total = new byte[5 + bodyLen];
      var full = new ByteWriter(total);
      PacketEncoder.WriteFixedHeader(ref full, MqttPacketType.Connect, 0, bodyLen);
      full.WriteBytes(body.AsSpan(0, bodyLen));
      var result = total[..full.Position];
      full.Dispose();
      return result;
   }

   private static byte[] EncodeLengthPrefixedUtf8(string value)
   {
      var utf8 = Encoding.UTF8.GetBytes(value);
      var result = new byte[2 + utf8.Length];
      result[0] = (byte)(utf8.Length >> 8);
      result[1] = (byte)(utf8.Length & 0xFF);
      utf8.CopyTo(result.AsSpan(2));
      return result;
   }

   private static ReadOnlySequence<byte> CreateChunkedSequence(byte[] data, int chunkSize)
   {
      if (data.Length == 0)
      {
         return ReadOnlySequence<byte>.Empty;
      }

      ChunkSegment? first = null;
      ChunkSegment? last = null;

      for (var offset = 0; offset < data.Length; offset += chunkSize)
      {
         var len = Math.Min(chunkSize, data.Length - offset);
         var slice = data.AsMemory(offset, len);
         if (first is null)
         {
            first = new ChunkSegment(slice);
            last = first;
         }
         else
         {
            last = last!.Append(slice);
         }
      }

      return new ReadOnlySequence<byte>(first!, 0, last!, last!.Memory.Length);
   }

   private sealed class ChunkSegment : ReadOnlySequenceSegment<byte>
   {
      public ChunkSegment(ReadOnlyMemory<byte> memory)
      {
         Memory = memory;
      }

      public ChunkSegment Append(ReadOnlyMemory<byte> memory)
      {
         var next = new ChunkSegment(memory)
         {
            RunningIndex = RunningIndex + Memory.Length
         };
         Next = next;
         return next;
      }
   }
}
