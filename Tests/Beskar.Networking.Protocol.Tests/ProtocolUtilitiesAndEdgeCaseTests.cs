using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Text;
using Beskar.Memory.Flags;
using Beskar.Networking.Protocol.Attributes;
using Beskar.Networking.Protocol.Frames;
using Beskar.Networking.Protocol.Payloads;
using Beskar.Networking.Protocol.Utilities;

namespace Beskar.Networking.Protocol.Tests;

[GenerateFramingProtocol]
public partial struct AllSizesProtocolFieldPacket
{
   [ProtocolField(Order = 0)]
   public byte ByteField { get; set; }

   [ProtocolField(Order = 1)]
   public ushort UShortField { get; set; }

   [ProtocolField(Order = 2)]
   public uint UIntField { get; set; }

   [ProtocolField(Order = 3)]
   public ulong ULongField { get; set; }

   [ProtocolField(Order = 4)]
   public float FloatField { get; set; }

   [ProtocolField(Order = 5)]
   public double DoubleField { get; set; }
}

[GenerateFramingProtocol]
public partial struct RemainingBytesSequencePacket
{
   [MagicBytes(0xCA, 0xFE, Order = 0)]
   public partial bool Magic { get; }

   [VersionField(Order = 1)]
   public byte Version { get; set; }

   [ByteSequenceField("", Order = 2)]
   public ReadOnlySequence<byte> Remainder { get; set; }
}

[GenerateFramingProtocol]
public partial record struct GeneratedRecordStructPacket
{
   [MagicBytes(0x5A, 0xA5, Order = 0)]
   public partial bool Magic { get; }

   [VersionField(Order = 1)]
   public byte Version { get; set; }

   [ProtocolField(Order = 2)]
   public uint CorrelationId { get; set; }

   [VarNumberField(Order = 3)]
   public int BodyLength { get; set; }

   [ByteSequenceField(nameof(BodyLength), Order = 4)]
   public ReadOnlySequence<byte> Body { get; set; }
}

[GenerateFramingProtocol]
public partial struct AllFieldTypesRewindPacket
{
   [MagicBytes(0xBE, 0x5C, Order = 0)]
   public partial bool Magic { get; }

   [VersionField(Order = 1)]
   public byte Version { get; set; }

   [ProtocolField(Order = 2)]
   public byte Field1 { get; set; }

   [ProtocolField(Order = 3)]
   public ushort Field2 { get; set; }

   [ProtocolField(Order = 4)]
   public uint Field4 { get; set; }

   [ProtocolField(Order = 5)]
   public ulong Field8 { get; set; }

   [FlagsField(Order = 6)]
   public PackedBools8 Flags8 { get; set; }

   [FlagsField(Order = 7)]
   public PackedBools16 Flags16 { get; set; }

   [FlagsField(Order = 8)]
   public PackedBools32 Flags32 { get; set; }

   [FlagsField(Order = 9)]
   public PackedBools64 Flags64 { get; set; }

   [VarNumberField(Order = 10)]
   public int PayloadLength { get; set; }

   [ByteSequenceField(nameof(PayloadLength), Order = 11)]
   public ReadOnlySequence<byte> Payload { get; set; }
}

public struct MinimalFourMemberFrame : IFramingProtocol<MinimalFourMemberFrame>
{
   public int Value { get; set; }

   public readonly int GetEncodedLength() => 4;

   public readonly bool TryWrite(Span<byte> destination, out int bytesWritten)
   {
      if (destination.Length < 4)
      {
         bytesWritten = 0;
         return false;
      }

      BinaryPrimitives.WriteInt32BigEndian(destination, Value);
      bytesWritten = 4;
      return true;
   }

   public readonly void WriteTo(IBufferWriter<byte> writer)
   {
      var span = writer.GetSpan(4);
      BinaryPrimitives.WriteInt32BigEndian(span, Value);
      writer.Advance(4);
   }

   public static bool TryRead(ref SequenceReader<byte> reader, out MinimalFourMemberFrame result)
   {
      if (!reader.TryReadBigEndian(out int val))
      {
         result = default;
         return false;
      }

      result = new MinimalFourMemberFrame { Value = val };
      return true;
   }
}

public sealed class ProtocolUtilitiesAndEdgeCaseTests
{
   private sealed class SegmentNode : ReadOnlySequenceSegment<byte>
   {
      public SegmentNode(ReadOnlyMemory<byte> memory)
      {
         Memory = memory;
      }

      public SegmentNode Append(ReadOnlyMemory<byte> memory)
      {
         var next = new SegmentNode(memory)
         {
            RunningIndex = RunningIndex + Memory.Length
         };
         Next = next;
         return next;
      }
   }

   private static ReadOnlySequence<byte> CreateChunkedSequence(byte[] data, int chunkSize = 1)
   {
      if (data.Length == 0)
      {
         return ReadOnlySequence<byte>.Empty;
      }

      var firstLen = Math.Min(chunkSize, data.Length);
      var head = new SegmentNode(data.AsMemory(0, firstLen));
      var tail = head;
      for (var i = firstLen; i < data.Length; i += chunkSize)
      {
         var len = Math.Min(chunkSize, data.Length - i);
         tail = tail.Append(data.AsMemory(i, len));
      }

      return new ReadOnlySequence<byte>(head, 0, tail, tail.Memory.Length);
   }

   private sealed class Utf8StringOnlySerializer : IResilientSerializer
   {
      public void Serialize<T>(T value, IBufferWriter<byte> writer)
      {
         var text = value?.ToString() ?? string.Empty;
         var byteCount = Encoding.UTF8.GetByteCount(text);
         if (byteCount == 0)
         {
            return;
         }

         var span = writer.GetSpan(byteCount);
         var written = Encoding.UTF8.GetBytes(text, span);
         writer.Advance(written);
      }

      public T? Deserialize<T>(in ReadOnlySequence<byte> sequence)
      {
         var text = Encoding.UTF8.GetString(sequence.ToArray());
         return (T?)(object)text;
      }
   }

   private sealed class UnknownCustomPayload : IResilientPayload
   {
   }

   private static (ResilientFrameKind Kind,
      TFrame DefaultFrame,
      TFrame SeqFrame,
      TFrame MemFrame,
      TFrame ArrFrame,
      TFrame MsgSeq,
      TFrame MsgMem,
      TFrame MsgArr,
      ReadOnlySequence<byte> PayloadSeq,
      bool GotPayload,
      ConnectPacketPayload? ExtractedPayload)
      ExerciseFramingDefaults<TFrame>(TFrame instance)
      where TFrame : struct, IFramingProtocol<TFrame>
   {
      var gotPayload = instance.TryGetPayload<ConnectPacketPayload>(out var extracted);
      return (
         instance.GetFrameKind(),
         TFrame.CreateFrame(ResilientFrameKind.Connect),
         TFrame.CreateFrame(ResilientFrameKind.Ping, new ReadOnlySequence<byte>([1, 2, 3])),
         TFrame.CreateFrame(ResilientFrameKind.Pong, new ReadOnlyMemory<byte>([4, 5])),
         TFrame.CreateFrame(ResilientFrameKind.Disconnect, [6, 7]),
         TFrame.CreateMessage(new ReadOnlySequence<byte>([8, 9])),
         TFrame.CreateMessage(new ReadOnlyMemory<byte>([10])),
         TFrame.CreateMessage([11, 12]),
         instance.GetPayloadSequence(),
         gotPayload,
         extracted
      );
   }

   [Test]
   public async Task PooledBufferWriter_GrowthPreservesBytes_AndEnforcesBoundsAndDisposal()
   {
      using var writer = new PooledBufferWriter(initialCapacity: 16);

      var initialCapacity = writer.Capacity;
      await Assert.That(initialCapacity).IsGreaterThanOrEqualTo(16);
      await Assert.That(writer.WrittenCount).IsEqualTo(0);
      await Assert.That(writer.FreeCapacity).IsEqualTo(initialCapacity);
      await Assert.That(writer.WrittenSpan.IsEmpty).IsTrue();
      await Assert.That(writer.WrittenMemory.IsEmpty).IsTrue();

      // Advance(0) is a no-op
      writer.Advance(0);
      await Assert.That(writer.WrittenCount).IsEqualTo(0);

      var expected = new List<byte>();

      // Fill exact current capacity via GetSpan
      var fill1 = writer.GetSpan(initialCapacity);
      for (var i = 0; i < initialCapacity; i++)
      {
         fill1[i] = (byte)(i & 0xFF);
         expected.Add(fill1[i]);
      }
      writer.Advance(initialCapacity);
      await Assert.That(writer.FreeCapacity).IsEqualTo(0);

      // Grow via GetSpan(sizeHint: 0) when FreeCapacity == 0
      int afterZeroHintLen;
      {
         var afterZeroHint = writer.GetSpan(0);
         afterZeroHintLen = afterZeroHint.Length;
         afterZeroHint[0] = 0xAA;
         expected.Add(0xAA);
         writer.Advance(1);
      }
      await Assert.That(afterZeroHintLen).IsGreaterThan(0);
      await Assert.That(writer.Capacity).IsGreaterThan(initialCapacity);

      // Fill remaining space then trigger negative sizeHint resize via GetMemory(-5)
      var remaining1 = writer.FreeCapacity;
      var fillRemaining = writer.GetMemory(remaining1);
      for (var i = 0; i < remaining1; i++)
      {
         fillRemaining.Span[i] = 0xBB;
         expected.Add(0xBB);
      }
      writer.Advance(remaining1);
      await Assert.That(writer.FreeCapacity).IsEqualTo(0);

      var capacityBeforeNeg = writer.Capacity;
      var memAfterNeg = writer.GetMemory(-5);
      await Assert.That(memAfterNeg.Length).IsGreaterThan(0);
      await Assert.That(writer.Capacity).IsGreaterThan(capacityBeforeNeg);
      memAfterNeg.Span[0] = 0xCC;
      expected.Add(0xCC);
      writer.Advance(1);

      // Trigger resize with sizeHint > currentLength via GetMemory
      var hugeHint = writer.Capacity * 2 + 17;
      var bigMem = writer.GetMemory(hugeHint);
      await Assert.That(bigMem.Length).IsGreaterThanOrEqualTo(hugeHint);
      for (var i = 0; i < hugeHint; i++)
      {
         var b = (byte)((i * 7) & 0xFF);
         bigMem.Span[i] = b;
         expected.Add(b);
      }
      writer.Advance(hugeHint);

      // Trigger resize with sizeHint > FreeCapacity but <= currentLength via GetSpan
      var fillToNearFull = writer.FreeCapacity - 2;
      if (fillToNearFull > 0)
      {
         var nearFullSpan = writer.GetSpan(fillToNearFull);
         nearFullSpan[..fillToNearFull].Fill(0xDD);
         for (var i = 0; i < fillToNearFull; i++) expected.Add(0xDD);
         writer.Advance(fillToNearFull);
      }

      var capBeforeModestGrow = writer.Capacity;
      var modestHint = writer.FreeCapacity + 4;
      {
         var modestSpan = writer.GetSpan(modestHint);
         for (var i = 0; i < modestHint; i++)
         {
            modestSpan[i] = 0xEE;
            expected.Add(0xEE);
         }
         writer.Advance(modestHint);
      }
      await Assert.That(writer.Capacity).IsGreaterThan(capBeforeModestGrow);

      await Assert.That(writer.WrittenCount).IsEqualTo(expected.Count);
      await Assert.That(writer.FreeCapacity).IsEqualTo(writer.Capacity - writer.WrittenCount);
      await Assert.That(writer.WrittenSpan.ToArray()).IsEquivalentTo(expected.ToArray());
      await Assert.That(writer.WrittenMemory.ToArray()).IsEquivalentTo(expected.ToArray());

      // Bounds checks on Advance
      var negativeEx = Assert.Throws<ArgumentOutOfRangeException>(() => writer.Advance(-1));
      await Assert.That(negativeEx).IsNotNull();

      var overFreeEx = Assert.Throws<ArgumentOutOfRangeException>(() => writer.Advance(writer.FreeCapacity + 1));
      await Assert.That(overFreeEx).IsNotNull();

      var overCapEx = Assert.Throws<ArgumentOutOfRangeException>(() => writer.Advance(writer.Capacity + 1));
      await Assert.That(overCapEx).IsNotNull();

      // Dispose resets state and double-dispose is idempotent
      writer.Dispose();
      await Assert.That(writer.Capacity).IsEqualTo(0);
      await Assert.That(writer.WrittenCount).IsEqualTo(0);
      await Assert.That(writer.FreeCapacity).IsEqualTo(0);
      await Assert.That(writer.WrittenSpan.IsEmpty).IsTrue();
      await Assert.That(writer.WrittenMemory.IsEmpty).IsTrue();

      await Assert.That(() => writer.Dispose()).ThrowsNothing();
   }

   [Test]
   public async Task IResilientSerializer_DefaultInterfaceMethods_ShouldHandleAllSpanAndReaderCases()
   {
      IResilientSerializer serializer = new Utf8StringOnlySerializer();
      const string message = "Beskar-Serializer-✓";
      var expectedBytes = Encoding.UTF8.GetBytes(message);

      // Exact-size span
      var exactBuffer = new byte[expectedBytes.Length];
      var exactOk = serializer.TrySerialize(message, exactBuffer, out var exactWritten);
      await Assert.That(exactOk).IsTrue();
      await Assert.That(exactWritten).IsEqualTo(expectedBytes.Length);
      await Assert.That(exactBuffer).IsEquivalentTo(expectedBytes);

      // Oversized span
      var oversizedBuffer = new byte[expectedBytes.Length + 8];
      Array.Fill<byte>(oversizedBuffer, 0x55);
      var overOk = serializer.TrySerialize(message, oversizedBuffer, out var overWritten);
      await Assert.That(overOk).IsTrue();
      await Assert.That(overWritten).IsEqualTo(expectedBytes.Length);
      await Assert.That(oversizedBuffer[..overWritten]).IsEquivalentTo(expectedBytes);
      await Assert.That(oversizedBuffer[overWritten]).IsEqualTo((byte)0x55);

      // Undersized span
      var undersizedBuffer = new byte[expectedBytes.Length - 1];
      var underOk = serializer.TrySerialize(message, undersizedBuffer, out var underWritten);
      await Assert.That(underOk).IsFalse();
      await Assert.That(underWritten).IsEqualTo(0);

      // Empty span for non-empty payload -> false; for empty payload -> true
      var emptyOkForNonEmpty = serializer.TrySerialize(message, Span<byte>.Empty, out var emptyWritten1);
      await Assert.That(emptyOkForNonEmpty).IsFalse();
      await Assert.That(emptyWritten1).IsEqualTo(0);

      var emptyOkForEmpty = serializer.TrySerialize(string.Empty, Span<byte>.Empty, out var emptyWritten2);
      await Assert.That(emptyOkForEmpty).IsTrue();
      await Assert.That(emptyWritten2).IsEqualTo(0);

      // Deserialize(ref SequenceReader<byte>) single segment
      string? singleResult;
      bool singleAtEnd;
      {
         var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(expectedBytes));
         singleResult = serializer.Deserialize<string>(ref reader);
         singleAtEnd = reader.End;
      }
      await Assert.That(singleResult).IsEqualTo(message);
      await Assert.That(singleAtEnd).IsTrue();

      // Deserialize(ref SequenceReader<byte>) partially consumed multi-segment sequence
      var prefixed = new byte[] { 0xFF, 0xFE, 0xFD }.Concat(expectedBytes).ToArray();
      var multiSeg = CreateChunkedSequence(prefixed, chunkSize: 2);
      await Assert.That(multiSeg.IsSingleSegment).IsFalse();

      string? multiResult;
      bool multiAtEnd;
      long multiConsumed;
      {
         var reader = new SequenceReader<byte>(multiSeg);
         reader.Advance(3); // consume prefix
         multiResult = serializer.Deserialize<string>(ref reader);
         multiAtEnd = reader.End;
         multiConsumed = reader.Consumed;
      }

      await Assert.That(multiResult).IsEqualTo(message);
      await Assert.That(multiAtEnd).IsTrue();
      await Assert.That(multiConsumed).IsEqualTo(prefixed.Length);
   }

   [Test]
   public async Task IFramingProtocol_DefaultInterfaceMethods_OnMinimalStruct_ShouldReturnDefaults()
   {
      var instance = new MinimalFourMemberFrame { Value = 12345 };
      var res = ExerciseFramingDefaults(instance);

      await Assert.That(res.Kind).IsEqualTo(ResilientFrameKind.Message);
      await Assert.That(res.DefaultFrame).IsEqualTo(default(MinimalFourMemberFrame));
      await Assert.That(res.SeqFrame).IsEqualTo(default(MinimalFourMemberFrame));
      await Assert.That(res.MemFrame).IsEqualTo(default(MinimalFourMemberFrame));
      await Assert.That(res.ArrFrame).IsEqualTo(default(MinimalFourMemberFrame));
      await Assert.That(res.MsgSeq).IsEqualTo(default(MinimalFourMemberFrame));
      await Assert.That(res.MsgMem).IsEqualTo(default(MinimalFourMemberFrame));
      await Assert.That(res.MsgArr).IsEqualTo(default(MinimalFourMemberFrame));
      await Assert.That(res.PayloadSeq.IsEmpty).IsTrue();
      await Assert.That(res.GotPayload).IsFalse();
      await Assert.That(res.ExtractedPayload).IsNull();
   }

   [Test]
   public async Task GeneratedProtocolFields_AllSizes_ShouldWriteBigEndianWireBytesAndRoundtrip()
   {
      var original = new AllSizesProtocolFieldPacket
      {
         ByteField = 0x7B,
         UShortField = 0x1234,
         UIntField = 0x89ABCDEFU,
         ULongField = 0x0123456789ABCDEFUL,
         FloatField = -123.456f,
         DoubleField = 987654321.123456789
      };

      await Assert.That(original.GetEncodedLength()).IsEqualTo(1 + 2 + 4 + 8 + 4 + 8);

      var buffer = new byte[original.GetEncodedLength()];
      var writeOk = original.TryWrite(buffer, out var written);
      await Assert.That(writeOk).IsTrue();
      await Assert.That(written).IsEqualTo(27);

      // Verify exact big-endian wire layout
      await Assert.That(buffer[0]).IsEqualTo((byte)0x7B);
      await Assert.That(buffer[1..3]).IsEquivalentTo(new byte[] { 0x12, 0x34 });
      await Assert.That(buffer[3..7]).IsEquivalentTo(new byte[] { 0x89, 0xAB, 0xCD, 0xEF });
      await Assert.That(buffer[7..15]).IsEquivalentTo(new byte[] { 0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF });

      var expectedFloatBytes = new byte[4];
      BinaryPrimitives.WriteUInt32BigEndian(expectedFloatBytes, BitConverter.SingleToUInt32Bits(original.FloatField));
      await Assert.That(buffer[15..19]).IsEquivalentTo(expectedFloatBytes);

      var expectedDoubleBytes = new byte[8];
      BinaryPrimitives.WriteUInt64BigEndian(expectedDoubleBytes, BitConverter.DoubleToUInt64Bits(original.DoubleField));
      await Assert.That(buffer[19..27]).IsEquivalentTo(expectedDoubleBytes);

      // Roundtrip via 1-byte chunked sequence
      bool readOk;
      AllSizesProtocolFieldPacket readBack;
      bool atEnd;
      {
         var reader = new SequenceReader<byte>(CreateChunkedSequence(buffer, chunkSize: 1));
         readOk = AllSizesProtocolFieldPacket.TryRead(ref reader, out readBack);
         atEnd = reader.End;
      }

      await Assert.That(readOk).IsTrue();
      await Assert.That(atEnd).IsTrue();
      await Assert.That(readBack.ByteField).IsEqualTo(original.ByteField);
      await Assert.That(readBack.UShortField).IsEqualTo(original.UShortField);
      await Assert.That(readBack.UIntField).IsEqualTo(original.UIntField);
      await Assert.That(readBack.ULongField).IsEqualTo(original.ULongField);
      await Assert.That(BitConverter.SingleToUInt32Bits(readBack.FloatField))
         .IsEqualTo(BitConverter.SingleToUInt32Bits(original.FloatField));
      await Assert.That(BitConverter.DoubleToUInt64Bits(readBack.DoubleField))
         .IsEqualTo(BitConverter.DoubleToUInt64Bits(original.DoubleField));
   }

   [Test]
   public async Task ByteSequenceFieldEmptyLength_AndGeneratedRecordStruct_ShouldRoundtrip()
   {
      // [ByteSequenceField("")] consumes all remaining bytes
      var tailBytes = "RemainingPayloadData!"u8.ToArray();
      var remPacket = new RemainingBytesSequencePacket
      {
         Version = 7,
         Remainder = new ReadOnlySequence<byte>(tailBytes)
      };

      var remBuffer = new byte[remPacket.GetEncodedLength()];
      await Assert.That(remBuffer.Length).IsEqualTo(2 + 1 + tailBytes.Length);
      await Assert.That(remPacket.TryWrite(remBuffer, out var remWritten)).IsTrue();
      await Assert.That(remWritten).IsEqualTo(remBuffer.Length);

      bool remReadOk;
      RemainingBytesSequencePacket remReadBack;
      bool remAtEnd;
      {
         var reader = new SequenceReader<byte>(CreateChunkedSequence(remBuffer, chunkSize: 2));
         remReadOk = RemainingBytesSequencePacket.TryRead(ref reader, out remReadBack);
         remAtEnd = reader.End;
      }

      // Mutate source buffer to confirm safeCopyData default copied the tail
      Array.Fill<byte>(remBuffer, 0x00);

      await Assert.That(remReadOk).IsTrue();
      await Assert.That(remAtEnd).IsTrue();
      await Assert.That(remReadBack.Magic).IsTrue();
      await Assert.That(remReadBack.Version).IsEqualTo((byte)7);
      await Assert.That(remReadBack.Remainder.ToArray()).IsEquivalentTo(tailBytes);

      // [GenerateFramingProtocol] partial record struct roundtrip
      var body = new byte[] { 10, 20, 30, 40, 50 };
      var recOriginal = new GeneratedRecordStructPacket
      {
         Version = 3,
         CorrelationId = 0xDEADBEEFU,
         BodyLength = body.Length,
         Body = new ReadOnlySequence<byte>(body)
      };

      var abw = new ArrayBufferWriter<byte>();
      recOriginal.WriteTo(abw);
      await Assert.That(abw.WrittenCount).IsEqualTo(recOriginal.GetEncodedLength());

      bool recReadOk;
      GeneratedRecordStructPacket recReadBack;
      {
         var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(abw.WrittenSpan.ToArray()));
         recReadOk = GeneratedRecordStructPacket.TryRead(ref reader, out recReadBack);
      }

      await Assert.That(recReadOk).IsTrue();
      await Assert.That(recReadBack.Magic).IsTrue();
      await Assert.That(recReadBack.Version).IsEqualTo((byte)3);
      await Assert.That(recReadBack.CorrelationId).IsEqualTo(0xDEADBEEFU);
      await Assert.That(recReadBack.BodyLength).IsEqualTo(body.Length);
      await Assert.That(recReadBack.Body.ToArray()).IsEquivalentTo(body);
   }

   [Test]
   public async Task SequenceReaderRewindContract_TruncatedReadsRewindToNonZeroConsumed_ProtocolViolationsDoNot()
   {
      byte f8 = 0xA1;
      ushort f16 = 0xB2C3;
      uint f32 = 0xD4E5F607U;
      ulong f64 = 0x0123456789ABCDEFUL;

      var payload1 = "FrameOne"u8.ToArray();
      var frame1 = new AllFieldTypesRewindPacket
      {
         Version = 1,
         Field1 = 0x11,
         Field2 = 0x2233,
         Field4 = 0x44556677U,
         Field8 = 0x8899AABBCCDDEEFFUL,
         Flags8 = Unsafe.As<byte, PackedBools8>(ref f8),
         Flags16 = Unsafe.As<ushort, PackedBools16>(ref f16),
         Flags32 = Unsafe.As<uint, PackedBools32>(ref f32),
         Flags64 = Unsafe.As<ulong, PackedBools64>(ref f64),
         PayloadLength = payload1.Length,
         Payload = new ReadOnlySequence<byte>(payload1)
      };

      // Frame 2 has a 2-byte VarNumber payload length (130) so VarNumber truncation is also exercised
      var payload2 = Enumerable.Range(0, 130).Select(i => (byte)i).ToArray();
      var frame2 = new AllFieldTypesRewindPacket
      {
         Version = 2,
         Field1 = 0xAA,
         Field2 = 0xBBCC,
         Field4 = 0xDDEEFF00U,
         Field8 = 0x1122334455667788UL,
         Flags8 = Unsafe.As<byte, PackedBools8>(ref f8),
         Flags16 = Unsafe.As<ushort, PackedBools16>(ref f16),
         Flags32 = Unsafe.As<uint, PackedBools32>(ref f32),
         Flags64 = Unsafe.As<ulong, PackedBools64>(ref f64),
         PayloadLength = payload2.Length,
         Payload = new ReadOnlySequence<byte>(payload2)
      };

      var frame1Bytes = new byte[frame1.GetEncodedLength()];
      await Assert.That(frame1.TryWrite(frame1Bytes, out _)).IsTrue();

      var frame2Bytes = new byte[frame2.GetEncodedLength()];
      await Assert.That(frame2.TryWrite(frame2Bytes, out _)).IsTrue();

      // 1) Truncation at EVERY byte offset of Frame #2 after reading Frame #1 must rewind back to non-zero initialConsumed
      for (var truncLen = 1; truncLen < frame2Bytes.Length; truncLen++)
      {
         var combined = new byte[frame1Bytes.Length + truncLen];
         frame1Bytes.CopyTo(combined, 0);
         frame2Bytes.AsSpan(0, truncLen).CopyTo(combined.AsSpan(frame1Bytes.Length));

         bool firstOk;
         long initialConsumed;
         bool secondOk;
         long afterFailedConsumed;
         {
            var reader = new SequenceReader<byte>(CreateChunkedSequence(combined, chunkSize: 3));
            firstOk = AllFieldTypesRewindPacket.TryRead(ref reader, out _);
            initialConsumed = reader.Consumed;
            secondOk = AllFieldTypesRewindPacket.TryRead(ref reader, out _);
            afterFailedConsumed = reader.Consumed;
         }

         await Assert.That(firstOk).IsTrue();
         await Assert.That(initialConsumed).IsEqualTo(frame1Bytes.Length);
         await Assert.That(secondOk).IsFalse();
         await Assert.That(afterFailedConsumed).IsEqualTo(initialConsumed);
      }

      // 2) Protocol violation: bad 2nd magic byte leaves reader.Consumed > initialConsumed
      var badMagicFrame2 = (byte[])frame2Bytes.Clone();
      badMagicFrame2[1] = 0x00; // corrupt 2nd magic byte (0xBE, 0x00)
      {
         var combined = frame1Bytes.Concat(badMagicFrame2).ToArray();
         long initialConsumed;
         bool secondOk;
         long afterConsumed;
         {
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(combined));
            AllFieldTypesRewindPacket.TryRead(ref reader, out _);
            initialConsumed = reader.Consumed;
            secondOk = AllFieldTypesRewindPacket.TryRead(ref reader, out _);
            afterConsumed = reader.Consumed;
         }

         await Assert.That(secondOk).IsFalse();
         await Assert.That(afterConsumed).IsGreaterThan(initialConsumed);
         await Assert.That(afterConsumed).IsEqualTo(initialConsumed + 2);
      }

      // 3) Protocol violation: negative PayloadLength leaves reader.Consumed > initialConsumed
      // Fixed header before VarNumber in AllFieldTypesRewindPacket: 2(magic)+1(ver)+1+2+4+8(protocol)+1+2+4+8(flags) = 33 bytes
      const int varNumberOffset = 33;
      {
         var negLenFrame2 = frame2Bytes[..varNumberOffset]
            .Concat(new byte[] { 0xFF, 0xFF, 0xFF, 0xFF, 0x0F }) // decodes to (int)-1
            .ToArray();
         var combined = frame1Bytes.Concat(negLenFrame2).ToArray();

         long initialConsumed;
         bool secondOk;
         long afterConsumed;
         {
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(combined));
            AllFieldTypesRewindPacket.TryRead(ref reader, out _);
            initialConsumed = reader.Consumed;
            secondOk = AllFieldTypesRewindPacket.TryRead(ref reader, out _);
            afterConsumed = reader.Consumed;
         }

         await Assert.That(secondOk).IsFalse();
         await Assert.That(afterConsumed).IsGreaterThan(initialConsumed);
      }

      // 4) Protocol violation: overlong >=10-byte varint leaves reader.Consumed > initialConsumed
      {
         var overlongVarintFrame2 = frame2Bytes[..varNumberOffset]
            .Concat(new byte[] { 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01 })
            .ToArray();
         var combined = frame1Bytes.Concat(overlongVarintFrame2).ToArray();

         long initialConsumed;
         bool secondOk;
         long afterConsumed;
         {
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(combined));
            AllFieldTypesRewindPacket.TryRead(ref reader, out _);
            initialConsumed = reader.Consumed;
            secondOk = AllFieldTypesRewindPacket.TryRead(ref reader, out _);
            afterConsumed = reader.Consumed;
         }

         await Assert.That(secondOk).IsFalse();
         await Assert.That(afterConsumed).IsGreaterThan(initialConsumed);
      }
   }

   [Test]
   public async Task VarNumber_Length5To10Transitions_Overlong_Truncated_SignedNegatives_AndMultiSegment()
   {
      (ulong Value, int ExpectedLength)[] transitions =
      [
         (268_435_456UL, 5),
         (34_359_738_367UL, 5),
         (34_359_738_368UL, 6),
         (4_398_046_511_103UL, 6),
         (4_398_046_511_104UL, 7),
         (562_949_953_421_311UL, 7),
         (562_949_953_421_312UL, 8),
         (72_057_594_037_927_935UL, 8),
         (72_057_594_037_927_936UL, 9),
         (9_223_372_036_854_775_807UL, 9),
         (9_223_372_036_854_775_808UL, 10),
         (ulong.MaxValue, 10)
      ];

      var buf = new byte[16];
      foreach (var (value, expectedLen) in transitions)
      {
         await Assert.That(VarNumber.GetEncodedLength(value)).IsEqualTo(expectedLen);
         var written = VarNumber.Write(buf, value);
         await Assert.That(written).IsEqualTo(expectedLen);

         // Single-byte-per-segment multi-segment ReadOnlySequence roundtrip
         var chunked = CreateChunkedSequence(buf[..written], chunkSize: 1);
         bool ok;
         ulong readVal;
         bool atEnd;
         {
            var reader = new SequenceReader<byte>(chunked);
            ok = VarNumber.TryRead(ref reader, out readVal);
            atEnd = reader.End;
         }

         await Assert.That(ok).IsTrue();
         await Assert.That(readVal).IsEqualTo(value);
         await Assert.That(atEnd).IsTrue();
      }

      // Overlong 10+ continuation bytes returns false
      {
         byte[] overlong = [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01];
         bool ok;
         ulong val;
         long consumed;
         {
            var reader = new SequenceReader<byte>(CreateChunkedSequence(overlong, chunkSize: 1));
            ok = VarNumber.TryRead(ref reader, out val);
            consumed = reader.Consumed;
         }
         await Assert.That(ok).IsFalse();
         await Assert.That(val).IsEqualTo(0UL);
         await Assert.That(consumed).IsEqualTo(10);
      }

      // Empty & truncated sequences return false
      {
         bool emptyOk;
         {
            var reader = new SequenceReader<byte>(ReadOnlySequence<byte>.Empty);
            emptyOk = VarNumber.TryRead(ref reader, out ulong _);
         }
         await Assert.That(emptyOk).IsFalse();

         byte[] truncated = [0x80, 0x81, 0x82]; // continuation bit set on last byte
         bool truncOk;
         {
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(truncated));
            truncOk = VarNumber.TryRead(ref reader, out ulong _);
         }
         await Assert.That(truncOk).IsFalse();
      }

      // Signed negative values: -1, int.MinValue, long.MinValue
      int[] negativeInts = [-1, int.MinValue];
      foreach (var negInt in negativeInts)
      {
         var expectedLen = VarNumber.GetEncodedLength(negInt);
         var written = VarNumber.Write(buf, negInt);
         await Assert.That(written).IsEqualTo(expectedLen);

         bool ok;
         int readBack;
         {
            var reader = new SequenceReader<byte>(CreateChunkedSequence(buf[..written], chunkSize: 1));
            ok = VarNumber.TryRead(ref reader, out readBack);
         }
         await Assert.That(ok).IsTrue();
         await Assert.That(readBack).IsEqualTo(negInt);
      }

      long[] negativeLongs = [-1L, long.MinValue];
      foreach (var negLong in negativeLongs)
      {
         var expectedLen = VarNumber.GetEncodedLength(negLong);
         var written = VarNumber.Write(buf, negLong);
         await Assert.That(written).IsEqualTo(expectedLen);

         bool ok;
         long readBack;
         {
            var reader = new SequenceReader<byte>(CreateChunkedSequence(buf[..written], chunkSize: 1));
            ok = VarNumber.TryRead(ref reader, out readBack);
         }
         await Assert.That(ok).IsTrue();
         await Assert.That(readBack).IsEqualTo(negLong);
      }
   }

   [Test]
   public async Task ControlPayloads_EdgeCases_Truncation_Utf8_AndMultiSegment()
   {
      // 1) ConnectPacketPayload: 0, ushort.MaxValue, too-small write/read
      foreach (var keepAlive in new ushort[] { 0, ushort.MaxValue })
      {
         var payload = new ConnectPacketPayload { KeepAliveSeconds = keepAlive };
         await Assert.That(payload.GetEncodedLength()).IsEqualTo(2);

         await Assert.That(payload.TryWrite(Span<byte>.Empty, out var w0)).IsFalse();
         await Assert.That(w0).IsEqualTo(0);
         await Assert.That(payload.TryWrite(new byte[1], out var w1)).IsFalse();
         await Assert.That(w1).IsEqualTo(0);

         var buf = new byte[2];
         await Assert.That(payload.TryWrite(buf, out var w2)).IsTrue();
         await Assert.That(w2).IsEqualTo(2);
         if (keepAlive == ushort.MaxValue)
         {
            await Assert.That(buf).IsEquivalentTo(new byte[] { 0xFF, 0xFF });
         }

         bool readOk;
         ConnectPacketPayload? readBack;
         {
            var reader = new SequenceReader<byte>(CreateChunkedSequence(buf, chunkSize: 1));
            readOk = ConnectPacketPayload.TryRead(ref reader, out readBack);
         }
         await Assert.That(readOk).IsTrue();
         await Assert.That(readBack).IsNotNull();
         await Assert.That(readBack!.KeepAliveSeconds).IsEqualTo(keepAlive);
      }

      foreach (var shortBytes in new[] { Array.Empty<byte>(), [0x01] })
      {
         bool ok;
         ConnectPacketPayload? res;
         {
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(shortBytes));
            ok = ConnectPacketPayload.TryRead(ref reader, out res);
         }
         await Assert.That(ok).IsFalse();
         await Assert.That(res).IsNull();
      }

      // 2) DisconnectPacketPayload: null, empty, UTF-8 emoji & CJK, truncation at every offset, multi-segment
      foreach (var reason in new string?[] { null, string.Empty, "切断完了 🔌🚀 中文テスト" })
      {
         var disc = new DisconnectPacketPayload { ReasonCode = 0x8D, ReasonString = reason };
         var encodedLen = disc.GetEncodedLength();
         var tooSmall = new byte[encodedLen - 1];
         await Assert.That(disc.TryWrite(tooSmall, out var smallWritten)).IsFalse();
         await Assert.That(smallWritten).IsEqualTo(0);

         var buf = new byte[encodedLen];
         await Assert.That(disc.TryWrite(buf, out var written)).IsTrue();
         await Assert.That(written).IsEqualTo(encodedLen);

         // Truncation at every offset fails cleanly
         for (var trunc = 0; trunc < buf.Length; trunc++)
         {
            bool truncOk;
            DisconnectPacketPayload? truncRes;
            {
               var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(buf, 0, trunc));
               truncOk = DisconnectPacketPayload.TryRead(ref reader, out truncRes);
            }
            await Assert.That(truncOk).IsFalse();
            await Assert.That(truncRes).IsNull();
         }

         // Multi-segment roundtrip
         bool ok;
         DisconnectPacketPayload? readBack;
         {
            var reader = new SequenceReader<byte>(CreateChunkedSequence(buf, chunkSize: 1));
            ok = DisconnectPacketPayload.TryRead(ref reader, out readBack);
         }
         await Assert.That(ok).IsTrue();
         await Assert.That(readBack).IsNotNull();
         await Assert.That(readBack!.ReasonCode).IsEqualTo((byte)0x8D);
         var expectedStr = string.IsNullOrEmpty(reason) ? null : reason;
         await Assert.That(readBack.ReasonString).IsEqualTo(expectedStr);
      }

      // 3) AuthenticatePacketPayload: null, empty, UTF-8 + binary, truncation at every boundary, multi-segment
      (string? Method, byte[]? Data)[] authCases =
      [
         (null, null),
         (string.Empty, Array.Empty<byte>()),
         ("SCRAM-日本語-🔐", [0x00, 0x01, 0xFE, 0xFF, 0x42])
      ];

      foreach (var (method, data) in authCases)
      {
         var auth = new AuthenticatePacketPayload { AuthMethod = method, AuthData = data };
         var encodedLen = auth.GetEncodedLength();
         var tooSmall = new byte[encodedLen - 1];
         await Assert.That(auth.TryWrite(tooSmall, out var smallWritten)).IsFalse();
         await Assert.That(smallWritten).IsEqualTo(0);

         var buf = new byte[encodedLen];
         await Assert.That(auth.TryWrite(buf, out var written)).IsTrue();
         await Assert.That(written).IsEqualTo(encodedLen);

         for (var trunc = 0; trunc < buf.Length; trunc++)
         {
            bool truncOk;
            AuthenticatePacketPayload? truncRes;
            {
               var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(buf, 0, trunc));
               truncOk = AuthenticatePacketPayload.TryRead(ref reader, out truncRes);
            }
            await Assert.That(truncOk).IsFalse();
            await Assert.That(truncRes).IsNull();
         }

         bool ok;
         AuthenticatePacketPayload? readBack;
         {
            var reader = new SequenceReader<byte>(CreateChunkedSequence(buf, chunkSize: 1));
            ok = AuthenticatePacketPayload.TryRead(ref reader, out readBack);
         }
         await Assert.That(ok).IsTrue();
         await Assert.That(readBack).IsNotNull();
         var expectedMethod = string.IsNullOrEmpty(method) ? null : method;
         await Assert.That(readBack!.AuthMethod).IsEqualTo(expectedMethod);
         if (data is { Length: > 0 })
         {
            await Assert.That(readBack.AuthData).IsEquivalentTo(data);
         }
         else
         {
            await Assert.That(readBack.AuthData).IsNull();
         }
      }
   }

   [Test]
   public async Task BeskarPacket_FrameKinds_CreateMessageOverloads_Flags_TryGetPayloadErrors_AndBackToBackMultiSegment()
   {
      // Frame kinds not covered in BeskarPacketTests
      var authFrame = BeskarPacket.CreateFrame(ResilientFrameKind.Authenticate);
      await Assert.That(authFrame.PacketType).IsEqualTo(BeskarPacketType.Authenticate);
      await Assert.That(authFrame.GetFrameKind()).IsEqualTo(ResilientFrameKind.Authenticate);

      var ackFrame = BeskarPacket.CreateFrame(ResilientFrameKind.ConnectAcknowledged);
      await Assert.That(ackFrame.PacketType).IsEqualTo(BeskarPacketType.ConnectAcknowledged);
      await Assert.That(ackFrame.GetFrameKind()).IsEqualTo(ResilientFrameKind.ConnectAcknowledged);

      var msgFrame = BeskarPacket.CreateFrame(ResilientFrameKind.Message);
      await Assert.That(msgFrame.PacketType).IsEqualTo(BeskarPacketType.Message);
      await Assert.That(msgFrame.GetFrameKind()).IsEqualTo(ResilientFrameKind.Message);

      // Unmapped packet type falls back to Message
      var unmapped = new BeskarPacket { PacketType = (BeskarPacketType)999 };
      await Assert.That(unmapped.GetFrameKind()).IsEqualTo(ResilientFrameKind.Message);

      // CreateMessage overloads + GetPayloadSequence
      var sampleBytes = "MsgOverload"u8.ToArray();
      var m1 = BeskarPacket.CreateMessage(new ReadOnlySequence<byte>(sampleBytes));
      var m2 = BeskarPacket.CreateMessage(new ReadOnlyMemory<byte>(sampleBytes));
      var m3 = BeskarPacket.CreateMessage(sampleBytes);

      foreach (var m in new[] { m1, m2, m3 })
      {
         await Assert.That(m.PacketType).IsEqualTo(BeskarPacketType.Message);
         await Assert.That(m.PayloadLength).IsEqualTo(sampleBytes.Length);
         await Assert.That(m.GetPayloadSequence().ToArray()).IsEquivalentTo(sampleBytes);
      }

      // CreateFrame with ReadOnlyMemory<byte> and byte[]
      var fMem = BeskarPacket.CreateFrame(ResilientFrameKind.Authenticate, new ReadOnlyMemory<byte>(sampleBytes));
      var fArr = BeskarPacket.CreateFrame(ResilientFrameKind.Disconnect, sampleBytes);
      await Assert.That(fMem.PacketType).IsEqualTo(BeskarPacketType.Authenticate);
      await Assert.That(fMem.GetPayloadSequence().ToArray()).IsEquivalentTo(sampleBytes);
      await Assert.That(fArr.PacketType).IsEqualTo(BeskarPacketType.Disconnect);
      await Assert.That(fArr.GetPayloadSequence().ToArray()).IsEquivalentTo(sampleBytes);

      // TryGetPayload on empty, unknown type, and corrupt payloads
      var emptyPkt = BeskarPacket.CreateFrame(ResilientFrameKind.Connect);
      await Assert.That(emptyPkt.TryGetPayload<ConnectPacketPayload>(out var emptyConnect)).IsFalse();
      await Assert.That(emptyConnect).IsNull();

      var unknownTypePkt = BeskarPacket.CreateMessage([0x01, 0x02, 0x03]);
      await Assert.That(unknownTypePkt.TryGetPayload<UnknownCustomPayload>(out var unknownPayload)).IsFalse();
      await Assert.That(unknownPayload).IsNull();

      // Corrupt 1-byte connect payload (requires 2 bytes)
      var corruptConnectPkt = BeskarPacket.CreateFrame(ResilientFrameKind.Connect, [0x01]);
      await Assert.That(corruptConnectPkt.TryGetPayload<ConnectPacketPayload>(out var badConnect)).IsFalse();
      await Assert.That(badConnect).IsNull();

      // Corrupt disconnect payload (reason code + string length 10 with no string bytes)
      var corruptDiscPkt = BeskarPacket.CreateFrame(ResilientFrameKind.Disconnect, [0x80, 0x0A]);
      await Assert.That(corruptDiscPkt.TryGetPayload<DisconnectPacketPayload>(out var badDisc)).IsFalse();
      await Assert.That(badDisc).IsNull();

      // Corrupt auth payload (method length 5 with only 1 byte)
      var corruptAuthPkt = BeskarPacket.CreateFrame(ResilientFrameKind.Authenticate, [0x05, 0x41]);
      await Assert.That(corruptAuthPkt.TryGetPayload<AuthenticatePacketPayload>(out var badAuth)).IsFalse();
      await Assert.That(badAuth).IsNull();

      // Non-zero Flags + 1-byte-chunked multi-segment back-to-back packet stream
      ushort rawFlags1 = 0xA55A;
      ushort rawFlags2 = 0x1357;
      var pkt1 = new BeskarPacket
      {
         Version = 1,
         PacketType = BeskarPacketType.Authenticate,
         Flags = Unsafe.As<ushort, PackedBools16>(ref rawFlags1),
         PayloadLength = 3,
         Payload = new ReadOnlySequence<byte>([0x10, 0x20, 0x30])
      };
      var pkt2 = new BeskarPacket
      {
         Version = 2,
         PacketType = BeskarPacketType.ConnectAcknowledged,
         Flags = Unsafe.As<ushort, PackedBools16>(ref rawFlags2),
         PayloadLength = 0,
         Payload = ReadOnlySequence<byte>.Empty
      };
      var pkt3 = BeskarPacket.CreateMessage("BackToBackMultiSegment"u8.ToArray());

      var streamWriter = new ArrayBufferWriter<byte>();
      pkt1.WriteTo(streamWriter);
      pkt2.WriteTo(streamWriter);
      pkt3.WriteTo(streamWriter);

      var chunkedStream = CreateChunkedSequence(streamWriter.WrittenSpan.ToArray(), chunkSize: 1);
      var parsed = new List<BeskarPacket>();
      bool finishedAtEnd;
      {
         var reader = new SequenceReader<byte>(chunkedStream);
         while (BeskarPacket.TryRead(ref reader, out var next))
         {
            parsed.Add(next);
         }
         finishedAtEnd = reader.End;
      }

      await Assert.That(finishedAtEnd).IsTrue();
      await Assert.That(parsed.Count).IsEqualTo(3);

      var p1Flags = parsed[0].Flags;
      await Assert.That(parsed[0].Version).IsEqualTo((byte)1);
      await Assert.That(parsed[0].PacketType).IsEqualTo(BeskarPacketType.Authenticate);
      await Assert.That(Unsafe.As<PackedBools16, ushort>(ref p1Flags)).IsEqualTo((ushort)0xA55A);
      await Assert.That(parsed[0].Payload.ToArray()).IsEquivalentTo(new byte[] { 0x10, 0x20, 0x30 });

      var p2Flags = parsed[1].Flags;
      await Assert.That(parsed[1].Version).IsEqualTo((byte)2);
      await Assert.That(parsed[1].PacketType).IsEqualTo(BeskarPacketType.ConnectAcknowledged);
      await Assert.That(Unsafe.As<PackedBools16, ushort>(ref p2Flags)).IsEqualTo((ushort)0x1357);
      await Assert.That(parsed[1].Payload.IsEmpty).IsTrue();

      await Assert.That(parsed[2].PacketType).IsEqualTo(BeskarPacketType.Message);
      await Assert.That(Encoding.UTF8.GetString(parsed[2].Payload.ToArray())).IsEqualTo("BackToBackMultiSegment");
   }
}
