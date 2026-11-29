using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Text;
using Beskar.Memory.Results;
using Beskar.Networking.Abstractions.Enums;
using Beskar.Networking.Abstractions.Errors;
using Beskar.Networking.Abstractions.Interfaces;
using Beskar.Networking.Abstractions.Models;
using Beskar.Networking.Raft.Internal;
using Beskar.Networking.Raft.Protocol.Codec;
using Beskar.Networking.Raft.Protocol.Enums;
using Beskar.Networking.Raft.Protocol.Messages;
using Beskar.Networking.Raft.Protocol.Models;
using Beskar.Networking.Raft.Storage;
using Beskar.Networking.Raft.Transport;
using Beskar.Networking.Transports.Memory;

namespace Beskar.Networking.Raft.Tests;

[NotInParallel]
public sealed class RaftCodecStorageTransportAndPeerTrackerEdgeTests
{
   #region RaftProtocolCodec

   [Test]
   public async Task Codec_OversizedIdsOver65535Utf8Bytes_ThrowArgumentOutOfRangeException()
   {
      var asciiOverLimit = new string('a', ushort.MaxValue + 1);
      // 22,000 3-byte UTF-8 chars ('\u2603' snowman) = 66,000 UTF-8 bytes (> 65535) even though char Length < 65535.
      var multiByteUtf8OverLimit = new string('\u2603', 22_000);

      var writer = new ArrayBufferWriter<byte>();

      await Assert.That(() => RaftProtocolCodec.WriteRequestVote(writer, new RequestVoteRequest
      {
         Term = 1,
         CandidateId = asciiOverLimit
      })).Throws<ArgumentOutOfRangeException>();

      await Assert.That(() => RaftProtocolCodec.WriteRequestVote(writer, new RequestVoteRequest
      {
         Term = 1,
         CandidateId = multiByteUtf8OverLimit
      })).Throws<ArgumentOutOfRangeException>();

      await Assert.That(() => RaftProtocolCodec.WriteAppendEntries(writer, new AppendEntriesRequest
      {
         Term = 1,
         LeaderId = asciiOverLimit,
         Entries = []
      })).Throws<ArgumentOutOfRangeException>();

      await Assert.That(() => RaftProtocolCodec.WriteInstallSnapshot(writer, new InstallSnapshotRequest
      {
         Term = 1,
         LeaderId = multiByteUtf8OverLimit,
         LastIncludedIndex = 1,
         LastIncludedTerm = 1,
         Data = ReadOnlyMemory<byte>.Empty
      })).Throws<ArgumentOutOfRangeException>();
   }

   [Test]
   public async Task TryReadFrame_RejectsAndSkipsCorruptHeadersAndLengths_ThenReadsSubsequentValidFrame()
   {
      // 1. Invalid version != 0x01
      {
         var writer = new ArrayBufferWriter<byte>();
         var hdr = writer.GetSpan(12);
         hdr[0] = RaftProtocolCodec.MagicByte1;
         hdr[1] = RaftProtocolCodec.MagicByte2;
         hdr[2] = 0x02; // Invalid version
         hdr[3] = (byte)RaftMessageType.RequestVoteResponse;
         BinaryPrimitives.WriteInt32LittleEndian(hdr.Slice(4, 4), 4);
         writer.Advance(12);
         RaftProtocolCodec.WriteRequestVoteResponse(writer, new RequestVoteResponse { Term = 101, VoteGranted = true });

         var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
         var ok = RaftProtocolCodec.TryReadFrame(ref reader, out var type, out var payload);
         await Assert.That(ok).IsTrue();
         await Assert.That(type).IsEqualTo(RaftMessageType.RequestVoteResponse);
         await Assert.That(((RequestVoteResponse)payload!).Term).IsEqualTo(101UL);
      }

      // 2. Negative payloadLength
      {
         var writer = new ArrayBufferWriter<byte>();
         var hdr = writer.GetSpan(8);
         hdr[0] = RaftProtocolCodec.MagicByte1;
         hdr[1] = RaftProtocolCodec.MagicByte2;
         hdr[2] = RaftProtocolCodec.CurrentVersion;
         hdr[3] = (byte)RaftMessageType.RequestVoteResponse;
         BinaryPrimitives.WriteInt32LittleEndian(hdr.Slice(4, 4), -1);
         writer.Advance(8);
         RaftProtocolCodec.WriteRequestVoteResponse(writer, new RequestVoteResponse { Term = 102, VoteGranted = false });

         var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
         var ok = RaftProtocolCodec.TryReadFrame(ref reader, out var type, out var payload);
         await Assert.That(ok).IsTrue();
         await Assert.That(type).IsEqualTo(RaftMessageType.RequestVoteResponse);
         await Assert.That(((RequestVoteResponse)payload!).Term).IsEqualTo(102UL);
      }

      // 3. payloadLength > MaxPayloadLength
      {
         var writer = new ArrayBufferWriter<byte>();
         var hdr = writer.GetSpan(8);
         hdr[0] = RaftProtocolCodec.MagicByte1;
         hdr[1] = RaftProtocolCodec.MagicByte2;
         hdr[2] = RaftProtocolCodec.CurrentVersion;
         hdr[3] = (byte)RaftMessageType.RequestVoteResponse;
         BinaryPrimitives.WriteInt32LittleEndian(hdr.Slice(4, 4), RaftProtocolCodec.MaxPayloadLength + 1);
         writer.Advance(8);
         RaftProtocolCodec.WriteRequestVoteResponse(writer, new RequestVoteResponse { Term = 103, VoteGranted = true });

         var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
         var ok = RaftProtocolCodec.TryReadFrame(ref reader, out var type, out var payload);
         await Assert.That(ok).IsTrue();
         await Assert.That(type).IsEqualTo(RaftMessageType.RequestVoteResponse);
         await Assert.That(((RequestVoteResponse)payload!).Term).IsEqualTo(103UL);
      }

      // 4. AppendEntries with negative entriesCount
      {
         var writer = new ArrayBufferWriter<byte>();
         var span = writer.GetSpan(8 + 38);
         span[0] = RaftProtocolCodec.MagicByte1;
         span[1] = RaftProtocolCodec.MagicByte2;
         span[2] = RaftProtocolCodec.CurrentVersion;
         span[3] = (byte)RaftMessageType.AppendEntries;
         BinaryPrimitives.WriteInt32LittleEndian(span.Slice(4, 4), 38);
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(8, 8), 1);
         BinaryPrimitives.WriteUInt16LittleEndian(span.Slice(16, 2), 0);
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(18, 8), 0);
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(26, 8), 0);
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(34, 8), 0);
         BinaryPrimitives.WriteInt32LittleEndian(span.Slice(42, 4), -1); // Negative entriesCount
         writer.Advance(8 + 38);
         RaftProtocolCodec.WriteRequestVoteResponse(writer, new RequestVoteResponse { Term = 104, VoteGranted = true });

         var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
         var ok = RaftProtocolCodec.TryReadFrame(ref reader, out var type, out var payload);
         await Assert.That(ok).IsTrue();
         await Assert.That(type).IsEqualTo(RaftMessageType.RequestVoteResponse);
         await Assert.That(((RequestVoteResponse)payload!).Term).IsEqualTo(104UL);
      }

      // 5. AppendEntries with negative entry.Data.Length and oversized entry.Data.Length
      foreach (var badDataLen in new[] { -5, 500 })
      {
         var writer = new ArrayBufferWriter<byte>();
         const int payloadLen = 38 + 21;
         var span = writer.GetSpan(8 + payloadLen);
         span[0] = RaftProtocolCodec.MagicByte1;
         span[1] = RaftProtocolCodec.MagicByte2;
         span[2] = RaftProtocolCodec.CurrentVersion;
         span[3] = (byte)RaftMessageType.AppendEntries;
         BinaryPrimitives.WriteInt32LittleEndian(span.Slice(4, 4), payloadLen);
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(8, 8), 1);
         BinaryPrimitives.WriteUInt16LittleEndian(span.Slice(16, 2), 0);
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(18, 8), 0);
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(26, 8), 0);
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(34, 8), 0);
         BinaryPrimitives.WriteInt32LittleEndian(span.Slice(42, 4), 1); // 1 entry
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(46, 8), 1); // Entry term
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(54, 8), 1); // Entry index
         span[62] = 0; // Flags
         BinaryPrimitives.WriteInt32LittleEndian(span.Slice(63, 4), badDataLen);
         writer.Advance(8 + payloadLen);
         RaftProtocolCodec.WriteRequestVoteResponse(writer, new RequestVoteResponse { Term = 105, VoteGranted = true });

         var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
         var ok = RaftProtocolCodec.TryReadFrame(ref reader, out var type, out var payload);
         await Assert.That(ok).IsTrue();
         await Assert.That(type).IsEqualTo(RaftMessageType.RequestVoteResponse);
         await Assert.That(((RequestVoteResponse)payload!).Term).IsEqualTo(105UL);
      }

      // 6. InstallSnapshot with negative dataLength and oversized dataLength
      foreach (var badSnapLen in new[] { -1, 1024 })
      {
         var writer = new ArrayBufferWriter<byte>();
         const int payloadLen = 30;
         var span = writer.GetSpan(8 + payloadLen);
         span[0] = RaftProtocolCodec.MagicByte1;
         span[1] = RaftProtocolCodec.MagicByte2;
         span[2] = RaftProtocolCodec.CurrentVersion;
         span[3] = (byte)RaftMessageType.InstallSnapshot;
         BinaryPrimitives.WriteInt32LittleEndian(span.Slice(4, 4), payloadLen);
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(8, 8), 2); // Term
         BinaryPrimitives.WriteUInt16LittleEndian(span.Slice(16, 2), 0); // LeaderIdLen = 0
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(18, 8), 10); // LastIncludedIndex
         BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(26, 8), 2); // LastIncludedTerm
         BinaryPrimitives.WriteInt32LittleEndian(span.Slice(34, 4), badSnapLen);
         writer.Advance(8 + payloadLen);
         RaftProtocolCodec.WriteRequestVoteResponse(writer, new RequestVoteResponse { Term = 106, VoteGranted = true });

         var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
         var ok = RaftProtocolCodec.TryReadFrame(ref reader, out var type, out var payload);
         await Assert.That(ok).IsTrue();
         await Assert.That(type).IsEqualTo(RaftMessageType.RequestVoteResponse);
         await Assert.That(((RequestVoteResponse)payload!).Term).IsEqualTo(106UL);
      }
   }

   [Test]
   public async Task TryReadFrame_MultiSegmentSequenceSplitAcrossHeaderIdAndPayloads_DecodesAccurately()
   {
      var rvWriter = new ArrayBufferWriter<byte>();
      RaftProtocolCodec.WriteRequestVote(rvWriter, new RequestVoteRequest
      {
         Term = 7,
         CandidateId = "candidate-split-id-0123456789",
         LastLogIndex = 42,
         LastLogTerm = 6,
         IsPreVote = true
      });

      // Split mid-header (byte 3), mid-ID string (byte 25), and near end (byte 52).
      var rvSeq = CreateSplitSequence(rvWriter.WrittenSpan.ToArray(), [3, 12, 25, 44, 52]);
      var rvReader = new SequenceReader<byte>(rvSeq);
      await Assert.That(RaftProtocolCodec.TryReadFrame(ref rvReader, out var rvType, out var rvPayload)).IsTrue();
      await Assert.That(rvType).IsEqualTo(RaftMessageType.RequestVote);
      var rv = (RequestVoteRequest)rvPayload!;
      await Assert.That(rv.Term).IsEqualTo(7UL);
      await Assert.That(rv.CandidateId).IsEqualTo("candidate-split-id-0123456789");
      await Assert.That(rv.LastLogIndex).IsEqualTo(42UL);
      await Assert.That(rv.LastLogTerm).IsEqualTo(6UL);
      await Assert.That(rv.IsPreVote).IsTrue();

      var aeWriter = new ArrayBufferWriter<byte>();
      RaftProtocolCodec.WriteAppendEntries(aeWriter, new AppendEntriesRequest
      {
         Term = 9,
         LeaderId = "leader-split-id",
         PrevLogIndex = 10,
         PrevLogTerm = 8,
         LeaderCommitIndex = 12,
         Entries =
         [
            new RaftLogEntry(9, 11, "PAYLOAD_ENTRY_ELEVEN_SPLIT"u8.ToArray(), IsNoOp: false),
            new RaftLogEntry(9, 12, ReadOnlyMemory<byte>.Empty, IsNoOp: true)
         ]
      });

      // Split mid-header (byte 2), mid-leaderId (byte 22), mid-entry-header (byte 65), mid-entry-payload (byte 85).
      var aeSeq = CreateSplitSequence(aeWriter.WrittenSpan.ToArray(), [2, 6, 22, 48, 65, 85, 100]);
      var aeReader = new SequenceReader<byte>(aeSeq);
      await Assert.That(RaftProtocolCodec.TryReadFrame(ref aeReader, out var aeType, out var aePayload)).IsTrue();
      await Assert.That(aeType).IsEqualTo(RaftMessageType.AppendEntries);
      var ae = (AppendEntriesRequest)aePayload!;
      await Assert.That(ae.LeaderId).IsEqualTo("leader-split-id");
      await Assert.That(ae.Entries.Count).IsEqualTo(2);
      await Assert.That(Encoding.UTF8.GetString(ae.Entries[0].Data.Span)).IsEqualTo("PAYLOAD_ENTRY_ELEVEN_SPLIT");
      await Assert.That(ae.Entries[0].IsNoOp).IsFalse();
      await Assert.That(ae.Entries[1].IsNoOp).IsTrue();

      var snapData = Enumerable.Range(0, 128).Select(i => (byte)(i & 0xFF)).ToArray();
      var snapWriter = new ArrayBufferWriter<byte>();
      RaftProtocolCodec.WriteInstallSnapshot(snapWriter, new InstallSnapshotRequest
      {
         Term = 15,
         LeaderId = "snapshot-leader-split",
         LastIncludedIndex = 500,
         LastIncludedTerm = 14,
         Data = snapData
      });

      // Split mid-header (byte 4), mid-leaderId (byte 26), and multiple times inside snapshot payload.
      var snapSeq = CreateSplitSequence(snapWriter.WrittenSpan.ToArray(), [4, 15, 26, 55, 90, 130, 165]);
      var snapReader = new SequenceReader<byte>(snapSeq);
      await Assert.That(RaftProtocolCodec.TryReadFrame(ref snapReader, out var snapType, out var snapPayload)).IsTrue();
      await Assert.That(snapType).IsEqualTo(RaftMessageType.InstallSnapshot);
      var snap = (InstallSnapshotRequest)snapPayload!;
      await Assert.That(snap.Term).IsEqualTo(15UL);
      await Assert.That(snap.LeaderId).IsEqualTo("snapshot-leader-split");
      await Assert.That(snap.LastIncludedIndex).IsEqualTo(500UL);
      await Assert.That(snap.LastIncludedTerm).IsEqualTo(14UL);
      await Assert.That(snap.Data.Span.SequenceEqual(snapData)).IsTrue();
   }

   [Test]
   public async Task Codec_MixedNoOpBatchAndInstallSnapshotOver32KBLeaderIdWithEmptyData_RoundtripAccurately()
   {
      var aeWriter = new ArrayBufferWriter<byte>();
      RaftProtocolCodec.WriteAppendEntries(aeWriter, new AppendEntriesRequest
      {
         Term = 4,
         LeaderId = "leader-mixed",
         PrevLogIndex = 0,
         PrevLogTerm = 0,
         LeaderCommitIndex = 3,
         Entries =
         [
            new RaftLogEntry(4, 1, "CMD_1"u8.ToArray(), IsNoOp: false),
            new RaftLogEntry(4, 2, ReadOnlyMemory<byte>.Empty, IsNoOp: true),
            new RaftLogEntry(4, 3, "CMD_3"u8.ToArray(), IsNoOp: false),
            new RaftLogEntry(4, 4, "NOOP_WITH_BYTES"u8.ToArray(), IsNoOp: true)
         ]
      });

      var aeReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(aeWriter.WrittenMemory));
      await Assert.That(RaftProtocolCodec.TryReadFrame(ref aeReader, out var aeType, out var aeObj)).IsTrue();
      await Assert.That(aeType).IsEqualTo(RaftMessageType.AppendEntries);
      var ae = (AppendEntriesRequest)aeObj!;
      await Assert.That(ae.Entries.Count).IsEqualTo(4);
      await Assert.That(ae.Entries[0].IsNoOp).IsFalse();
      await Assert.That(Encoding.UTF8.GetString(ae.Entries[0].Data.Span)).IsEqualTo("CMD_1");
      await Assert.That(ae.Entries[1].IsNoOp).IsTrue();
      await Assert.That(ae.Entries[1].Data.Length).IsEqualTo(0);
      await Assert.That(ae.Entries[2].IsNoOp).IsFalse();
      await Assert.That(Encoding.UTF8.GetString(ae.Entries[2].Data.Span)).IsEqualTo("CMD_3");
      await Assert.That(ae.Entries[3].IsNoOp).IsTrue();
      await Assert.That(Encoding.UTF8.GetString(ae.Entries[3].Data.Span)).IsEqualTo("NOOP_WITH_BYTES");

      // InstallSnapshot with >32KB LeaderId (ushort boundary > short.MaxValue) & empty Data.
      var largeLeaderId = new string('L', 40_000);
      var snapWriter = new ArrayBufferWriter<byte>();
      RaftProtocolCodec.WriteInstallSnapshot(snapWriter, new InstallSnapshotRequest
      {
         Term = 11,
         LeaderId = largeLeaderId,
         LastIncludedIndex = 77,
         LastIncludedTerm = 10,
         Data = ReadOnlyMemory<byte>.Empty
      });

      var snapReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(snapWriter.WrittenMemory));
      await Assert.That(RaftProtocolCodec.TryReadFrame(ref snapReader, out var snapType, out var snapObj)).IsTrue();
      await Assert.That(snapType).IsEqualTo(RaftMessageType.InstallSnapshot);
      var snap = (InstallSnapshotRequest)snapObj!;
      await Assert.That(snap.Term).IsEqualTo(11UL);
      await Assert.That(snap.LeaderId).IsEqualTo(largeLeaderId);
      await Assert.That(snap.LastIncludedIndex).IsEqualTo(77UL);
      await Assert.That(snap.LastIncludedTerm).IsEqualTo(10UL);
      await Assert.That(snap.Data.Length).IsEqualTo(0);
   }

   #endregion

   #region RaftNetworkTransport

   [Test]
   [Timeout(8000)]
   public async Task Transport_RealUnrelatedFrameFiltering_SkipsAppendEntriesResponseAndReturnsRequestVoteResponse(
      CancellationToken ct)
   {
      var memoryOptions = new MemoryTransportOptions();
      var dummyListener = new MemoryNetworkListener(new MemoryEndPoint($"filter-l-{Guid.NewGuid():N}"), memoryOptions);
      var peerEp = new MemoryEndPoint($"filter-p-{Guid.NewGuid():N}");

      var c2s = new Pipe();
      var s2c = new Pipe();
      var session = new MemoryNetworkSession(peerEp, peerEp, new DuplexPipeAdapter(s2c.Reader, c2s.Writer));
      var peerClient = new CustomPipeClient(session);

      await using var transport = new RaftNetworkTransport(
         dummyListener,
         [new RaftPeerEndpoint("peer-1", peerEp, () => peerClient)],
         TimeSpan.FromSeconds(2));

      using var responderCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
      var responderTask = Task.Run(async () =>
      {
         try
         {
            // RPC 1: Wait for RequestVoteRequest, then write unrelated AppendEntriesResponse + expected RequestVoteResponse in same flush.
            await ReadSingleFrameAsync(c2s.Reader, responderCts.Token);

            var buf1 = new ArrayBufferWriter<byte>();
            RaftProtocolCodec.WriteAppendEntriesResponse(buf1, new AppendEntriesResponse { Term = 999, Success = false, MatchIndex = 0 });
            RaftProtocolCodec.WriteRequestVoteResponse(buf1, new RequestVoteResponse { Term = 42, VoteGranted = true });
            await WriteAndFlushAsync(s2c.Writer, buf1.WrittenMemory, responderCts.Token);

            // RPC 2: Wait for RequestVoteRequest, send unrelated frame in flush 1, then expected frame in flush 2.
            await ReadSingleFrameAsync(c2s.Reader, responderCts.Token);

            var unrelatedBuf = new ArrayBufferWriter<byte>();
            RaftProtocolCodec.WriteInstallSnapshotResponse(unrelatedBuf, new InstallSnapshotResponse { Term = 1, Success = false });
            await WriteAndFlushAsync(s2c.Writer, unrelatedBuf.WrittenMemory, responderCts.Token);

            await Task.Delay(20, responderCts.Token);

            var expectedBuf = new ArrayBufferWriter<byte>();
            RaftProtocolCodec.WriteRequestVoteResponse(expectedBuf, new RequestVoteResponse { Term = 43, VoteGranted = false });
            await WriteAndFlushAsync(s2c.Writer, expectedBuf.WrittenMemory, responderCts.Token);
         }
         catch (OperationCanceledException)
         {
         }
      }, ct);

      var resp1 = await transport.RequestVoteAsync("peer-1", new RequestVoteRequest { Term = 42, CandidateId = "c1" }, ct);
      await Assert.That(resp1).IsNotNull();
      await Assert.That(resp1!.Term).IsEqualTo(42UL);
      await Assert.That(resp1.VoteGranted).IsTrue();

      var resp2 = await transport.RequestVoteAsync("peer-1", new RequestVoteRequest { Term = 43, CandidateId = "c1" }, ct);
      await Assert.That(resp2).IsNotNull();
      await Assert.That(resp2!.Term).IsEqualTo(43UL);
      await Assert.That(resp2.VoteGranted).IsFalse();

      await responderCts.CancelAsync();
      await responderTask;
   }

   [Test]
   [Timeout(5000)]
   public async Task Transport_UnknownPeerId_ReturnsNullForAllRpcTypes(CancellationToken ct)
   {
      var memoryOptions = new MemoryTransportOptions();
      var listener = new MemoryNetworkListener(new MemoryEndPoint($"unknown-peer-{Guid.NewGuid():N}"), memoryOptions);
      await using var transport = new RaftNetworkTransport(listener, []);

      var rv = await transport.RequestVoteAsync("missing-peer", new RequestVoteRequest { Term = 1, CandidateId = "n1" }, ct);
      var ae = await transport.AppendEntriesAsync("missing-peer", new AppendEntriesRequest { Term = 1, LeaderId = "n1", Entries = [] }, ct);
      var snap = await transport.InstallSnapshotAsync("missing-peer", new InstallSnapshotRequest { Term = 1, LeaderId = "n1", Data = ReadOnlyMemory<byte>.Empty }, ct);

      await Assert.That(rv).IsNull();
      await Assert.That(ae).IsNull();
      await Assert.That(snap).IsNull();
   }

   [Test]
   [Timeout(8000)]
   public async Task Transport_RpcTimeoutAgainstUnresponsivePeer_ReturnsNullPromptlyAndResetsConnection(
      CancellationToken ct)
   {
      var memoryOptions = new MemoryTransportOptions();
      var dummyListener = new MemoryNetworkListener(new MemoryEndPoint($"timeout-l-{Guid.NewGuid():N}"), memoryOptions);
      var peerEp = new MemoryEndPoint($"timeout-p-{Guid.NewGuid():N}");

      var connectionAttempts = 0;
      var responderTasks = new List<Task>();
      using var responderCts = CancellationTokenSource.CreateLinkedTokenSource(ct);

      await using var transport = new RaftNetworkTransport(
         dummyListener,
         [
            new RaftPeerEndpoint("peer-1", peerEp, () =>
            {
               var attempt = Interlocked.Increment(ref connectionAttempts);
               var c2s = new Pipe();
               var s2c = new Pipe();
               var session = new MemoryNetworkSession(peerEp, peerEp, new DuplexPipeAdapter(s2c.Reader, c2s.Writer));

               responderTasks.Add(Task.Run(async () =>
               {
                  try
                  {
                     await ReadSingleFrameAsync(c2s.Reader, responderCts.Token);
                     if (attempt == 1)
                     {
                        // Intentionally unresponsive on first connection until timeout cancels caller.
                        await Task.Delay(Timeout.Infinite, responderCts.Token);
                     }

                     var buf = new ArrayBufferWriter<byte>();
                     RaftProtocolCodec.WriteRequestVoteResponse(buf, new RequestVoteResponse { Term = 8, VoteGranted = true });
                     await WriteAndFlushAsync(s2c.Writer, buf.WrittenMemory, responderCts.Token);
                  }
                  catch (OperationCanceledException)
                  {
                  }
               }, ct));

               return new CustomPipeClient(session);
            })
         ],
         rpcTimeout: TimeSpan.FromMilliseconds(100));

      var sw = Stopwatch.StartNew();
      var timedOutResp = await transport.RequestVoteAsync("peer-1", new RequestVoteRequest { Term = 8, CandidateId = "c1" }, ct);
      sw.Stop();

      await Assert.That(timedOutResp).IsNull();
      await Assert.That(sw.Elapsed).IsLessThan(TimeSpan.FromSeconds(2));

      // Subsequent RPC must reconnect on a fresh connection and succeed.
      var recoveredResp = await transport.RequestVoteAsync("peer-1", new RequestVoteRequest { Term = 8, CandidateId = "c1" }, ct);
      await Assert.That(recoveredResp).IsNotNull();
      await Assert.That(recoveredResp!.Term).IsEqualTo(8UL);
      await Assert.That(recoveredResp.VoteGranted).IsTrue();
      await Assert.That(connectionAttempts).IsEqualTo(2);

      await responderCts.CancelAsync();
      await Task.WhenAll(responderTasks);
   }

   [Test]
   [Timeout(8000)]
   public async Task Transport_LifecycleGuards_BindFailureDoubleStartDisposedStartAndRpcsAfterStopDispose(
      CancellationToken ct)
   {
      // 1. BindAsync failure throws InvalidOperationException.
      {
         var failingListener = new BindFailingListener();
         await using var failTransport = new RaftNetworkTransport(failingListener, []);
         await Assert.That(async () => await failTransport.StartAsync(_ =>
            ValueTask.FromResult(RaftRpcResponse.FromRequestVote(new RequestVoteResponse())), ct))
            .Throws<InvalidOperationException>();
      }

      // 2. Double StartAsync is idempotent (BindAsync called once); RPCs after StopAsync/DisposeAsync return null; StartAsync after DisposeAsync throws ObjectDisposedException.
      var memoryOptions = new MemoryTransportOptions();
      var serverEp = new MemoryEndPoint($"life-server-{Guid.NewGuid():N}");
      var clientEp = new MemoryEndPoint($"life-client-{Guid.NewGuid():N}");

      await using var serverTransport = new RaftNetworkTransport(new MemoryNetworkListener(serverEp, memoryOptions), []);
      await serverTransport.StartAsync(_ =>
         ValueTask.FromResult(RaftRpcResponse.FromRequestVote(new RequestVoteResponse { Term = 5, VoteGranted = true })), ct);

      var bindCountingListener = new BindCountingListener(new MemoryNetworkListener(clientEp, memoryOptions));
      var clientTransport = new RaftNetworkTransport(
         bindCountingListener,
         [new RaftPeerEndpoint("server", serverEp, () => new MemoryNetworkClient(memoryOptions))]);

      await clientTransport.StartAsync(_ =>
         ValueTask.FromResult(RaftRpcResponse.FromRequestVote(new RequestVoteResponse())), ct);
      await clientTransport.StartAsync(_ =>
         ValueTask.FromResult(RaftRpcResponse.FromRequestVote(new RequestVoteResponse())), ct);

      await Assert.That(bindCountingListener.BindCount).IsEqualTo(1);

      var okResp = await clientTransport.RequestVoteAsync("server", new RequestVoteRequest { Term = 5, CandidateId = "c" }, ct);
      await Assert.That(okResp).IsNotNull();

      await clientTransport.StopAsync(ct);

      // RPCs after StopAsync must return null.
      await Assert.That(await clientTransport.RequestVoteAsync("server", new RequestVoteRequest { Term = 5, CandidateId = "c" }, ct)).IsNull();
      await Assert.That(await clientTransport.AppendEntriesAsync("server", new AppendEntriesRequest { Term = 5, LeaderId = "c", Entries = [] }, ct)).IsNull();
      await Assert.That(await clientTransport.InstallSnapshotAsync("server", new InstallSnapshotRequest { Term = 5, LeaderId = "c", Data = ReadOnlyMemory<byte>.Empty }, ct)).IsNull();

      await clientTransport.DisposeAsync();

      // RPCs after DisposeAsync must return null, and StartAsync throws ObjectDisposedException.
      await Assert.That(await clientTransport.RequestVoteAsync("server", new RequestVoteRequest { Term = 5, CandidateId = "c" }, ct)).IsNull();
      await Assert.That(async () => await clientTransport.StartAsync(_ =>
         ValueTask.FromResult(RaftRpcResponse.FromRequestVote(new RequestVoteResponse())), ct))
         .Throws<ObjectDisposedException>();
   }

   [Test]
   [Timeout(8000)]
   public async Task Transport_EndToEndInstallSnapshotAndPooledWriteReadFailureRetryReconnect(CancellationToken ct)
   {
      // Part 1: End-to-end InstallSnapshotAsync roundtrip over MemoryTransport.
      {
         var memoryOptions = new MemoryTransportOptions();
         var serverEp = new MemoryEndPoint($"snap-srv-{Guid.NewGuid():N}");
         var clientEp = new MemoryEndPoint($"snap-cli-{Guid.NewGuid():N}");

         InstallSnapshotRequest? received = null;
         await using var server = new RaftNetworkTransport(new MemoryNetworkListener(serverEp, memoryOptions), []);
         await using var client = new RaftNetworkTransport(
            new MemoryNetworkListener(clientEp, memoryOptions),
            [new RaftPeerEndpoint("server", serverEp, () => new MemoryNetworkClient(memoryOptions))]);

         await server.StartAsync(req =>
         {
            received = req.AsInstallSnapshot();
            return ValueTask.FromResult(RaftRpcResponse.FromInstallSnapshot(
               new InstallSnapshotResponse { Term = received.Term, Success = true }));
         }, ct);

         var snapshotBytes = Encoding.UTF8.GetBytes("FULL_STATE_MACHINE_SNAPSHOT_DATA");
         var resp = await client.InstallSnapshotAsync("server", new InstallSnapshotRequest
         {
            Term = 19,
            LeaderId = "leader-snap",
            LastIncludedIndex = 250,
            LastIncludedTerm = 18,
            Data = snapshotBytes
         }, ct);

         await Assert.That(resp).IsNotNull();
         await Assert.That(resp!.Term).IsEqualTo(19UL);
         await Assert.That(resp.Success).IsTrue();
         await Assert.That(received).IsNotNull();
         await Assert.That(received!.LeaderId).IsEqualTo("leader-snap");
         await Assert.That(received.LastIncludedIndex).IsEqualTo(250UL);
         await Assert.That(received.LastIncludedTerm).IsEqualTo(18UL);
         await Assert.That(received.Data.Span.SequenceEqual(snapshotBytes)).IsTrue();
      }

      // Part 2: Pooled-stream write failure AND read failure each trigger automatic 1-retry reconnect.
      foreach (var failOnWrite in new[] { true, false })
      {
         var memoryOptions = new MemoryTransportOptions();
         var dummyListener = new MemoryNetworkListener(new MemoryEndPoint($"retry-l-{Guid.NewGuid():N}"), memoryOptions);
         var peerEp = new MemoryEndPoint($"retry-p-{Guid.NewGuid():N}");

         var connectionCount = 0;
         var responderTasks = new List<Task>();
         using var responderCts = CancellationTokenSource.CreateLinkedTokenSource(ct);

         await using var transport = new RaftNetworkTransport(
            dummyListener,
            [
               new RaftPeerEndpoint("peer-1", peerEp, () =>
               {
                  var connIndex = Interlocked.Increment(ref connectionCount);
                  var c2s = new Pipe();
                  var s2c = new Pipe();

                  PipeReader clientInput = !failOnWrite && connIndex == 1
                     ? new ThrowOnNthReadPipeReader(s2c.Reader, throwOnCall: 2)
                     : s2c.Reader;
                  PipeWriter clientOutput = failOnWrite && connIndex == 1
                     ? new ThrowOnNthFlushPipeWriter(c2s.Writer, throwOnCall: 2)
                     : c2s.Writer;

                  var session = new MemoryNetworkSession(peerEp, peerEp, new DuplexPipeAdapter(clientInput, clientOutput));

                  responderTasks.Add(Task.Run(async () =>
                  {
                     try
                     {
                        while (!responderCts.IsCancellationRequested)
                        {
                           var (msgType, completed) = await ReadSingleFrameWithStatusAsync(c2s.Reader, responderCts.Token);
                           if (completed)
                           {
                              break;
                           }

                           var outBuf = new ArrayBufferWriter<byte>();
                           if (msgType == RaftMessageType.RequestVote)
                           {
                              RaftProtocolCodec.WriteRequestVoteResponse(outBuf, new RequestVoteResponse { Term = 6, VoteGranted = true });
                           }
                           else
                           {
                              RaftProtocolCodec.WriteAppendEntriesResponse(outBuf, new AppendEntriesResponse { Term = 6, Success = true, MatchIndex = 5 });
                           }

                           await WriteAndFlushAsync(s2c.Writer, outBuf.WrittenMemory, responderCts.Token);
                        }
                     }
                     catch (OperationCanceledException)
                     {
                     }
                  }, ct));

                  return new CustomPipeClient(session);
               })
            ]);

         // RPC 1 establishes pooled stream on connection 1.
         var rv = await transport.RequestVoteAsync("peer-1", new RequestVoteRequest { Term = 6, CandidateId = "n1" }, ct);
         await Assert.That(rv).IsNotNull();
         await Assert.That(rv!.VoteGranted).IsTrue();
         await Assert.That(connectionCount).IsEqualTo(1);

         // RPC 2 hits injected IOException on pooled connection 1, resets, reconnects on connection 2, and succeeds.
         var ae = await transport.AppendEntriesAsync("peer-1", new AppendEntriesRequest { Term = 6, LeaderId = "n1", Entries = [] }, ct);
         await Assert.That(ae).IsNotNull();
         await Assert.That(ae!.Success).IsTrue();
         await Assert.That(ae.MatchIndex).IsEqualTo(5UL);
         await Assert.That(connectionCount).IsEqualTo(2);

         await responderCts.CancelAsync();
         await Task.WhenAll(responderTasks);
      }
   }

   #endregion

   #region FileRaftLogStorage & InMemoryRaftLogStorage

   [Test]
   [Timeout(8000)]
   public async Task FileStorage_VotedForOver65535Bytes_PersistsAndReloadsUsingExtendedLengthFormat(CancellationToken ct)
   {
      var dir = Path.Combine(Path.GetTempPath(), $"raft_ext_vote_{Guid.NewGuid():N}");
      var hugeCandidateId = new string('V', 70_000); // > ushort.MaxValue (65535)

      try
      {
         await using (var s1 = new FileRaftLogStorage(dir))
         {
            await s1.SetTermAndVoteAsync(14, hugeCandidateId, ct);
            await Assert.That(await s1.GetCurrentTermAsync(ct)).IsEqualTo(14UL);
            await Assert.That(await s1.GetVotedForAsync(ct)).IsEqualTo(hugeCandidateId);
         }

         await using (var s2 = new FileRaftLogStorage(dir))
         {
            await Assert.That(await s2.GetCurrentTermAsync(ct)).IsEqualTo(14UL);
            var loaded = await s2.GetVotedForAsync(ct);
            await Assert.That(loaded).IsNotNull();
            await Assert.That(loaded!.Length).IsEqualTo(70_000);
            await Assert.That(loaded).IsEqualTo(hugeCandidateId);

            // Clearing votedFor in a higher term must also persist cleanly.
            await s2.SetTermAndVoteAsync(15, null, ct);
         }

         await using (var s3 = new FileRaftLogStorage(dir))
         {
            await Assert.That(await s3.GetCurrentTermAsync(ct)).IsEqualTo(15UL);
            await Assert.That(await s3.GetVotedForAsync(ct)).IsNull();
         }
      }
      finally
      {
         if (Directory.Exists(dir))
         {
            Directory.Delete(dir, recursive: true);
         }
      }
   }

   [Test]
   [Timeout(8000)]
   public async Task FileStorage_LegacyMetadataCorruptMetadataLeftoverTmpAndNoOpEntries_RecoverAccurately(
      CancellationToken ct)
   {
      // 1. Legacy 10..25-byte metadata.bin with votedFor string.
      var legacyWithVoteDir = Path.Combine(Path.GetTempPath(), $"raft_legacy_v_{Guid.NewGuid():N}");
      // 2. Legacy 10-byte metadata.bin with null vote (len = -1).
      var legacyNullVoteDir = Path.Combine(Path.GetTempPath(), $"raft_legacy_n_{Guid.NewGuid():N}");
      // 3. Corrupt <10-byte metadata.bin + leftover raft.log.tmp + IsNoOp entries.
      var corruptAndTmpDir = Path.Combine(Path.GetTempPath(), $"raft_corrupt_tmp_{Guid.NewGuid():N}");

      try
      {
         Directory.CreateDirectory(legacyWithVoteDir);
         var voteBytes = Encoding.UTF8.GetBytes("node-a");
         var legacyBuf = new byte[10 + voteBytes.Length]; // 16 bytes (between 10 and 25)
         BinaryPrimitives.WriteUInt64LittleEndian(legacyBuf.AsSpan(0, 8), 7UL);
         BinaryPrimitives.WriteInt16LittleEndian(legacyBuf.AsSpan(8, 2), (short)voteBytes.Length);
         voteBytes.CopyTo(legacyBuf, 10);
         await File.WriteAllBytesAsync(Path.Combine(legacyWithVoteDir, "metadata.bin"), legacyBuf, ct);

         await using (var legacyStorage = new FileRaftLogStorage(legacyWithVoteDir))
         {
            await Assert.That(await legacyStorage.GetCurrentTermAsync(ct)).IsEqualTo(7UL);
            await Assert.That(await legacyStorage.GetVotedForAsync(ct)).IsEqualTo("node-a");
            await Assert.That(await legacyStorage.GetCompactedUntilIndexAsync(ct)).IsEqualTo(0UL);
            await Assert.That(await legacyStorage.GetCompactedUntilTermAsync(ct)).IsEqualTo(0UL);
         }

         Directory.CreateDirectory(legacyNullVoteDir);
         var legacyNullBuf = new byte[10];
         BinaryPrimitives.WriteUInt64LittleEndian(legacyNullBuf.AsSpan(0, 8), 9UL);
         BinaryPrimitives.WriteInt16LittleEndian(legacyNullBuf.AsSpan(8, 2), -1);
         await File.WriteAllBytesAsync(Path.Combine(legacyNullVoteDir, "metadata.bin"), legacyNullBuf, ct);

         await using (var legacyNullStorage = new FileRaftLogStorage(legacyNullVoteDir))
         {
            await Assert.That(await legacyNullStorage.GetCurrentTermAsync(ct)).IsEqualTo(9UL);
            await Assert.That(await legacyNullStorage.GetVotedForAsync(ct)).IsNull();
         }

         Directory.CreateDirectory(corruptAndTmpDir);
         await File.WriteAllBytesAsync(Path.Combine(corruptAndTmpDir, "metadata.bin"), [0x01, 0x02, 0x03, 0x04, 0x05], ct);
         var tmpLogPath = Path.Combine(corruptAndTmpDir, "raft.log.tmp");
         await File.WriteAllBytesAsync(tmpLogPath, "LEFTOVER_TMP"u8.ToArray(), ct);

         await using (var storage = new FileRaftLogStorage(corruptAndTmpDir))
         {
            await Assert.That(File.Exists(tmpLogPath)).IsFalse();
            await Assert.That(await storage.GetCurrentTermAsync(ct)).IsEqualTo(0UL);
            await Assert.That(await storage.GetVotedForAsync(ct)).IsNull();

            await storage.AppendEntriesAsync([
               new RaftLogEntry(2, 1, "NORMAL_1"u8.ToArray(), IsNoOp: false),
               new RaftLogEntry(2, 2, ReadOnlyMemory<byte>.Empty, IsNoOp: true),
               new RaftLogEntry(3, 3, "NORMAL_3"u8.ToArray(), IsNoOp: false)
            ], ct);
         }

         await using (var reloaded = new FileRaftLogStorage(corruptAndTmpDir))
         {
            var e1 = await reloaded.GetEntryAsync(1, ct);
            var e2 = await reloaded.GetEntryAsync(2, ct);
            var e3 = await reloaded.GetEntryAsync(3, ct);

            await Assert.That(e1.HasValue).IsTrue();
            await Assert.That(e1!.Value.IsNoOp).IsFalse();
            await Assert.That(Encoding.UTF8.GetString(e1.Value.Data.Span)).IsEqualTo("NORMAL_1");

            await Assert.That(e2.HasValue).IsTrue();
            await Assert.That(e2!.Value.IsNoOp).IsTrue();
            await Assert.That(e2.Value.Data.Length).IsEqualTo(0);

            await Assert.That(e3.HasValue).IsTrue();
            await Assert.That(e3!.Value.IsNoOp).IsFalse();
            await Assert.That(Encoding.UTF8.GetString(e3.Value.Data.Span)).IsEqualTo("NORMAL_3");
         }
      }
      finally
      {
         foreach (var d in new[] { legacyWithVoteDir, legacyNullVoteDir, corruptAndTmpDir })
         {
            if (Directory.Exists(d))
            {
               Directory.Delete(d, recursive: true);
            }
         }
      }
   }

   [Test]
   [Timeout(8000)]
   [Arguments(false)]
   [Arguments(true)]
   public async Task Storage_DirectMonotonicTermAndVoteGuards_PreventRegressionAndSameTermVoteOverwrite(
      bool useFileStorage,
      CancellationToken ct)
   {
      var dir = Path.Combine(Path.GetTempPath(), $"raft_mono_{Guid.NewGuid():N}");
      IRaftLogStorage storage = useFileStorage ? new FileRaftLogStorage(dir) : new InMemoryRaftLogStorage();

      try
      {
         await storage.SetTermAndVoteAsync(5, "cand-a", ct);
         await Assert.That(await storage.GetCurrentTermAsync(ct)).IsEqualTo(5UL);
         await Assert.That(await storage.GetVotedForAsync(ct)).IsEqualTo("cand-a");

         // SetCurrentTermAsync with lower term must be ignored.
         await storage.SetCurrentTermAsync(3, ct);
         await Assert.That(await storage.GetCurrentTermAsync(ct)).IsEqualTo(5UL);
         await Assert.That(await storage.GetVotedForAsync(ct)).IsEqualTo("cand-a");

         // SetTermAndVoteAsync with lower term must be ignored.
         await storage.SetTermAndVoteAsync(4, "cand-b", ct);
         await Assert.That(await storage.GetCurrentTermAsync(ct)).IsEqualTo(5UL);
         await Assert.That(await storage.GetVotedForAsync(ct)).IsEqualTo("cand-a");

         // SetTermAndVoteAsync with same term & different candidate must NOT overwrite existing vote.
         await storage.SetTermAndVoteAsync(5, "cand-b", ct);
         await Assert.That(await storage.GetCurrentTermAsync(ct)).IsEqualTo(5UL);
         await Assert.That(await storage.GetVotedForAsync(ct)).IsEqualTo("cand-a");

         // SetTermAndVoteAsync with same term & null must NOT clear existing vote.
         await storage.SetTermAndVoteAsync(5, null, ct);
         await Assert.That(await storage.GetCurrentTermAsync(ct)).IsEqualTo(5UL);
         await Assert.That(await storage.GetVotedForAsync(ct)).IsEqualTo("cand-a");

         // Higher term resets vote to null and allows voting for another candidate in that term.
         await storage.SetTermAndVoteAsync(6, null, ct);
         await Assert.That(await storage.GetCurrentTermAsync(ct)).IsEqualTo(6UL);
         await Assert.That(await storage.GetVotedForAsync(ct)).IsNull();

         await storage.SetTermAndVoteAsync(6, "cand-b", ct);
         await Assert.That(await storage.GetVotedForAsync(ct)).IsEqualTo("cand-b");
      }
      finally
      {
         await storage.DisposeAsync();
         if (Directory.Exists(dir))
         {
            Directory.Delete(dir, recursive: true);
         }
      }
   }

   [Test]
   [Timeout(5000)]
   public async Task FileStorage_AllRemainingMethodsAfterDispose_ThrowObjectDisposedException(CancellationToken ct)
   {
      var dir = Path.Combine(Path.GetTempPath(), $"raft_disp_all_{Guid.NewGuid():N}");

      try
      {
         var storage = new FileRaftLogStorage(dir);
         await storage.AppendEntriesAsync([new RaftLogEntry(1, 1, "e1"u8.ToArray())], ct);
         await storage.DisposeAsync();
         // Second DisposeAsync must be idempotent and not throw.
         await storage.DisposeAsync();

         await Assert.That(async () => await storage.GetCurrentTermAsync(ct)).Throws<ObjectDisposedException>();
         await Assert.That(async () => await storage.SetCurrentTermAsync(2, ct)).Throws<ObjectDisposedException>();
         await Assert.That(async () => await storage.GetVotedForAsync(ct)).Throws<ObjectDisposedException>();
         await Assert.That(async () => await storage.SetVotedForAsync("n1", ct)).Throws<ObjectDisposedException>();
         await Assert.That(async () => await storage.GetLastLogIndexAsync(ct)).Throws<ObjectDisposedException>();
         await Assert.That(async () => await storage.GetLastLogTermAsync(ct)).Throws<ObjectDisposedException>();
         await Assert.That(async () => await storage.GetEntryAsync(1, ct)).Throws<ObjectDisposedException>();
         await Assert.That(async () => await storage.GetEntriesAsync(1, 10, ct)).Throws<ObjectDisposedException>();
         await Assert.That(async () => await storage.AppendEntriesAsync([new RaftLogEntry(1, 2, "e2"u8.ToArray())], ct))
            .Throws<ObjectDisposedException>();
         await Assert.That(async () => await storage.GetCompactedUntilIndexAsync(ct)).Throws<ObjectDisposedException>();
         await Assert.That(async () => await storage.GetCompactedUntilTermAsync(ct)).Throws<ObjectDisposedException>();
      }
      finally
      {
         if (Directory.Exists(dir))
         {
            Directory.Delete(dir, recursive: true);
         }
      }
   }

   #endregion

   #region RaftPeerTracker Concurrency API

   [Test]
   [Timeout(5000)]
   public async Task PeerTracker_RecordContact_IsMonotonicUnderSingleAndConcurrentUpdates(CancellationToken ct)
   {
      var tracker = new RaftPeerTracker("peer-1", 1);
      await Assert.That(tracker.LastContactTicks).IsEqualTo(0L);

      tracker.RecordContact(500);
      await Assert.That(tracker.LastContactTicks).IsEqualTo(500L);

      // Lower and equal values must be ignored.
      tracker.RecordContact(250);
      tracker.RecordContact(500);
      await Assert.That(tracker.LastContactTicks).IsEqualTo(500L);

      const long expectedMax = 100_000L;
      var tasks = Enumerable.Range(0, 16).Select(worker => Task.Run(() =>
      {
         for (var i = 0; i < 1000; i++)
         {
            var value = worker == 7 && i == 500
               ? expectedMax
               : 1000L + ((worker * 997L + i * 31L) % 90_000L);
            tracker.RecordContact(value);
         }
      }, ct)).ToArray();

      await Task.WhenAll(tasks);

      await Assert.That(tracker.LastContactTicks).IsEqualTo(expectedMax);
   }

   [Test]
   [Timeout(5000)]
   public async Task PeerTracker_ReplicationRequestAndInFlightMutualExclusion_WorkAtomically(CancellationToken ct)
   {
      var tracker = new RaftPeerTracker("peer-2", 5);

      await Assert.That(tracker.HasPendingRequest).IsFalse();
      await Assert.That(tracker.ConsumeReplicationRequest()).IsFalse();

      // Multiple RequestReplication calls coalesce into a single pending flag.
      tracker.RequestReplication();
      tracker.RequestReplication();
      await Assert.That(tracker.HasPendingRequest).IsTrue();
      await Assert.That(tracker.ConsumeReplicationRequest()).IsTrue();
      await Assert.That(tracker.HasPendingRequest).IsFalse();
      await Assert.That(tracker.ConsumeReplicationRequest()).IsFalse();

      // TryBeginReplication / EndReplication mutual exclusion.
      await Assert.That(tracker.TryBeginReplication()).IsTrue();
      await Assert.That(tracker.TryBeginReplication()).IsFalse();
      tracker.EndReplication();
      await Assert.That(tracker.TryBeginReplication()).IsTrue();
      tracker.EndReplication();

      // Concurrent contention: never allow >1 active replicator simultaneously.
      var activeCount = 0;
      var maxConcurrent = 0;
      var totalAcquisitions = 0;

      var workers = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
      {
         for (var i = 0; i < 500; i++)
         {
            if (tracker.TryBeginReplication())
            {
               try
               {
                  var current = Interlocked.Increment(ref activeCount);
                  while (true)
                  {
                     var seenMax = Volatile.Read(ref maxConcurrent);
                     if (current <= seenMax || Interlocked.CompareExchange(ref maxConcurrent, current, seenMax) == seenMax)
                     {
                        break;
                     }
                  }

                  Interlocked.Increment(ref totalAcquisitions);
                  Thread.SpinWait(5);
               }
               finally
               {
                  Interlocked.Decrement(ref activeCount);
                  tracker.EndReplication();
               }
            }
         }
      }, ct)).ToArray();

      await Task.WhenAll(workers);

      await Assert.That(maxConcurrent).IsEqualTo(1);
      await Assert.That(totalAcquisitions).IsGreaterThan(0);
      await Assert.That(tracker.TryBeginReplication()).IsTrue();
      tracker.EndReplication();
   }

   #endregion

   #region Helpers

   private static ReadOnlySequence<byte> CreateSplitSequence(byte[] data, int[] splitIndices)
   {
      var cuts = splitIndices
         .Where(i => i > 0 && i < data.Length)
         .Distinct()
         .OrderBy(i => i)
         .ToList();

      var segments = new List<ReadOnlyMemory<byte>>(cuts.Count + 1);
      var start = 0;
      foreach (var cut in cuts)
      {
         segments.Add(data.AsMemory(start, cut - start));
         start = cut;
      }
      segments.Add(data.AsMemory(start, data.Length - start));

      var first = new MemorySegment(segments[0]);
      var last = first;
      for (var i = 1; i < segments.Count; i++)
      {
         last = last.Append(segments[i]);
      }

      return new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length);
   }

   private static async Task ReadSingleFrameAsync(PipeReader reader, CancellationToken ct)
   {
      while (!ct.IsCancellationRequested)
      {
         var read = await reader.ReadAsync(ct);
         var seq = read.Buffer;
         var seqReader = new SequenceReader<byte>(seq);
         if (RaftProtocolCodec.TryReadFrame(ref seqReader, out _, out _))
         {
            reader.AdvanceTo(seqReader.Position);
            return;
         }

         reader.AdvanceTo(seq.Start, seq.End);
         if (read.IsCompleted)
         {
            return;
         }
      }
   }

   private static async Task<(RaftMessageType MessageType, bool Completed)> ReadSingleFrameWithStatusAsync(
      PipeReader reader,
      CancellationToken ct)
   {
      while (!ct.IsCancellationRequested)
      {
         var read = await reader.ReadAsync(ct);
         var seq = read.Buffer;
         var seqReader = new SequenceReader<byte>(seq);
         if (RaftProtocolCodec.TryReadFrame(ref seqReader, out var msgType, out _))
         {
            reader.AdvanceTo(seqReader.Position);
            return (msgType, false);
         }

         reader.AdvanceTo(seq.Start, seq.End);
         if (read.IsCompleted)
         {
            return (default, true);
         }
      }

      return (default, true);
   }

   private static async Task WriteAndFlushAsync(PipeWriter writer, ReadOnlyMemory<byte> bytes, CancellationToken ct)
   {
      var mem = writer.GetMemory(bytes.Length);
      bytes.Span.CopyTo(mem.Span);
      writer.Advance(bytes.Length);
      await writer.FlushAsync(ct);
   }

   private sealed class MemorySegment : ReadOnlySequenceSegment<byte>
   {
      public MemorySegment(ReadOnlyMemory<byte> memory)
      {
         Memory = memory;
      }

      public MemorySegment Append(ReadOnlyMemory<byte> memory)
      {
         var next = new MemorySegment(memory)
         {
            RunningIndex = RunningIndex + Memory.Length
         };
         Next = next;
         return next;
      }
   }

   private sealed class DuplexPipeAdapter(PipeReader input, PipeWriter output) : IDuplexPipe
   {
      public PipeReader Input => input;
      public PipeWriter Output => output;
   }

   private sealed class CustomPipeClient(MemoryNetworkSession session) : INetworkClient
   {
      private bool _connected;
      private int _disposed;

      public TransportKind Transport => session.Transport;
      public bool IsConnected => _connected && !session.SessionClosedToken.IsCancellationRequested && Volatile.Read(ref _disposed) == 0;
      public NetworkClientStats Stats => new();
      public INetworkSession? Session => _connected ? session : null;
      public EndPoint? LocalAddress => session.LocalAddress;
      public EndPoint? RemoteAddress => session.RemoteAddress;

      public ValueTask<Result<INetworkSession, NetworkCodeError>> ConnectAsync(EndPoint endPoint, CancellationToken ct = default)
      {
         _connected = true;
         return new ValueTask<Result<INetworkSession, NetworkCodeError>>(session);
      }

      public async ValueTask DisconnectAsync(CancellationToken ct = default)
      {
         _connected = false;
         await session.DisposeAsync();
      }

      public async ValueTask DisposeAsync()
      {
         if (Interlocked.Exchange(ref _disposed, 1) == 0)
         {
            _connected = false;
            await session.DisposeAsync();
         }
      }
   }

   private sealed class ThrowOnNthFlushPipeWriter(PipeWriter inner, int throwOnCall) : PipeWriter
   {
      private int _flushCount;

      public override void Advance(int bytes) => inner.Advance(bytes);
      public override void CancelPendingFlush() => inner.CancelPendingFlush();
      public override void Complete(Exception? exception = null) => inner.Complete(exception);
      public override Memory<byte> GetMemory(int sizeHint = 0) => inner.GetMemory(sizeHint);
      public override Span<byte> GetSpan(int sizeHint = 0) => inner.GetSpan(sizeHint);

      public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
      {
         if (Interlocked.Increment(ref _flushCount) == throwOnCall)
         {
            throw new IOException("Injected pooled stream write failure.");
         }

         return inner.FlushAsync(cancellationToken);
      }
   }

   private sealed class ThrowOnNthReadPipeReader(PipeReader inner, int throwOnCall) : PipeReader
   {
      private int _readCount;

      public override void AdvanceTo(SequencePosition consumed) => inner.AdvanceTo(consumed);
      public override void AdvanceTo(SequencePosition consumed, SequencePosition examined) => inner.AdvanceTo(consumed, examined);
      public override void CancelPendingRead() => inner.CancelPendingRead();
      public override void Complete(Exception? exception = null) => inner.Complete(exception);
      public override bool TryRead(out ReadResult result) => inner.TryRead(out result);

      public override ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default)
      {
         if (Interlocked.Increment(ref _readCount) == throwOnCall)
         {
            throw new IOException("Injected pooled stream read failure.");
         }

         return inner.ReadAsync(cancellationToken);
      }
   }

   private sealed class BindFailingListener : INetworkListener
   {
      public EndPoint LocalAddress => new MemoryEndPoint("bind-fail");
      public bool IsBound => false;
      public TransportKind Transport => TransportKind.Memory;
      public NetworkListenerStats Stats => new();

      public ValueTask<VoidResult<NetworkCodeError>> BindAsync(CancellationToken ct = default)
      {
         return new ValueTask<VoidResult<NetworkCodeError>>(new NetworkCodeError(-1, "Simulated bind error"));
      }

      public ValueTask<VoidResult<NetworkCodeError>> UnbindAsync(CancellationToken ct = default)
         => new ValueTask<VoidResult<NetworkCodeError>>(true);

      public ValueTask<Result<INetworkSession, NetworkCodeError>> AcceptSessionAsync(CancellationToken ct = default)
         => ValueTask.FromResult<Result<INetworkSession, NetworkCodeError>>(new NetworkCodeError(-1, "Not bound"));

      public ValueTask DisposeAsync() => ValueTask.CompletedTask;
   }

   private sealed class BindCountingListener(INetworkListener inner) : INetworkListener
   {
      private int _bindCount;
      public int BindCount => Volatile.Read(ref _bindCount);
      public EndPoint LocalAddress => inner.LocalAddress;
      public bool IsBound => inner.IsBound;
      public TransportKind Transport => inner.Transport;
      public NetworkListenerStats Stats => inner.Stats;

      public ValueTask<VoidResult<NetworkCodeError>> BindAsync(CancellationToken ct = default)
      {
         Interlocked.Increment(ref _bindCount);
         return inner.BindAsync(ct);
      }

      public ValueTask<VoidResult<NetworkCodeError>> UnbindAsync(CancellationToken ct = default) => inner.UnbindAsync(ct);
      public ValueTask<Result<INetworkSession, NetworkCodeError>> AcceptSessionAsync(CancellationToken ct = default) => inner.AcceptSessionAsync(ct);
      public ValueTask DisposeAsync() => inner.DisposeAsync();
   }

   #endregion
}
