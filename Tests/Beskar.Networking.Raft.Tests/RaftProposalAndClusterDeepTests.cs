using System.Collections.Concurrent;
using System.Text;
using Beskar.Networking.Raft.Enums;
using Beskar.Networking.Raft.Options;
using Beskar.Networking.Raft.Protocol.Enums;
using Beskar.Networking.Raft.Protocol.Messages;
using Beskar.Networking.Raft.Protocol.Models;
using Beskar.Networking.Raft.StateMachine;
using Beskar.Networking.Raft.Storage;
using Beskar.Networking.Raft.Transport;
using Beskar.Networking.Transports.Memory;

namespace Beskar.Networking.Raft.Tests;

[NotInParallel]
public sealed class RaftProposalAndClusterDeepTests
{
   [Test]
   [Timeout(10000)]
   public async Task StopAsync_ActiveMultiNodeLeaderAwaitingQuorum_CancelsPendingProposalPromptly(CancellationToken ct)
   {
      await using var cluster = CreateCluster(
         ["node-1", "node-2", "node-3"],
         electionTimeoutMinMs: 120,
         electionTimeoutMaxMs: 600,
         heartbeatIntervalMs: 25);

      await cluster.StartAllAsync(ct);
      var leader = await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(3), ct);

      // Commit one baseline entry so quorum contact is fresh right before partitioning.
      var baseline = await leader.Node.ProposeAsync("BASE"u8.ToArray(), ct);
      await Assert.That(Encoding.UTF8.GetString(baseline.Span)).IsEqualTo("ACK:BASE");

      var proposalReplicationObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      leader.Transport.OnAppendEntriesSending = (_, req) =>
      {
         if (req.Entries.Count > 0)
         {
            proposalReplicationObserved.TrySetResult();
         }
      };

      // Partition leader from both followers so ProposeAsync actively awaits quorum.
      leader.Transport.BlockAllOutgoing = true;

      var pendingProposal = leader.Node.ProposeAsync("BLOCKED_BY_STOP"u8.ToArray(), ct).AsTask();
      await proposalReplicationObserved.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
      await Assert.That(pendingProposal.IsCompleted).IsFalse();

      await leader.Node.StopAsync(ct);

      await Assert.That(async () => await pendingProposal.WaitAsync(TimeSpan.FromSeconds(2), ct))
         .Throws<OperationCanceledException>();
      await Assert.That(leader.Node.Role).IsEqualTo(RaftRole.Stopped);
   }

   [Test]
   [Timeout(10000)]
   public async Task ProposeAsync_ActiveMultiNodeLeaderCancelledByCaller_ThrowsAndCleansUpForSubsequentProposal(
      CancellationToken ct)
   {
      await using var cluster = CreateCluster(
         ["node-1", "node-2", "node-3"],
         electionTimeoutMinMs: 120,
         electionTimeoutMaxMs: 600,
         heartbeatIntervalMs: 25);

      await cluster.StartAllAsync(ct);
      var leader = await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(3), ct);

      var baseline = await leader.Node.ProposeAsync("BASE"u8.ToArray(), ct);
      await Assert.That(Encoding.UTF8.GetString(baseline.Span)).IsEqualTo("ACK:BASE");

      var proposalReplicationObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      leader.Transport.OnAppendEntriesSending = (_, req) =>
      {
         if (req.Entries.Count > 0)
         {
            proposalReplicationObserved.TrySetResult();
         }
      };

      leader.Transport.BlockAllOutgoing = true;

      using var callerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
      var pendingProposal = leader.Node.ProposeAsync("CANCELLED_CMD"u8.ToArray(), callerCts.Token).AsTask();

      await proposalReplicationObserved.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
      await Assert.That(pendingProposal.IsCompleted).IsFalse();

      await callerCts.CancelAsync();

      await Assert.That(async () => await pendingProposal.WaitAsync(TimeSpan.FromSeconds(2), ct))
         .Throws<OperationCanceledException>();

      // Heal partition and verify a subsequent proposal succeeds cleanly across the cluster.
      leader.Transport.OnAppendEntriesSending = null;
      leader.Transport.BlockAllOutgoing = false;

      var activeLeader = await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(3), ct);
      var healedResult = await activeLeader.Node.ProposeAsync("AFTER_HEAL"u8.ToArray(), ct);
      await Assert.That(Encoding.UTF8.GetString(healedResult.Span)).IsEqualTo("ACK:AFTER_HEAL");

      await WaitUntilAsync(
         () => cluster.Nodes.All(n => n.StateMachine.AppliedValues.Contains("AFTER_HEAL")),
         TimeSpan.FromSeconds(3),
         ct);

      foreach (var member in cluster.Nodes)
      {
         await Assert.That(member.StateMachine.AppliedValues).Contains("AFTER_HEAL");
      }
   }

   [Test]
   [Timeout(10000)]
   public async Task ProposeAsync_HigherTermAppendEntriesForcesStepDown_FaultsPendingProposalImmediately(
      CancellationToken ct)
   {
      await using var cluster = CreateCluster(
         ["node-1", "node-2", "node-3"],
         electionTimeoutMinMs: 120,
         electionTimeoutMaxMs: 600,
         heartbeatIntervalMs: 25);

      await cluster.StartAllAsync(ct);
      var leader = await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(3), ct);

      var baseline = await leader.Node.ProposeAsync("BASE"u8.ToArray(), ct);
      await Assert.That(Encoding.UTF8.GetString(baseline.Span)).IsEqualTo("ACK:BASE");

      var proposalReplicationObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      leader.Transport.OnAppendEntriesSending = (_, req) =>
      {
         if (req.Entries.Count > 0)
         {
            proposalReplicationObserved.TrySetResult();
         }
      };

      leader.Transport.BlockAllOutgoing = true;

      var pendingProposal = leader.Node.ProposeAsync("STEPDOWN_AE_CMD"u8.ToArray(), ct).AsTask();
      await proposalReplicationObserved.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
      await Assert.That(pendingProposal.IsCompleted).IsFalse();

      var higherTerm = leader.Node.CurrentTerm + 5;
      var followerId = cluster.Nodes.First(n => n.NodeId != leader.NodeId).NodeId;
      var response = await leader.Transport.InjectRpcAsync(new RaftRpcRequest(
         RaftMessageType.AppendEntries,
         new AppendEntriesRequest
         {
            Term = higherTerm,
            LeaderId = followerId,
            PrevLogIndex = 0,
            PrevLogTerm = 0,
            LeaderCommitIndex = 0,
            Entries = []
         }));

      var aeResp = response.Payload as AppendEntriesResponse;
      await Assert.That(aeResp).IsNotNull();
      await Assert.That(aeResp!.Success).IsTrue();
      await Assert.That(leader.Node.Role).IsEqualTo(RaftRole.Follower);
      await Assert.That(leader.Node.CurrentTerm).IsEqualTo(higherTerm);

      await Assert.That(async () => await pendingProposal.WaitAsync(TimeSpan.FromSeconds(2), ct))
         .Throws<InvalidOperationException>();
   }

   [Test]
   [Timeout(10000)]
   public async Task ProposeAsync_HigherTermRequestVoteForcesStepDown_FaultsPendingProposalImmediately(
      CancellationToken ct)
   {
      await using var cluster = CreateCluster(
         ["node-1", "node-2", "node-3"],
         electionTimeoutMinMs: 120,
         electionTimeoutMaxMs: 600,
         heartbeatIntervalMs: 25);

      await cluster.StartAllAsync(ct);
      var leader = await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(3), ct);

      var baseline = await leader.Node.ProposeAsync("BASE"u8.ToArray(), ct);
      await Assert.That(Encoding.UTF8.GetString(baseline.Span)).IsEqualTo("ACK:BASE");

      var proposalReplicationObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      leader.Transport.OnAppendEntriesSending = (_, req) =>
      {
         if (req.Entries.Count > 0)
         {
            proposalReplicationObserved.TrySetResult();
         }
      };

      leader.Transport.BlockAllOutgoing = true;

      var pendingProposal = leader.Node.ProposeAsync("STEPDOWN_RV_CMD"u8.ToArray(), ct).AsTask();
      await proposalReplicationObserved.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
      await Assert.That(pendingProposal.IsCompleted).IsFalse();

      var higherTerm = leader.Node.CurrentTerm + 5;
      var followerId = cluster.Nodes.First(n => n.NodeId != leader.NodeId).NodeId;
      var response = await leader.Transport.InjectRpcAsync(new RaftRpcRequest(
         RaftMessageType.RequestVote,
         new RequestVoteRequest
         {
            Term = higherTerm,
            CandidateId = followerId,
            LastLogIndex = 100,
            LastLogTerm = higherTerm,
            IsPreVote = false
         }));

      var rvResp = response.Payload as RequestVoteResponse;
      await Assert.That(rvResp).IsNotNull();
      await Assert.That(rvResp!.VoteGranted).IsTrue();
      await Assert.That(leader.Node.Role).IsEqualTo(RaftRole.Follower);
      await Assert.That(leader.Node.CurrentTerm).IsEqualTo(higherTerm);

      await Assert.That(async () => await pendingProposal.WaitAsync(TimeSpan.FromSeconds(2), ct))
         .Throws<InvalidOperationException>();
   }

   [Test]
   [Timeout(15000)]
   public async Task FiveNodeCluster_QuorumLossStepDownAndRecovery_MaintainsSafetyAndReplicates(CancellationToken ct)
   {
      await using var cluster = CreateCluster(
         ["n1", "n2", "n3", "n4", "n5"],
         electionTimeoutMinMs: 90,
         electionTimeoutMaxMs: 180,
         heartbeatIntervalMs: 25);

      await cluster.StartAllAsync(ct);
      var leader = await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(4), ct);

      // Replicate initial entries across all 5 nodes (quorum = 3).
      await leader.Node.ProposeAsync("CMD_1"u8.ToArray(), ct);
      await leader.Node.ProposeAsync("CMD_2"u8.ToArray(), ct);

      await WaitUntilAsync(
         () => cluster.Nodes.All(n => n.StateMachine.AppliedValues.Contains("CMD_2")),
         TimeSpan.FromSeconds(4),
         ct);

      var followers = cluster.Nodes.Where(n => n.NodeId != leader.NodeId).ToList();

      // Stop 2 followers -> 3 live nodes remain (still a quorum of 3/5).
      await followers[0].Node.StopAsync(ct);
      await followers[1].Node.StopAsync(ct);

      var threeLiveNodes = new[] { leader, followers[2], followers[3] };
      var commitWithThreeResult = await leader.Node.ProposeAsync("CMD_3_QUORUM_3"u8.ToArray(), ct);
      await Assert.That(Encoding.UTF8.GetString(commitWithThreeResult.Span)).IsEqualTo("ACK:CMD_3_QUORUM_3");

      await WaitUntilAsync(
         () => threeLiveNodes.All(n => n.StateMachine.AppliedValues.Contains("CMD_3_QUORUM_3")),
         TimeSpan.FromSeconds(4),
         ct);

      // Stop a 3rd node (followers[2]) -> only 2 live nodes remain (< quorum 3/5).
      await followers[2].Node.StopAsync(ct);

      // Proposal blocks without quorum and leader CheckQuorum steps down within ElectionTimeoutMax.
      var lostQuorumProposal = leader.Node.ProposeAsync("CMD_NO_QUORUM"u8.ToArray(), ct).AsTask();
      await Assert.That(lostQuorumProposal.IsCompleted).IsFalse();

      await WaitUntilAsync(
         () => leader.Node.Role == RaftRole.Follower,
         TimeSpan.FromSeconds(3),
         ct);

      await Assert.That(leader.Node.Role).IsEqualTo(RaftRole.Follower);
      await Assert.That(async () => await lostQuorumProposal.WaitAsync(TimeSpan.FromSeconds(2), ct))
         .Throws<InvalidOperationException>();

      // Neither remaining node can be leader with only 2/5 live.
      await Assert.That(followers[3].Node.Role).IsNotEqualTo(RaftRole.Leader);

      // Restore the 3rd node -> quorum (3/5) restored; new leader elected and replicates to all 3 live nodes.
      await followers[2].Node.StartAsync(ct);

      var recoveredLeader = await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(5), ct);
      await Assert.That(threeLiveNodes.Any(n => n.NodeId == recoveredLeader.NodeId)).IsTrue();

      var postRecovery1 = await recoveredLeader.Node.ProposeAsync("CMD_RECOVERED_1"u8.ToArray(), ct);
      var postRecovery2 = await recoveredLeader.Node.ProposeAsync("CMD_RECOVERED_2"u8.ToArray(), ct);
      await Assert.That(Encoding.UTF8.GetString(postRecovery1.Span)).IsEqualTo("ACK:CMD_RECOVERED_1");
      await Assert.That(Encoding.UTF8.GetString(postRecovery2.Span)).IsEqualTo("ACK:CMD_RECOVERED_2");

      await WaitUntilAsync(
         () => threeLiveNodes.All(n =>
            n.StateMachine.AppliedValues.Contains("CMD_RECOVERED_1") &&
            n.StateMachine.AppliedValues.Contains("CMD_RECOVERED_2")),
         TimeSpan.FromSeconds(4),
         ct);

      foreach (var live in threeLiveNodes)
      {
         await Assert.That(live.StateMachine.AppliedValues).Contains("CMD_RECOVERED_1");
         await Assert.That(live.StateMachine.AppliedValues).Contains("CMD_RECOVERED_2");
      }
   }

   [Test]
   [Timeout(12000)]
   public async Task MultiBatchReplication_MaxAppendEntriesBatchSizeTwo_CapsEveryRequestAndConverges(
      CancellationToken ct)
   {
      await using var cluster = CreateCluster(
         ["node-1", "node-2", "node-3"],
         electionTimeoutMinMs: 80,
         electionTimeoutMaxMs: 160,
         heartbeatIntervalMs: 25,
         maxAppendEntriesBatchSize: 2);

      await cluster.StartAllAsync(ct);
      var leader = await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(3), ct);
      var followers = cluster.Nodes.Where(n => n.NodeId != leader.NodeId).ToList();
      var partitionedFollower = followers[1];

      // Isolate one follower while leader + remaining follower keep quorum (2/3).
      leader.Transport.BlockedOutgoingPeers.TryAdd(partitionedFollower.NodeId, 0);
      partitionedFollower.Transport.BlockAllOutgoing = true;

      const int totalCommands = 12;
      for (var i = 1; i <= totalCommands; i++)
      {
         var res = await leader.Node.ProposeAsync(Encoding.UTF8.GetBytes($"BATCH_{i}"), ct);
         await Assert.That(Encoding.UTF8.GetString(res.Span)).IsEqualTo($"ACK:BATCH_{i}");
      }

      await Assert.That(partitionedFollower.StateMachine.AppliedValues.Count).IsEqualTo(0);

      // Record every AppendEntries sent to the lagging follower upon healing.
      var sentBatches = new ConcurrentQueue<int>();
      leader.Transport.OnAppendEntriesSending = (peerId, req) =>
      {
         if (peerId == partitionedFollower.NodeId)
         {
            sentBatches.Enqueue(req.Entries.Count);
         }
      };

      leader.Transport.BlockedOutgoingPeers.TryRemove(partitionedFollower.NodeId, out _);
      partitionedFollower.Transport.BlockAllOutgoing = false;

      await WaitUntilAsync(
         () => partitionedFollower.StateMachine.AppliedValues.Count >= totalCommands,
         TimeSpan.FromSeconds(5),
         ct);

      var recorded = sentBatches.ToArray();
      var nonEmptyBatches = recorded.Where(c => c > 0).ToArray();

      await Assert.That(nonEmptyBatches.Length).IsGreaterThanOrEqualTo(totalCommands / 2);
      await Assert.That(recorded.All(c => c <= 2)).IsTrue();

      for (var i = 1; i <= totalCommands; i++)
      {
         await Assert.That(partitionedFollower.StateMachine.AppliedValues).Contains($"BATCH_{i}");
      }

      await Assert.That(partitionedFollower.Node.LastApplied).IsEqualTo(leader.Node.CommitIndex);
   }

   [Test]
   [Timeout(8000)]
   public async Task HandleAppendEntries_CompactedPrefixBoundaryBranches_EnforceExactConsistencyRules(
      CancellationToken ct)
   {
      // Branch 1: PrevLogIndex < compactedIndex, entries span compactedIndex with matching compactedTerm -> accepts & appends suffix.
      {
         var storage = new InMemoryRaftLogStorage();
         await storage.SetTermAndVoteAsync(2, null, ct);
         await storage.CompactPrefixAsync(10, 2, ct);

         var (node, sm, transport) = CreateSingleDirectRpcFollower("f-branch-1", storage);
         await using var _ = node;
         await node.StartAsync(ct);

         var resp = (await transport.InjectRpcAsync(new RaftRpcRequest(
            RaftMessageType.AppendEntries,
            new AppendEntriesRequest
            {
               Term = 3,
               LeaderId = "leader-1",
               PrevLogIndex = 8,
               PrevLogTerm = 2,
               LeaderCommitIndex = 12,
               Entries =
               [
                  new RaftLogEntry(2, 9, "SKIP_9"u8.ToArray()),
                  new RaftLogEntry(2, 10, "BOUNDARY_10"u8.ToArray()),
                  new RaftLogEntry(3, 11, "SUFFIX_11"u8.ToArray()),
                  new RaftLogEntry(3, 12, "SUFFIX_12"u8.ToArray())
               ]
            }))).Payload as AppendEntriesResponse;

         await Assert.That(resp).IsNotNull();
         await Assert.That(resp!.Success).IsTrue();
         await Assert.That(resp.MatchIndex).IsEqualTo(12UL);
         await Assert.That(await storage.GetEntryAsync(10, ct)).IsNull();
         await Assert.That((await storage.GetEntryAsync(11, ct)).HasValue).IsTrue();
         await Assert.That((await storage.GetEntryAsync(12, ct)).HasValue).IsTrue();
         await Assert.That(node.CommitIndex).IsEqualTo(12UL);
         await Assert.That(node.LastApplied).IsEqualTo(12UL);
         await Assert.That(sm.AppliedValues).Contains("SUFFIX_11");
         await Assert.That(sm.AppliedValues).Contains("SUFFIX_12");
      }

      // Branch 2: PrevLogIndex < compactedIndex, entries span compactedIndex with mismatching term -> rejects with MatchIndex == compactedIndex - 1.
      {
         var storage = new InMemoryRaftLogStorage();
         await storage.SetTermAndVoteAsync(2, null, ct);
         await storage.CompactPrefixAsync(10, 2, ct);

         var (node, _, transport) = CreateSingleDirectRpcFollower("f-branch-2", storage);
         await using var _ = node;
         await node.StartAsync(ct);

         var resp = (await transport.InjectRpcAsync(new RaftRpcRequest(
            RaftMessageType.AppendEntries,
            new AppendEntriesRequest
            {
               Term = 3,
               LeaderId = "leader-1",
               PrevLogIndex = 8,
               PrevLogTerm = 1,
               LeaderCommitIndex = 11,
               Entries =
               [
                  new RaftLogEntry(1, 9, "OLD_9"u8.ToArray()),
                  new RaftLogEntry(1, 10, "WRONG_TERM_10"u8.ToArray()),
                  new RaftLogEntry(3, 11, "SHOULD_NOT_APPEND"u8.ToArray())
               ]
            }))).Payload as AppendEntriesResponse;

         await Assert.That(resp).IsNotNull();
         await Assert.That(resp!.Success).IsFalse();
         await Assert.That(resp.MatchIndex).IsEqualTo(9UL);
         await Assert.That(await storage.GetEntryAsync(11, ct)).IsNull();
      }

      // Branch 3: PrevLogIndex < compactedIndex with entries all < compactedIndex AND with empty entries -> rejects with MatchIndex == compactedIndex.
      {
         var storage = new InMemoryRaftLogStorage();
         await storage.SetTermAndVoteAsync(2, null, ct);
         await storage.CompactPrefixAsync(10, 2, ct);

         var (node, _, transport) = CreateSingleDirectRpcFollower("f-branch-3", storage);
         await using var _ = node;
         await node.StartAsync(ct);

         var respAllBelow = (await transport.InjectRpcAsync(new RaftRpcRequest(
            RaftMessageType.AppendEntries,
            new AppendEntriesRequest
            {
               Term = 3,
               LeaderId = "leader-1",
               PrevLogIndex = 5,
               PrevLogTerm = 2,
               LeaderCommitIndex = 7,
               Entries =
               [
                  new RaftLogEntry(2, 6, "OLD_6"u8.ToArray()),
                  new RaftLogEntry(2, 7, "OLD_7"u8.ToArray())
               ]
            }))).Payload as AppendEntriesResponse;

         await Assert.That(respAllBelow).IsNotNull();
         await Assert.That(respAllBelow!.Success).IsFalse();
         await Assert.That(respAllBelow.MatchIndex).IsEqualTo(10UL);

         var respEmpty = (await transport.InjectRpcAsync(new RaftRpcRequest(
            RaftMessageType.AppendEntries,
            new AppendEntriesRequest
            {
               Term = 3,
               LeaderId = "leader-1",
               PrevLogIndex = 5,
               PrevLogTerm = 2,
               LeaderCommitIndex = 5,
               Entries = []
            }))).Payload as AppendEntriesResponse;

         await Assert.That(respEmpty).IsNotNull();
         await Assert.That(respEmpty!.Success).IsFalse();
         await Assert.That(respEmpty.MatchIndex).IsEqualTo(10UL);
      }

      // Branch 4: PrevLogIndex == compactedIndex with PrevLogTerm != compactedTerm -> rejects with MatchIndex == compactedIndex - 1.
      {
         var storage = new InMemoryRaftLogStorage();
         await storage.SetTermAndVoteAsync(2, null, ct);
         await storage.CompactPrefixAsync(10, 2, ct);

         var (node, _, transport) = CreateSingleDirectRpcFollower("f-branch-4", storage);
         await using var _ = node;
         await node.StartAsync(ct);

         var resp = (await transport.InjectRpcAsync(new RaftRpcRequest(
            RaftMessageType.AppendEntries,
            new AppendEntriesRequest
            {
               Term = 3,
               LeaderId = "leader-1",
               PrevLogIndex = 10,
               PrevLogTerm = 1,
               LeaderCommitIndex = 11,
               Entries = [new RaftLogEntry(3, 11, "SHOULD_REJECT"u8.ToArray())]
            }))).Payload as AppendEntriesResponse;

         await Assert.That(resp).IsNotNull();
         await Assert.That(resp!.Success).IsFalse();
         await Assert.That(resp.MatchIndex).IsEqualTo(9UL);
         await Assert.That(await storage.GetEntryAsync(11, ct)).IsNull();
      }
   }

   [Test]
   [Timeout(15000)]
   public async Task DurableThreeNodeCluster_FileStorageCrashAndRestart_PreservesStateRejoinsAndAppliesNewProposals(
      CancellationToken ct)
   {
      var nodeIds = new[] { "durable-1", "durable-2", "durable-3" };
      var rootDir = Path.Combine(Path.GetTempPath(), $"raft_durable_cluster_{Guid.NewGuid():N}");
      var dirs = nodeIds.ToDictionary(id => id, id => Path.Combine(rootDir, id));

      var memoryOptions = new MemoryTransportOptions();
      var endpoints = nodeIds.ToDictionary(
         id => id,
         id => new MemoryEndPoint($"raft-durable-{id}-{Guid.NewGuid():N}"));

      var nodes = new Dictionary<string, RaftNode>();
      var stateMachines = new Dictionary<string, RecordingStateMachine>();

      RaftNode CreateDurableNode(string id, out RecordingStateMachine sm)
      {
         var peers = nodeIds.Where(p => p != id).ToList();
         var peerEndpoints = peers.Select(p =>
            new RaftPeerEndpoint(p, endpoints[p], () => new MemoryNetworkClient(memoryOptions))).ToList();
         var transport = new RaftNetworkTransport(
            new MemoryNetworkListener(endpoints[id], memoryOptions),
            peerEndpoints,
            TimeSpan.FromMilliseconds(200));
         var storage = new FileRaftLogStorage(dirs[id]);
         sm = new RecordingStateMachine();

         return new RaftNode(
            new RaftNodeOptions
            {
               NodeId = id,
               Peers = peers,
               ElectionTimeoutMin = TimeSpan.FromMilliseconds(90),
               ElectionTimeoutMax = TimeSpan.FromMilliseconds(180),
               HeartbeatInterval = TimeSpan.FromMilliseconds(25)
            },
            storage,
            sm,
            transport);
      }

      try
      {
         foreach (var id in nodeIds)
         {
            nodes[id] = CreateDurableNode(id, out var sm);
            stateMachines[id] = sm;
         }

         foreach (var node in nodes.Values)
         {
            await node.StartAsync(ct);
         }

         await WaitUntilAsync(() => nodes.Values.Any(n => n.Role == RaftRole.Leader), TimeSpan.FromSeconds(4), ct);
         var initialLeader = nodes.Values.First(n => n.Role == RaftRole.Leader);

         for (var i = 1; i <= 5; i++)
         {
            var res = await initialLeader.ProposeAsync(Encoding.UTF8.GetBytes($"DURABLE_{i}"), ct);
            await Assert.That(Encoding.UTF8.GetString(res.Span)).IsEqualTo($"ACK:DURABLE_{i}");
         }

         await WaitUntilAsync(
            () => stateMachines.Values.All(sm => sm.AppliedValues.Contains("DURABLE_5")),
            TimeSpan.FromSeconds(4),
            ct);

         // Pick a follower, record durable term/vote/log before simulating crash (DisposeAsync).
         var crashedId = nodeIds.First(id => id != initialLeader.Options.NodeId);
         var crashedNode = nodes[crashedId];
         var persistedTermBeforeCrash = await crashedNode.Storage.GetCurrentTermAsync(ct);
         var persistedVoteBeforeCrash = await crashedNode.Storage.GetVotedForAsync(ct);
         var persistedLastIndexBeforeCrash = await crashedNode.Storage.GetLastLogIndexAsync(ct);

         await Assert.That(persistedLastIndexBeforeCrash).IsGreaterThanOrEqualTo(5UL);

         await crashedNode.DisposeAsync();
         nodes.Remove(crashedId);

         // Commit another entry while crashed node is offline (2/3 still form quorum).
         var whileOffline = await initialLeader.ProposeAsync("DURABLE_6_OFFLINE"u8.ToArray(), ct);
         await Assert.That(Encoding.UTF8.GetString(whileOffline.Span)).IsEqualTo("ACK:DURABLE_6_OFFLINE");

         // Recreate node from the exact same directory on disk.
         var restartedNode = CreateDurableNode(crashedId, out var restartedSm);
         nodes[crashedId] = restartedNode;
         stateMachines[crashedId] = restartedSm;

         // Verify persisted term, vote, and log were restored from disk prior to StartAsync.
         await Assert.That(await restartedNode.Storage.GetCurrentTermAsync(ct)).IsEqualTo(persistedTermBeforeCrash);
         await Assert.That(await restartedNode.Storage.GetVotedForAsync(ct)).IsEqualTo(persistedVoteBeforeCrash);
         await Assert.That(await restartedNode.Storage.GetLastLogIndexAsync(ct)).IsEqualTo(persistedLastIndexBeforeCrash);

         await restartedNode.StartAsync(ct);

         // Propose additional entries after rejoin.
         await WaitUntilAsync(() => nodes.Values.Any(n => n.Role == RaftRole.Leader), TimeSpan.FromSeconds(4), ct);
         var activeLeader = nodes.Values.First(n => n.Role == RaftRole.Leader);
         var afterRejoin = await activeLeader.ProposeAsync("DURABLE_7_REJOINED"u8.ToArray(), ct);
         await Assert.That(Encoding.UTF8.GetString(afterRejoin.Span)).IsEqualTo("ACK:DURABLE_7_REJOINED");

         await WaitUntilAsync(
            () => restartedSm.AppliedValues.Contains("DURABLE_7_REJOINED"),
            TimeSpan.FromSeconds(4),
            ct);

         for (var i = 1; i <= 5; i++)
         {
            await Assert.That(restartedSm.AppliedValues).Contains($"DURABLE_{i}");
         }

         await Assert.That(restartedSm.AppliedValues).Contains("DURABLE_6_OFFLINE");
         await Assert.That(restartedSm.AppliedValues).Contains("DURABLE_7_REJOINED");
      }
      finally
      {
         foreach (var node in nodes.Values)
         {
            await node.DisposeAsync();
         }

         if (Directory.Exists(rootDir))
         {
            Directory.Delete(rootDir, recursive: true);
         }
      }
   }

   [Test]
   [Timeout(12000)]
   public async Task MultiEntryDivergentLogRollback_OldPartitionedLeaderTruncatesAndMatchesNewLeader(CancellationToken ct)
   {
      await using var cluster = CreateCluster(
         ["node-1", "node-2", "node-3"],
         electionTimeoutMinMs: 100,
         electionTimeoutMaxMs: 300,
         heartbeatIntervalMs: 25,
         enablePreVote: false);

      await cluster.StartAllAsync(ct);
      var oldLeader = await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(3), ct);
      var oldTerm = oldLeader.Node.CurrentTerm;

      // Commit baseline index 1 across all 3 nodes so everyone shares CommittedIndex == 1.
      await oldLeader.Node.ProposeAsync("BASE_1"u8.ToArray(), ct);
      await WaitUntilAsync(
         () => cluster.Nodes.All(n => n.Node.CommitIndex >= 1 && n.Node.LastApplied >= 1),
         TimeSpan.FromSeconds(3),
         ct);

      // Partition oldLeader from the other 2 nodes.
      oldLeader.Transport.BlockAllOutgoing = true;
      oldLeader.Transport.BlockAllIncoming = true;
      foreach (var other in cluster.Nodes.Where(n => n.NodeId != oldLeader.NodeId))
      {
         other.Transport.BlockedOutgoingPeers.TryAdd(oldLeader.NodeId, 0);
      }

      // Append 3 uncommitted divergent entries onto oldLeader's log in oldTerm (indices 2, 3, 4).
      var staleTask2 = oldLeader.Node.ProposeAsync("STALE_2"u8.ToArray(), ct).AsTask();
      await WaitUntilAsync(async () => await oldLeader.Storage.GetLastLogIndexAsync(ct) >= 2UL, TimeSpan.FromSeconds(2), ct);

      var staleTask3 = oldLeader.Node.ProposeAsync("STALE_3"u8.ToArray(), ct).AsTask();
      await WaitUntilAsync(async () => await oldLeader.Storage.GetLastLogIndexAsync(ct) >= 3UL, TimeSpan.FromSeconds(2), ct);

      var staleTask4 = oldLeader.Node.ProposeAsync("STALE_4"u8.ToArray(), ct).AsTask();
      await WaitUntilAsync(async () => await oldLeader.Storage.GetLastLogIndexAsync(ct) >= 4UL, TimeSpan.FromSeconds(2), ct);

      await Assert.That((await oldLeader.Storage.GetEntryAsync(4, ct))!.Value.Term).IsEqualTo(oldTerm);

      // Wait for the remaining 2 nodes to elect a new leader in a higher term.
      var majorityNodes = cluster.Nodes.Where(n => n.NodeId != oldLeader.NodeId).ToList();
      await WaitUntilAsync(
         () => majorityNodes.Any(n => n.Node.Role == RaftRole.Leader && n.Node.CurrentTerm > oldTerm),
         TimeSpan.FromSeconds(4),
         ct);

      var newLeader = majorityNodes.First(n => n.Node.Role == RaftRole.Leader && n.Node.CurrentTerm > oldTerm);
      var newTerm = newLeader.Node.CurrentTerm;

      // Commit 4 divergent entries on the new leader in newTerm.
      var committedCommands = new[] { "COMMIT_2", "COMMIT_3", "COMMIT_4", "COMMIT_5" };
      foreach (var cmd in committedCommands)
      {
         var res = await newLeader.Node.ProposeAsync(Encoding.UTF8.GetBytes(cmd), ct);
         await Assert.That(Encoding.UTF8.GetString(res.Span)).IsEqualTo($"ACK:{cmd}");
      }

      var newLeaderLastIndex = await newLeader.Storage.GetLastLogIndexAsync(ct);

      // Heal partition so oldLeader steps down, rolls back STALE_2..4, and replicates COMMIT_2..5.
      oldLeader.Transport.BlockAllOutgoing = false;
      oldLeader.Transport.BlockAllIncoming = false;
      foreach (var other in majorityNodes)
      {
         other.Transport.BlockedOutgoingPeers.TryRemove(oldLeader.NodeId, out _);
      }

      await WaitUntilAsync(
         () => oldLeader.Node.Role == RaftRole.Follower &&
               oldLeader.Node.LastApplied >= newLeaderLastIndex &&
               oldLeader.StateMachine.AppliedValues.Contains("COMMIT_5"),
         TimeSpan.FromSeconds(5),
         ct);

      // Stale proposals must all have faulted with InvalidOperationException.
      await Assert.That(async () => await staleTask2.WaitAsync(TimeSpan.FromSeconds(2), ct)).Throws<InvalidOperationException>();
      await Assert.That(async () => await staleTask3.WaitAsync(TimeSpan.FromSeconds(2), ct)).Throws<InvalidOperationException>();
      await Assert.That(async () => await staleTask4.WaitAsync(TimeSpan.FromSeconds(2), ct)).Throws<InvalidOperationException>();

      // Verify oldLeader's log matches newLeader's log entry-for-entry and never applied STALE_*.
      await Assert.That(await oldLeader.Storage.GetLastLogIndexAsync(ct)).IsEqualTo(newLeaderLastIndex);
      for (ulong idx = 1; idx <= newLeaderLastIndex; idx++)
      {
         var leaderEntry = await newLeader.Storage.GetEntryAsync(idx, ct);
         var oldLeaderEntry = await oldLeader.Storage.GetEntryAsync(idx, ct);

         await Assert.That(leaderEntry.HasValue).IsTrue();
         await Assert.That(oldLeaderEntry.HasValue).IsTrue();
         await Assert.That(oldLeaderEntry!.Value.Term).IsEqualTo(leaderEntry!.Value.Term);
         await Assert.That(oldLeaderEntry.Value.Data.Span.SequenceEqual(leaderEntry.Value.Data.Span)).IsTrue();
      }

      await Assert.That(oldLeader.StateMachine.AppliedValues.Any(v => v.StartsWith("STALE_", StringComparison.Ordinal))).IsFalse();
      foreach (var cmd in committedCommands)
      {
         await Assert.That(oldLeader.StateMachine.AppliedValues).Contains(cmd);
      }
   }

   [Test]
   [Timeout(5000)]
   public async Task ValidateOptions_NullDependenciesWhitespaceAndNegativeBounds_ThrowExpectedExceptions(
      CancellationToken ct)
   {
      await using var transport = new RaftNetworkTransport(
         new MemoryNetworkListener(
            new MemoryEndPoint($"validate-opt-{Guid.NewGuid():N}"),
            new MemoryTransportOptions()),
         []);
      await using var storage = new InMemoryRaftLogStorage();
      var sm = new RecordingStateMachine();
      var validOptions = new RaftNodeOptions { NodeId = "valid-node", Peers = [] };

      await Assert.That(() => new RaftNode(null!, storage, sm, transport)).Throws<ArgumentNullException>();
      await Assert.That(() => new RaftNode(validOptions, null!, sm, transport)).Throws<ArgumentNullException>();
      await Assert.That(() => new RaftNode(validOptions, storage, null!, transport)).Throws<ArgumentNullException>();
      await Assert.That(() => new RaftNode(validOptions, storage, sm, null!)).Throws<ArgumentNullException>();

      await Assert.That(() => new RaftNode(
         new RaftNodeOptions { NodeId = "n1", Peers = null! },
         storage, sm, transport)).Throws<ArgumentNullException>();

      await Assert.That(() => new RaftNode(
         new RaftNodeOptions { NodeId = "   ", Peers = [] },
         storage, sm, transport)).Throws<ArgumentException>();

      await Assert.That(() => new RaftNode(
         new RaftNodeOptions { NodeId = "", Peers = [] },
         storage, sm, transport)).Throws<ArgumentException>();

      await Assert.That(() => new RaftNode(
         new RaftNodeOptions { NodeId = "n1", Peers = ["peer-1", "   "] },
         storage, sm, transport)).Throws<ArgumentException>();

      await Assert.That(() => new RaftNode(
         new RaftNodeOptions
         {
            NodeId = "n1",
            Peers = [],
            ElectionTimeoutMin = TimeSpan.FromMilliseconds(50),
            ElectionTimeoutMax = TimeSpan.Zero
         },
         storage, sm, transport)).Throws<ArgumentOutOfRangeException>();

      await Assert.That(() => new RaftNode(
         new RaftNodeOptions
         {
            NodeId = "n1",
            Peers = [],
            ElectionTimeoutMin = TimeSpan.FromMilliseconds(50),
            ElectionTimeoutMax = TimeSpan.FromMilliseconds(-5)
         },
         storage, sm, transport)).Throws<ArgumentOutOfRangeException>();

      await Assert.That(() => new RaftNode(
         new RaftNodeOptions
         {
            NodeId = "n1",
            Peers = [],
            MaxAppendEntriesBatchSize = -1
         },
         storage, sm, transport)).Throws<ArgumentOutOfRangeException>();
   }

   [Test]
   [Timeout(8000)]
   public async Task LifecycleGuards_DisposedStartIdempotentDoubleStartStopAndStorageThrowOnPropose(CancellationToken ct)
   {
      var memoryOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"lifecycle-guards-{Guid.NewGuid():N}");
      var transport = new RaftNetworkTransport(new MemoryNetworkListener(ep, memoryOptions), []);
      var faultingStorage = new FaultInjectableStorage(new InMemoryRaftLogStorage());
      var sm = new RecordingStateMachine();

      var node = new RaftNode(
         new RaftNodeOptions
         {
            NodeId = "solo-1",
            Peers = [],
            ElectionTimeoutMin = TimeSpan.FromMilliseconds(40),
            ElectionTimeoutMax = TimeSpan.FromMilliseconds(70),
            HeartbeatInterval = TimeSpan.FromMilliseconds(20),
            EnablePreVote = false
         },
         faultingStorage,
         sm,
         transport);

      var startedTransitionCount = 0;
      var stoppedTransitionCount = 0;
      node.Events.OnRoleChanged.Add((ctx, _) =>
      {
         if (ctx.OldRole == RaftRole.Stopped && ctx.NewRole == RaftRole.Follower)
         {
            Interlocked.Increment(ref startedTransitionCount);
         }

         if (ctx.NewRole == RaftRole.Stopped)
         {
            Interlocked.Increment(ref stoppedTransitionCount);
         }

         return ValueTask.CompletedTask;
      });

      // StopAsync before StartAsync is a safe no-op.
      await node.StopAsync(ct);
      await Assert.That(stoppedTransitionCount).IsEqualTo(0);

      // Double StartAsync is idempotent.
      await node.StartAsync(ct);
      await node.StartAsync(ct);
      await Assert.That(startedTransitionCount).IsEqualTo(1);

      await WaitUntilAsync(() => node.Role == RaftRole.Leader, TimeSpan.FromSeconds(2), ct);

      // Fault Storage.AppendEntriesAsync during ProposeAsync -> throws IOException and cleans up pending proposals.
      faultingStorage.FailNextAppend = true;
      await Assert.That(async () => await node.ProposeAsync("WILL_FAIL_APPEND"u8.ToArray(), ct))
         .Throws<IOException>();

      // Subsequent proposal must succeed cleanly at index 1 with no leftover pending proposal corruption.
      var okRes = await node.ProposeAsync("RECOVERED_PROPOSAL"u8.ToArray(), ct);
      await Assert.That(Encoding.UTF8.GetString(okRes.Span)).IsEqualTo("ACK:RECOVERED_PROPOSAL");
      await Assert.That(node.CommitIndex).IsEqualTo(1UL);
      await Assert.That(node.LastApplied).IsEqualTo(1UL);

      // Double StopAsync is idempotent.
      await node.StopAsync(ct);
      await node.StopAsync(ct);
      await Assert.That(stoppedTransitionCount).IsEqualTo(1);
      await Assert.That(node.Role).IsEqualTo(RaftRole.Stopped);

      // StartAsync after DisposeAsync throws ObjectDisposedException.
      await node.DisposeAsync();
      await Assert.That(async () => await node.StartAsync(ct)).Throws<ObjectDisposedException>();
   }

   private static (RaftNode Node, RecordingStateMachine StateMachine, PartitionableRaftTransport Transport)
      CreateSingleDirectRpcFollower(string nodeId, IRaftLogStorage storage)
   {
      var memoryOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"direct-follower-{nodeId}-{Guid.NewGuid():N}");
      var inner = new RaftNetworkTransport(new MemoryNetworkListener(ep, memoryOptions), []);
      var transport = new PartitionableRaftTransport(inner);
      var sm = new RecordingStateMachine();

      var node = new RaftNode(
         new RaftNodeOptions
         {
            NodeId = nodeId,
            Peers = ["leader-1"],
            ElectionTimeoutMin = TimeSpan.FromSeconds(30),
            ElectionTimeoutMax = TimeSpan.FromSeconds(60),
            HeartbeatInterval = TimeSpan.FromSeconds(10),
            EnablePreVote = false
         },
         storage,
         sm,
         transport);

      return (node, sm, transport);
   }

   private static ControllableCluster CreateCluster(
      string[] nodeIds,
      int electionTimeoutMinMs,
      int electionTimeoutMaxMs,
      int heartbeatIntervalMs,
      int maxAppendEntriesBatchSize = 100,
      bool enablePreVote = true)
   {
      var memoryOptions = new MemoryTransportOptions();
      var endpoints = nodeIds.ToDictionary(
         id => id,
         id => new MemoryEndPoint($"raft-deep-{id}-{Guid.NewGuid():N}"));

      var members = new List<ClusterMember>(nodeIds.Length);
      foreach (var id in nodeIds)
      {
         var peers = nodeIds.Where(p => p != id).ToList();
         var peerEndpoints = peers.Select(p =>
            new RaftPeerEndpoint(p, endpoints[p], () => new MemoryNetworkClient(memoryOptions))).ToList();
         var innerTransport = new RaftNetworkTransport(
            new MemoryNetworkListener(endpoints[id], memoryOptions),
            peerEndpoints,
            TimeSpan.FromMilliseconds(200));
         var partitionable = new PartitionableRaftTransport(innerTransport);
         var storage = new InMemoryRaftLogStorage();
         var sm = new RecordingStateMachine();

         var node = new RaftNode(
            new RaftNodeOptions
            {
               NodeId = id,
               Peers = peers,
               ElectionTimeoutMin = TimeSpan.FromMilliseconds(electionTimeoutMinMs),
               ElectionTimeoutMax = TimeSpan.FromMilliseconds(electionTimeoutMaxMs),
               HeartbeatInterval = TimeSpan.FromMilliseconds(heartbeatIntervalMs),
               MaxAppendEntriesBatchSize = maxAppendEntriesBatchSize,
               EnablePreVote = enablePreVote
            },
            storage,
            sm,
            partitionable);

         members.Add(new ClusterMember(id, node, storage, sm, partitionable));
      }

      return new ControllableCluster(members);
   }

   private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout, CancellationToken ct)
   {
      var deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
      while (!predicate())
      {
         if (Environment.TickCount64 >= deadline)
         {
            break;
         }

         await Task.Delay(15, ct);
      }
   }

   private static async Task WaitUntilAsync(Func<Task<bool>> predicate, TimeSpan timeout, CancellationToken ct)
   {
      var deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
      while (!await predicate())
      {
         if (Environment.TickCount64 >= deadline)
         {
            break;
         }

         await Task.Delay(15, ct);
      }
   }

   private sealed record ClusterMember(
      string NodeId,
      RaftNode Node,
      InMemoryRaftLogStorage Storage,
      RecordingStateMachine StateMachine,
      PartitionableRaftTransport Transport);

   private sealed class ControllableCluster(List<ClusterMember> nodes) : IAsyncDisposable
   {
      public IReadOnlyList<ClusterMember> Nodes => nodes;

      public async Task StartAllAsync(CancellationToken ct)
      {
         foreach (var member in nodes)
         {
            await member.Node.StartAsync(ct);
         }
      }

      public async Task<ClusterMember> WaitForLeaderAsync(TimeSpan timeout, CancellationToken ct)
      {
         var deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
         while (Environment.TickCount64 < deadline)
         {
            var leader = nodes.FirstOrDefault(n => n.Node.Role == RaftRole.Leader);
            if (leader != null)
            {
               return leader;
            }

            await Task.Delay(15, ct);
         }

         throw new TimeoutException("Timed out waiting for a Raft leader to be elected.");
      }

      public async ValueTask DisposeAsync()
      {
         foreach (var member in nodes)
         {
            await member.Node.DisposeAsync();
         }
      }
   }

   private sealed class RecordingStateMachine : IRaftStateMachine
   {
      private readonly ConcurrentQueue<string> _applied = new();

      public IReadOnlyCollection<string> AppliedValues => _applied;

      public ValueTask<ReadOnlyMemory<byte>> ApplyAsync(
         ReadOnlyMemory<byte> command,
         ulong logIndex,
         CancellationToken ct = default)
      {
         var text = Encoding.UTF8.GetString(command.Span);
         _applied.Enqueue(text);
         return ValueTask.FromResult<ReadOnlyMemory<byte>>(Encoding.UTF8.GetBytes($"ACK:{text}"));
      }
   }

   private sealed class PartitionableRaftTransport(IRaftTransport inner) : IRaftTransport
   {
      private Func<RaftRpcRequest, ValueTask<RaftRpcResponse>>? _handler;

      public volatile bool BlockAllOutgoing;
      public volatile bool BlockAllIncoming;
      public ConcurrentDictionary<string, byte> BlockedOutgoingPeers { get; } = new(StringComparer.Ordinal);
      public Action<string, AppendEntriesRequest>? OnAppendEntriesSending { get; set; }

      public ValueTask<RaftRpcResponse> InjectRpcAsync(RaftRpcRequest request)
      {
         if (_handler == null)
         {
            throw new InvalidOperationException("Transport has not been started.");
         }

         return _handler(request);
      }

      public ValueTask StartAsync(
         Func<RaftRpcRequest, ValueTask<RaftRpcResponse>> rpcHandler,
         CancellationToken ct = default)
      {
         _handler = rpcHandler;
         return inner.StartAsync(req =>
         {
            if (BlockAllIncoming)
            {
               return ValueTask.FromException<RaftRpcResponse>(new IOException("Incoming RPC blocked by partition."));
            }

            return rpcHandler(req);
         }, ct);
      }

      public ValueTask StopAsync(CancellationToken ct = default) => inner.StopAsync(ct);

      public ValueTask<RequestVoteResponse?> RequestVoteAsync(
         string peerId,
         RequestVoteRequest request,
         CancellationToken ct = default)
      {
         if (BlockAllOutgoing || BlockedOutgoingPeers.ContainsKey(peerId))
         {
            return ValueTask.FromResult<RequestVoteResponse?>(null);
         }

         return inner.RequestVoteAsync(peerId, request, ct);
      }

      public ValueTask<AppendEntriesResponse?> AppendEntriesAsync(
         string peerId,
         AppendEntriesRequest request,
         CancellationToken ct = default)
      {
         OnAppendEntriesSending?.Invoke(peerId, request);

         if (BlockAllOutgoing || BlockedOutgoingPeers.ContainsKey(peerId))
         {
            return ValueTask.FromResult<AppendEntriesResponse?>(null);
         }

         return inner.AppendEntriesAsync(peerId, request, ct);
      }

      public ValueTask<InstallSnapshotResponse?> InstallSnapshotAsync(
         string peerId,
         InstallSnapshotRequest request,
         CancellationToken ct = default)
      {
         if (BlockAllOutgoing || BlockedOutgoingPeers.ContainsKey(peerId))
         {
            return ValueTask.FromResult<InstallSnapshotResponse?>(null);
         }

         return inner.InstallSnapshotAsync(peerId, request, ct);
      }

      public ValueTask DisposeAsync() => inner.DisposeAsync();
   }

   private sealed class FaultInjectableStorage(IRaftLogStorage inner) : IRaftLogStorage
   {
      private int _failNextAppend;

      public bool FailNextAppend
      {
         get => Volatile.Read(ref _failNextAppend) != 0;
         set => Volatile.Write(ref _failNextAppend, value ? 1 : 0);
      }

      public ValueTask<ulong> GetCurrentTermAsync(CancellationToken ct = default) => inner.GetCurrentTermAsync(ct);
      public ValueTask SetCurrentTermAsync(ulong term, CancellationToken ct = default) => inner.SetCurrentTermAsync(term, ct);
      public ValueTask<string?> GetVotedForAsync(CancellationToken ct = default) => inner.GetVotedForAsync(ct);
      public ValueTask SetVotedForAsync(string? candidateId, CancellationToken ct = default) => inner.SetVotedForAsync(candidateId, ct);
      public ValueTask SetTermAndVoteAsync(ulong term, string? candidateId, CancellationToken ct = default) => inner.SetTermAndVoteAsync(term, candidateId, ct);
      public ValueTask<ulong> GetLastLogIndexAsync(CancellationToken ct = default) => inner.GetLastLogIndexAsync(ct);
      public ValueTask<ulong> GetLastLogTermAsync(CancellationToken ct = default) => inner.GetLastLogTermAsync(ct);
      public ValueTask<RaftLogEntry?> GetEntryAsync(ulong index, CancellationToken ct = default) => inner.GetEntryAsync(index, ct);
      public ValueTask<IReadOnlyList<RaftLogEntry>> GetEntriesAsync(ulong fromIndex, int maxCount, CancellationToken ct = default) => inner.GetEntriesAsync(fromIndex, maxCount, ct);

      public ValueTask AppendEntriesAsync(IReadOnlyList<RaftLogEntry> entries, CancellationToken ct = default)
      {
         if (Interlocked.Exchange(ref _failNextAppend, 0) != 0)
         {
            return ValueTask.FromException(new IOException("Injected storage append failure."));
         }

         return inner.AppendEntriesAsync(entries, ct);
      }

      public ValueTask TruncateLogAsync(ulong fromIndex, CancellationToken ct = default) => inner.TruncateLogAsync(fromIndex, ct);
      public ValueTask CompactPrefixAsync(ulong untilIndex, ulong untilTerm = 0, CancellationToken ct = default) => inner.CompactPrefixAsync(untilIndex, untilTerm, ct);
      public ValueTask<ulong> GetCompactedUntilIndexAsync(CancellationToken ct = default) => inner.GetCompactedUntilIndexAsync(ct);
      public ValueTask<ulong> GetCompactedUntilTermAsync(CancellationToken ct = default) => inner.GetCompactedUntilTermAsync(ct);
      public ValueTask DisposeAsync() => inner.DisposeAsync();
   }
}
