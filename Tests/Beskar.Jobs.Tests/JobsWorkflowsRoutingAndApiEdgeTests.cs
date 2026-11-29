using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Beskar.Jobs.Client;
using Beskar.Jobs.Common.Attributes;
using Beskar.Jobs.Common.Enums;
using Beskar.Jobs.Common.Interfaces;
using Beskar.Jobs.Common.Models;
using Beskar.Jobs.Common.Serialization;
using Beskar.Jobs.Common.Storage;
using Beskar.Jobs.Common.Topics;
using Beskar.Jobs.Scheduler;
using Beskar.Jobs.Worker;
using Beskar.Mqtt.Client;
using Beskar.Mqtt.Common.Builders.Connecting;
using Beskar.Mqtt.Common.Builders.Subscribing;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Server;
using Beskar.Networking.Abstractions.Backoffs;
using Beskar.Networking.Transports.Memory;

namespace Beskar.Jobs.Tests;

public sealed record EdgeCalcArgs(int Left, int Right);
public sealed record EdgeCalcResult(int Value, string Tag);

[GeneratedJobHandler("edge.gen.result", Queue = "edge-gen")]
public sealed partial class EdgeGeneratedResultHandler : IJobHandlerWithResult<EdgeCalcArgs, EdgeCalcResult>
{
   public ValueTask<EdgeCalcResult> ExecuteAsync(IJobExecutionContext<EdgeCalcArgs> context, CancellationToken ct = default)
      => ValueTask.FromResult(new EdgeCalcResult(context.Arguments.Left * context.Arguments.Right, "paramless"));
}

[GeneratedJobHandler("edge.gen.inst.result", Queue = "edge-gen")]
public sealed partial class EdgeGeneratedInstanceResultHandler(string tag, int offset)
   : IJobHandlerWithResult<EdgeCalcArgs, EdgeCalcResult>
{
   public ValueTask<EdgeCalcResult> ExecuteAsync(IJobExecutionContext<EdgeCalcArgs> context, CancellationToken ct = default)
      => ValueTask.FromResult(new EdgeCalcResult(context.Arguments.Left + context.Arguments.Right + offset, tag));
}

[GeneratedJobHandler("edge.gen.void.inst", Queue = "edge-gen")]
public sealed partial class EdgeGeneratedVoidInstanceHandler(ConcurrentQueue<string> log) : IJobHandler<string>
{
   public ValueTask ExecuteAsync(IJobExecutionContext<string> context, CancellationToken ct = default)
   {
      log.Enqueue($"void-inst:{context.Arguments}");
      return ValueTask.CompletedTask;
   }
}

public sealed class EdgePlainParameterlessHandler : IJobHandler<string>
{
   public static readonly ConcurrentQueue<string> Recorded = new();

   public ValueTask ExecuteAsync(IJobExecutionContext<string> context, CancellationToken ct = default)
   {
      Recorded.Enqueue($"plain:{context.Arguments}");
      return ValueTask.CompletedTask;
   }
}

[GeneratedJobHandler("edge.gen.cont.void", Queue = "edge-cont")]
public sealed partial class EdgeGeneratedContVoidHandler : IJobHandler<string>
{
   public static readonly ConcurrentQueue<string> Trace = new();

   public ValueTask ExecuteAsync(IJobExecutionContext<string> context, CancellationToken ct = default)
   {
      Trace.Enqueue($"step:{context.Arguments}");
      return ValueTask.CompletedTask;
   }
}

[GeneratedJobHandler("edge.gen.cont.result", Queue = "edge-cont")]
public sealed partial class EdgeGeneratedContResultHandler : IJobHandlerWithResult<string, string>
{
   public ValueTask<string> ExecuteAsync(IJobExecutionContext<string> context, CancellationToken ct = default)
   {
      EdgeGeneratedContVoidHandler.Trace.Enqueue($"final:{context.Arguments}");
      return ValueTask.FromResult($"completed:{context.Arguments}");
   }
}

[NotInParallel]
public sealed class JobsWorkflowsRoutingAndApiEdgeTests
{
   #region Generated Handler Overloads & Continuations

   [Test]
   [Timeout(15000)]
   public async Task GeneratedAndTypedHandlerOverloads_RegisterExecuteAndChainContinuationsEndToEnd(CancellationToken ct)
   {
      await using var harness = await BrokerHarness.StartAsync(ct);

      var voidInstanceLog = new ConcurrentQueue<string>();
      EdgePlainParameterlessHandler.Recorded.Clear();
      EdgeGeneratedContVoidHandler.Trace.Clear();

      await using var scheduler = JobSchedulerBuilder.Create()
         .WithTickInterval(TimeSpan.FromMilliseconds(20))
         .UseTcp(harness.EndPoint)
         .Build();

      await using var worker = JobWorkerBuilder.Create()
         .WithWorkerId("worker-overloads")
         .SubscribeQueue("default")
         .RegisterGeneratedHandlerWithResult<EdgeGeneratedResultHandler, EdgeCalcArgs, EdgeCalcResult>()
         .RegisterGeneratedHandlerWithResult<EdgeGeneratedInstanceResultHandler, EdgeCalcArgs, EdgeCalcResult>(
            new EdgeGeneratedInstanceResultHandler("injected", 100))
         .RegisterGeneratedHandler<EdgeGeneratedVoidInstanceHandler, string>(
            new EdgeGeneratedVoidInstanceHandler(voidInstanceLog))
         .RegisterHandler<string, EdgePlainParameterlessHandler>("plain.typed.job")
         .RegisterGeneratedHandler<EdgeGeneratedContVoidHandler, string>()
         .RegisterGeneratedHandlerWithResult<EdgeGeneratedContResultHandler, string, string>()
         .UseTcp(harness.EndPoint)
         .Build();

      await using var client = JobClientBuilder.Create()
         .UseTcp(harness.EndPoint)
         .Build();

      await scheduler.StartAsync(ct);
      await worker.StartAsync(ct);
      await client.ConnectAsync(ct);

      // 1. RegisterGeneratedHandlerWithResult<THandler, TArgs, TResult>() + EnqueueGeneratedWithResultAsync
      var enq1 = await client.EnqueueGeneratedWithResultAsync<EdgeGeneratedResultHandler, EdgeCalcArgs, EdgeCalcResult>(
         new EdgeCalcArgs(6, 9), ct: ct);
      await Assert.That(enq1.Failed).IsFalse();
      var res1 = await client.WaitForJobResultAsync<EdgeCalcResult>(enq1.Success!.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(res1.Failed).IsFalse();
      await Assert.That(res1.Success).IsEqualTo(new EdgeCalcResult(54, "paramless"));

      // 2. RegisterGeneratedHandlerWithResult(instance) + EnqueueGeneratedWithResultAsync
      var enq2 = await client.EnqueueGeneratedWithResultAsync<EdgeGeneratedInstanceResultHandler, EdgeCalcArgs, EdgeCalcResult>(
         new EdgeCalcArgs(7, 8), ct: ct);
      await Assert.That(enq2.Failed).IsFalse();
      var res2 = await client.WaitForJobResultAsync<EdgeCalcResult>(enq2.Success!.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(res2.Failed).IsFalse();
      await Assert.That(res2.Success).IsEqualTo(new EdgeCalcResult(115, "injected"));

      // 3. RegisterGeneratedHandler(instance) + EnqueueGeneratedAsync
      var enq3 = await client.EnqueueGeneratedAsync<EdgeGeneratedVoidInstanceHandler, string>("hello-inst", ct: ct);
      await Assert.That(enq3.Failed).IsFalse();
      var comp3 = await client.WaitForJobCompletionAsync(enq3.Success!.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(comp3.Failed).IsFalse();
      await Assert.That(comp3.Success!.Status).IsEqualTo(JobStatus.Succeeded);
      await Assert.That(voidInstanceLog).Contains("void-inst:hello-inst");

      // 4. RegisterHandler<TArgs, THandler>(jobType)
      var enq4 = await client.EnqueueAsync("plain.typed.job", "hello-plain", ct: ct);
      await Assert.That(enq4.Failed).IsFalse();
      var comp4 = await client.WaitForJobCompletionAsync(enq4.Success!.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(comp4.Failed).IsFalse();
      await Assert.That(comp4.Success!.Status).IsEqualTo(JobStatus.Succeeded);
      await Assert.That(EdgePlainParameterlessHandler.Recorded).Contains("plain:hello-plain");

      // 5. EnqueueGeneratedContinuationAsync -> EnqueueGeneratedContinuationWithResultAsync
      var parentEnq = await client.EnqueueGeneratedAsync<EdgeGeneratedContVoidHandler, string>("p1", ct: ct);
      await Assert.That(parentEnq.Failed).IsFalse();

      var childVoidEnq = await client.EnqueueGeneratedContinuationAsync<EdgeGeneratedContVoidHandler, string>(
         parentEnq.Success!.JobId, "c2", ct: ct);
      await Assert.That(childVoidEnq.Failed).IsFalse();

      var childResultEnq = await client.EnqueueGeneratedContinuationWithResultAsync<EdgeGeneratedContResultHandler, string, string>(
         childVoidEnq.Success!.JobId, "c3", ct: ct);
      await Assert.That(childResultEnq.Failed).IsFalse();

      var finalRes = await client.WaitForJobResultAsync<string>(childResultEnq.Success!.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(finalRes.Failed).IsFalse();
      await Assert.That(finalRes.Success).IsEqualTo("completed:c3");

      var trace = EdgeGeneratedContVoidHandler.Trace.ToArray();
      await Assert.That(trace.Length).IsEqualTo(3);
      await Assert.That(trace[0]).IsEqualTo("step:p1");
      await Assert.That(trace[1]).IsEqualTo("step:c2");
      await Assert.That(trace[2]).IsEqualTo("final:c3");
   }

   #endregion

   #region JobClient Streaming, Waiting, Ownership & Error Paths

   [Test]
   [Timeout(15000)]
   public async Task JobClient_WaitTimeoutFailedResultVoidDefaultLateRetainedWatchAndStopOnTerminalFalse(
      CancellationToken ct)
   {
      await using var harness = await BrokerHarness.StartAsync(ct);

      await using var scheduler = JobSchedulerBuilder.Create()
         .WithTickInterval(TimeSpan.FromMilliseconds(20))
         .UseTcp(harness.EndPoint)
         .Build();

      await using var worker = JobWorkerBuilder.Create()
         .WithWorkerId("worker-client-paths")
         .RegisterHandler<string>("void.ok", (_, _) => ValueTask.CompletedTask)
         .RegisterHandler<string>("always.boom", (_, _) => throw new InvalidOperationException("boom"))
         .UseTcp(harness.EndPoint)
         .Build();

      await using var client = JobClientBuilder.Create()
         .UseTcp(harness.EndPoint)
         .Build();

      await scheduler.StartAsync(ct);
      await worker.StartAsync(ct);
      await client.ConnectAsync(ct);

      // 1. WaitForJobCompletionAsync timeout returns failed Result promptly.
      var delayed = await client.EnqueueAsync("void.ok", "later", delay: TimeSpan.FromMinutes(10), ct: ct);
      var timeoutRes = await client.WaitForJobCompletionAsync(delayed.Success!.JobId, TimeSpan.FromMilliseconds(120), ct);
      await Assert.That(timeoutRes.Failed).IsTrue();
      await Assert.That(timeoutRes.Error.ToString()).Contains(delayed.Success.JobId);

      // 2. WaitForJobResultAsync<T> on Cancelled job returns failed Result.
      await client.CancelJobAsync(delayed.Success.JobId, "stop-delayed", ct: ct);
      var cancelledResult = await client.WaitForJobResultAsync<string>(delayed.Success.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(cancelledResult.Failed).IsTrue();
      await Assert.That(cancelledResult.Error.ToString()).Contains("Cancelled");

      // 3. WaitForJobResultAsync<T> on DeadLettered job returns failed Result.
      var dlqEnq = await client.EnqueueAsync("always.boom", "bad", maxAttempts: 1, ct: ct);
      var dlqResult = await client.WaitForJobResultAsync<int>(dlqEnq.Success!.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(dlqResult.Failed).IsTrue();
      await Assert.That(dlqResult.Error.ToString()).Contains("DeadLettered");

      // 4. WaitForJobResultAsync<T> on void handler returns succeeded Result with default(T).
      var voidEnq = await client.EnqueueAsync("void.ok", "empty-result", ct: ct);
      var voidRefResult = await client.WaitForJobResultAsync<string>(voidEnq.Success!.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(voidRefResult.Failed).IsFalse();
      await Assert.That(voidRefResult.Success).IsNull();

      var voidValResult = await client.WaitForJobResultAsync<int>(voidEnq.Success.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(voidValResult.Failed).IsFalse();
      await Assert.That(voidValResult.Success).IsEqualTo(0);

      // 5. Retained terminal status for a brand-new late subscriber client (WatchJobStatusAsync + WaitForJobCompletionAsync).
      await using var lateClient = JobClientBuilder.Create()
         .UseTcp(harness.EndPoint)
         .Build();
      await lateClient.ConnectAsync(ct);

      var lateCompletion = await lateClient.WaitForJobCompletionAsync(voidEnq.Success.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(lateCompletion.Failed).IsFalse();
      await Assert.That(lateCompletion.Success!.Status).IsEqualTo(JobStatus.Succeeded);

      var lateWatchUpdates = new List<JobStatusUpdate>();
      await foreach (var u in lateClient.WatchJobStatusAsync(voidEnq.Success.JobId, stopOnTerminal: true, ct))
      {
         lateWatchUpdates.Add(u);
      }
      await Assert.That(lateWatchUpdates.Count).IsGreaterThanOrEqualTo(1);
      await Assert.That(lateWatchUpdates[^1].Status).IsEqualTo(JobStatus.Succeeded);

      // 6. WatchJobStatusAsync(stopOnTerminal: false) stays open past terminal update until ct cancels.
      using var watchCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
      await using var enumerator = lateClient.WatchJobStatusAsync(voidEnq.Success.JobId, stopOnTerminal: false, watchCts.Token)
         .GetAsyncEnumerator(watchCts.Token);

      var gotFirst = await enumerator.MoveNextAsync();
      await Assert.That(gotFirst).IsTrue();
      await Assert.That(enumerator.Current.IsTerminal).IsTrue();

      var nextTask = enumerator.MoveNextAsync().AsTask();
      var stayOpenDelay = Task.Delay(150, ct);
      var firstFinished = await Task.WhenAny(nextTask, stayOpenDelay);
      await Assert.That(ReferenceEquals(firstFinished, stayOpenDelay)).IsTrue();

      await watchCts.CancelAsync();
      var movedAfterCancel = await nextTask.WaitAsync(TimeSpan.FromSeconds(2), ct);
      await Assert.That(movedAfterCancel).IsFalse();

      // 7. ScheduleRecurringAsync with invalid cron returns failed Result.
      var badCronRes = await client.ScheduleRecurringAsync("bad-cron-id", "not-a-cron", "void.ok", "x", ct: ct);
      await Assert.That(badCronRes.Failed).IsTrue();
   }

   [Test]
   [Timeout(10000)]
   public async Task JobClient_ConnectionOwnershipAndInputValidationGuards_EnforceContracts(CancellationToken ct)
   {
      await using var harness = await BrokerHarness.StartAsync(ct);

      // 1. ConnectAsync without EndPoint returns failed VoidResult.
      await using var noEndpointClient = JobClientBuilder.Create().Build();
      var noEpRes = await noEndpointClient.ConnectAsync(ct);
      await Assert.That(noEpRes.Failed).IsTrue();

      // 2. UseMqttClient(client, disposeClient: false) preserves caller's IMqttClient on dispose & already-connected ConnectAsync succeeds.
      var externalMqtt = MqttClientFactory.CreateTcp();
      try
      {
         var extConnect = await externalMqtt.ConnectAsync(new ConnectOptions
         {
            EndPoint = harness.EndPoint,
            ProtocolVersion = MqttProtocolVersion.V50,
            ClientIdUtf8Bytes = Encoding.UTF8.GetBytes($"ext-owner-{Guid.NewGuid():N}"),
            CleanSession = true
         }, ct);
         await Assert.That(extConnect.Failed).IsFalse();

         var borrowedJobClient = JobClientBuilder.Create()
            .UseMqttClient(externalMqtt, disposeClient: false)
            .Build();

         var alreadyConnectedRes = await borrowedJobClient.ConnectAsync(ct);
         await Assert.That(alreadyConnectedRes.Failed).IsFalse();
         await Assert.That(borrowedJobClient.IsConnected).IsTrue();

         await borrowedJobClient.DisposeAsync();

         // External client must still be connected and owned by caller.
         await Assert.That(externalMqtt.IsConnected).IsTrue();
      }
      finally
      {
         await externalMqtt.DisposeAsync();
      }

      // 3. Input validation guards on JobClient methods.
      await using var guardClient = JobClientBuilder.Create().Build();

      await Assert.That(async () => await guardClient.EnqueueAsync("   ", "arg", ct: ct)).Throws<ArgumentException>();
      await Assert.That(async () => await guardClient.EnqueueAsync("valid.job", "arg", queue: "  ", ct: ct)).Throws<ArgumentException>();
      await Assert.That(async () => await guardClient.EnqueueContinuationAsync("  ", "valid.job", "arg", ct: ct)).Throws<ArgumentException>();
      await Assert.That(async () => await guardClient.EnqueueGeneratedContinuationAsync<EdgeGeneratedContVoidHandler, string>(" ", "arg", ct: ct))
         .Throws<ArgumentException>();
      await Assert.That(async () => await guardClient.EnqueueGeneratedContinuationWithResultAsync<EdgeGeneratedContResultHandler, string, string>("", "arg", ct: ct))
         .Throws<ArgumentException>();
      await Assert.That(async () => await guardClient.ScheduleRecurringAsync(" ", "@daily", "valid.job", "arg", ct: ct)).Throws<ArgumentException>();
      await Assert.That(async () => await guardClient.ScheduleRecurringAsync("rec-1", " ", "valid.job", "arg", ct: ct)).Throws<ArgumentException>();
      await Assert.That(async () => await guardClient.ScheduleRecurringAsync("rec-1", "@daily", " ", "arg", ct: ct)).Throws<ArgumentException>();
      await Assert.That(async () => await guardClient.CancelJobAsync("   ", ct: ct)).Throws<ArgumentException>();
      await Assert.That(async () => await guardClient.WaitForJobCompletionAsync("   ", ct: ct)).Throws<ArgumentException>();
      await Assert.That(async () =>
      {
         await foreach (var _ in guardClient.WatchJobStatusAsync("   ", ct: ct))
         {
         }
      }).Throws<ArgumentException>();
   }

   #endregion

   #region Misfire & Overlap Policies

   [Test]
   [Timeout(15000)]
   public async Task MisfireAndOverlapPolicies_SkipFireOnceNowCappedFireAllMissedAndAllowConcurrent(CancellationToken ct)
   {
      await using var harness = await BrokerHarness.StartAsync(ct);

      await using var scheduler = JobSchedulerBuilder.Create()
         .WithTickInterval(TimeSpan.FromMilliseconds(20))
         .UseTcp(harness.EndPoint)
         .Build();
      scheduler.Options.MaxMisfireCatchUpCount = 3;

      var skipRuns = 0;
      var fireOnceRuns = 0;
      var fireOnceDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var cappedRuns = 0;
      var cappedReachedThree = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      var concurrentActive = 0;
      var maxObservedConcurrent = 0;
      var reachedConcurrentTwo = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      await using var worker = JobWorkerBuilder.Create()
         .WithWorkerId("worker-policies")
         .WithMaxConcurrency(8)
         .RegisterHandler<string>("misfire.skip", (_, _) =>
         {
            Interlocked.Increment(ref skipRuns);
            return ValueTask.CompletedTask;
         })
         .RegisterHandler<string>("misfire.once", (_, _) =>
         {
            if (Interlocked.Increment(ref fireOnceRuns) >= 1)
            {
               fireOnceDone.TrySetResult();
            }

            return ValueTask.CompletedTask;
         })
         .RegisterHandler<string>("misfire.capped", (_, _) =>
         {
            if (Interlocked.Increment(ref cappedRuns) >= 3)
            {
               cappedReachedThree.TrySetResult();
            }

            return ValueTask.CompletedTask;
         })
         .RegisterHandler<string>("overlap.concurrent", async (_, handlerCt) =>
         {
            var nowActive = Interlocked.Increment(ref concurrentActive);
            while (true)
            {
               var prev = Volatile.Read(ref maxObservedConcurrent);
               if (nowActive <= prev || Interlocked.CompareExchange(ref maxObservedConcurrent, nowActive, prev) == prev)
               {
                  break;
               }
            }

            if (nowActive >= 2)
            {
               reachedConcurrentTwo.TrySetResult();
            }

            await Task.Delay(180, handlerCt);
            Interlocked.Decrement(ref concurrentActive);
         })
         .UseTcp(harness.EndPoint)
         .Build();

      var now = DateTimeOffset.UtcNow;

      // 1. MisfirePolicy.Skip (> 5s in past) -> fires 0 and advances NextRunAtUtc into the future.
      await scheduler.Storage.UpsertRecurringJobAsync(new RecurringJobRecord
      {
         RecurringJobId = "rec-skip",
         CronExpression = "@every 10m",
         JobType = "misfire.skip",
         MisfirePolicy = MisfirePolicy.Skip,
         NextRunAtUtc = now.AddSeconds(-30)
      }, ct);

      // 2. MisfirePolicy.FireOnceNow (multiple missed intervals) -> fires exactly 1.
      await scheduler.Storage.UpsertRecurringJobAsync(new RecurringJobRecord
      {
         RecurringJobId = "rec-once",
         CronExpression = "@every 10s",
         JobType = "misfire.once",
         MisfirePolicy = MisfirePolicy.FireOnceNow,
         NextRunAtUtc = now.AddSeconds(-40)
      }, ct);

      // 3. MisfirePolicy.FireAllMissed (10 missed intervals) -> capped at MaxMisfireCatchUpCount = 3.
      await scheduler.Storage.UpsertRecurringJobAsync(new RecurringJobRecord
      {
         RecurringJobId = "rec-capped",
         CronExpression = "@every 5s",
         JobType = "misfire.capped",
         MisfirePolicy = MisfirePolicy.FireAllMissed,
         OverlapPolicy = OverlapPolicy.AllowConcurrent,
         NextRunAtUtc = now.AddSeconds(-50)
      }, ct);

      // 4. OverlapPolicy.AllowConcurrent -> allows >= 2 concurrent runs.
      await scheduler.Storage.UpsertRecurringJobAsync(new RecurringJobRecord
      {
         RecurringJobId = "rec-allow-concurrent",
         CronExpression = "@every 35ms",
         JobType = "overlap.concurrent",
         OverlapPolicy = OverlapPolicy.AllowConcurrent,
         NextRunAtUtc = now.AddMilliseconds(-5)
      }, ct);

      await worker.StartAsync(ct);
      await scheduler.StartAsync(ct);

      await fireOnceDone.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
      await cappedReachedThree.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
      await reachedConcurrentTwo.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);

      // Wait briefly to confirm no extra runs fire for Skip / FireOnceNow / Capped.
      await Task.Delay(150, ct);

      var skipRec = await scheduler.Storage.GetRecurringJobAsync("rec-skip", ct);
      await Assert.That(skipRec).IsNotNull();
      await Assert.That(skipRec!.NextRunAtUtc!.Value).IsGreaterThan(DateTimeOffset.UtcNow);
      await Assert.That(Volatile.Read(ref skipRuns)).IsEqualTo(0);

      await Assert.That(Volatile.Read(ref fireOnceRuns)).IsEqualTo(1);
      await Assert.That(Volatile.Read(ref cappedRuns)).IsEqualTo(3);
      await Assert.That(Volatile.Read(ref maxObservedConcurrent)).IsGreaterThanOrEqualTo(2);
   }

   #endregion

   #region Continuation Fan-Out & Terminal Parent Edge Cases

   [Test]
   [Timeout(15000)]
   public async Task Continuations_FanOutCancelledCascadeAndEnqueuedAfterTerminalParent_BehaveAccurately(
      CancellationToken ct)
   {
      await using var harness = await BrokerHarness.StartAsync(ct);

      await using var scheduler = JobSchedulerBuilder.Create()
         .WithTickInterval(TimeSpan.FromMilliseconds(20))
         .UseTcp(harness.EndPoint)
         .Build();

      var fanOutParentFinished = 0;
      var siblingSawParentFinished = new ConcurrentDictionary<string, bool>(StringComparer.Ordinal);

      await using var worker = JobWorkerBuilder.Create()
         .WithWorkerId("worker-cont-edges")
         .WithMaxConcurrency(4)
         .RegisterHandler<string>("fanout.parent", async (_, handlerCt) =>
         {
            await Task.Delay(80, handlerCt);
            Volatile.Write(ref fanOutParentFinished, 1);
         })
         .RegisterHandler<string>("fanout.child", (ctx, _) =>
         {
            siblingSawParentFinished[ctx.Arguments] = Volatile.Read(ref fanOutParentFinished) == 1;
            return ValueTask.CompletedTask;
         })
         .RegisterHandler<string>("term.fail", (_, _) => throw new InvalidOperationException("fail-now"))
         .RegisterHandler<string>("term.ok", (_, _) => ValueTask.CompletedTask)
         .UseTcp(harness.EndPoint)
         .Build();

      await using var client = JobClientBuilder.Create()
         .UseTcp(harness.EndPoint)
         .Build();

      await scheduler.StartAsync(ct);
      await worker.StartAsync(ct);
      await client.ConnectAsync(ct);

      // 1. True fan-out: 1 parent -> 3 sibling children all unlock after parent succeeds.
      var fanParent = await client.EnqueueAsync("fanout.parent", "root", ct: ct);
      var sibA = await client.EnqueueContinuationAsync(fanParent.Success!.JobId, "fanout.child", "sib-a", ct: ct);
      var sibB = await client.EnqueueContinuationAsync(fanParent.Success.JobId, "fanout.child", "sib-b", ct: ct);
      var sibC = await client.EnqueueContinuationAsync(fanParent.Success.JobId, "fanout.child", "sib-c", ct: ct);

      var sibResults = await Task.WhenAll(
         client.WaitForJobCompletionAsync(sibA.Success!.JobId, TimeSpan.FromSeconds(5), ct),
         client.WaitForJobCompletionAsync(sibB.Success!.JobId, TimeSpan.FromSeconds(5), ct),
         client.WaitForJobCompletionAsync(sibC.Success!.JobId, TimeSpan.FromSeconds(5), ct));

      foreach (var r in sibResults)
      {
         await Assert.That(r.Failed).IsFalse();
         await Assert.That(r.Success!.Status).IsEqualTo(JobStatus.Succeeded);
      }
      await Assert.That(siblingSawParentFinished["sib-a"]).IsTrue();
      await Assert.That(siblingSawParentFinished["sib-b"]).IsTrue();
      await Assert.That(siblingSawParentFinished["sib-c"]).IsTrue();

      // 2. Cancelled parent cascades cancellation to children + grandchildren.
      var cancelParent = await client.EnqueueAsync("term.ok", "p-cancel", delay: TimeSpan.FromMinutes(10), ct: ct);
      var cancelChild = await client.EnqueueContinuationAsync(cancelParent.Success!.JobId, "term.ok", "c-cancel", ct: ct);
      var cancelGrandchild = await client.EnqueueContinuationAsync(cancelChild.Success!.JobId, "term.ok", "gc-cancel", ct: ct);

      await client.CancelJobAsync(cancelParent.Success.JobId, "cancel-root", ct: ct);

      var pComp = await client.WaitForJobCompletionAsync(cancelParent.Success.JobId, TimeSpan.FromSeconds(3), ct);
      var cComp = await client.WaitForJobCompletionAsync(cancelChild.Success.JobId, TimeSpan.FromSeconds(3), ct);
      var gcComp = await client.WaitForJobCompletionAsync(cancelGrandchild.Success!.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(pComp.Success!.Status).IsEqualTo(JobStatus.Cancelled);
      await Assert.That(cComp.Success!.Status).IsEqualTo(JobStatus.Cancelled);
      await Assert.That(gcComp.Success!.Status).IsEqualTo(JobStatus.Cancelled);

      // 3. Continuation enqueued AFTER parent already Succeeded runs immediately.
      var doneParent = await client.EnqueueAsync("term.ok", "already-done", ct: ct);
      var doneParentComp = await client.WaitForJobCompletionAsync(doneParent.Success!.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(doneParentComp.Success!.Status).IsEqualTo(JobStatus.Succeeded);

      var lateSuccessChild = await client.EnqueueContinuationAsync(doneParent.Success.JobId, "term.ok", "after-success", ct: ct);
      var lateSuccessComp = await client.WaitForJobCompletionAsync(lateSuccessChild.Success!.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(lateSuccessComp.Failed).IsFalse();
      await Assert.That(lateSuccessComp.Success!.Status).IsEqualTo(JobStatus.Succeeded);

      // 4. Continuation enqueued AFTER parent already DeadLettered transitions immediately to Cancelled.
      var dlqParent = await client.EnqueueAsync("term.fail", "already-dlq", maxAttempts: 1, ct: ct);
      var dlqParentComp = await client.WaitForJobCompletionAsync(dlqParent.Success!.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(dlqParentComp.Success!.Status).IsEqualTo(JobStatus.DeadLettered);

      var lateDlqChild = await client.EnqueueContinuationAsync(dlqParent.Success.JobId, "term.ok", "after-dlq", ct: ct);
      await Assert.That(lateDlqChild.Success!.InitialStatus).IsEqualTo(JobStatus.Cancelled);
      var lateDlqComp = await client.WaitForJobCompletionAsync(lateDlqChild.Success.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(lateDlqComp.Success!.Status).IsEqualTo(JobStatus.Cancelled);

      // 5. Continuation enqueued AFTER parent already Cancelled transitions immediately to Cancelled.
      var lateCancelledChild = await client.EnqueueContinuationAsync(cancelParent.Success.JobId, "term.ok", "after-cancel", ct: ct);
      await Assert.That(lateCancelledChild.Success!.InitialStatus).IsEqualTo(JobStatus.Cancelled);
      var lateCancelledComp = await client.WaitForJobCompletionAsync(lateCancelledChild.Success.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(lateCancelledComp.Success!.Status).IsEqualTo(JobStatus.Cancelled);
   }

   #endregion

   #region Worker Routing, Failover, Late Join & Graceful Stop

   [Test]
   [Timeout(15000)]
   public async Task WorkerRouting_SameQueueJobTypeBusyFailoverLateJoinAndGracefulStop(CancellationToken ct)
   {
      await using var harness = await BrokerHarness.StartAsync(ct);

      var crashEventCount = 0;
      await using var scheduler = JobSchedulerBuilder.Create()
         .WithTickInterval(TimeSpan.FromMilliseconds(20))
         .UseTcp(harness.EndPoint)
         .Build();
      scheduler.Events.OnWorkerCrashed.Add((_, _) =>
      {
         Interlocked.Increment(ref crashEventCount);
         return ValueTask.CompletedTask;
      });

      await using var client = JobClientBuilder.Create()
         .UseTcp(harness.EndPoint)
         .Build();

      await scheduler.StartAsync(ct);
      await client.ConnectAsync(ct);

      // 1. Late join: enqueue a job BEFORE any worker connects -> executes once matching worker joins.
      var preJoinJob = await client.EnqueueAsync("late.join.job", "waiting", queue: "late-q", ct: ct);
      await Assert.That(preJoinJob.Failed).IsFalse();
      await Task.Delay(80, ct);
      var preJoinStored = await scheduler.Storage.GetJobAsync(preJoinJob.Success!.JobId, ct);
      await Assert.That(preJoinStored!.Status).IsEqualTo(JobStatus.Enqueued);

      await using var lateWorker = JobWorkerBuilder.Create()
         .WithWorkerId("worker-late")
         .SubscribeQueue("late-q")
         .RegisterHandlerWithResult<string, string>("late.join.job", (ctx, _) => ValueTask.FromResult($"ran:{ctx.WorkerId}:{ctx.Arguments}"))
         .UseTcp(harness.EndPoint)
         .Build();
      await lateWorker.StartAsync(ct);

      var lateRes = await client.WaitForJobResultAsync<string>(preJoinJob.Success.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(lateRes.Failed).IsFalse();
      await Assert.That(lateRes.Success).IsEqualTo("ran:worker-late:waiting");

      // 2. Graceful StopAsync decrements OnlineWorkerCount without firing OnWorkerCrashed.
      await WaitUntilAsync(() => scheduler.OnlineWorkerCount >= 1, TimeSpan.FromSeconds(3), ct);
      await lateWorker.StopAsync(ct);
      await WaitUntilAsync(() => scheduler.OnlineWorkerCount == 0, TimeSpan.FromSeconds(3), ct);
      await Assert.That(scheduler.OnlineWorkerCount).IsEqualTo(0);
      await Assert.That(Volatile.Read(ref crashEventCount)).IsEqualTo(0);

      // 3. JobType routing within the SAME queue ("shared"): job.a -> workerA, job.b -> workerB.
      await using var workerA = JobWorkerBuilder.Create()
         .WithWorkerId("worker-type-a")
         .SubscribeQueue("shared")
         .RegisterHandlerWithResult<string, string>("job.a", (ctx, _) => ValueTask.FromResult(ctx.WorkerId))
         .UseTcp(harness.EndPoint)
         .Build();

      await using var workerB = JobWorkerBuilder.Create()
         .WithWorkerId("worker-type-b")
         .SubscribeQueue("shared")
         .RegisterHandlerWithResult<string, string>("job.b", (ctx, _) => ValueTask.FromResult(ctx.WorkerId))
         .UseTcp(harness.EndPoint)
         .Build();

      await workerA.StartAsync(ct);
      await workerB.StartAsync(ct);
      await WaitUntilAsync(() => scheduler.OnlineWorkerCount == 2, TimeSpan.FromSeconds(3), ct);

      var jobA = await client.EnqueueAsync("job.a", "a", queue: "shared", ct: ct);
      var jobB = await client.EnqueueAsync("job.b", "b", queue: "shared", ct: ct);
      var resA = await client.WaitForJobResultAsync<string>(jobA.Success!.JobId, TimeSpan.FromSeconds(5), ct);
      var resB = await client.WaitForJobResultAsync<string>(jobB.Success!.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(resA.Success).IsEqualTo("worker-type-a");
      await Assert.That(resB.Success).IsEqualTo("worker-type-b");

      // 4. Busy-worker failover (MaxConcurrency = 1): while Worker 1 holds job 1, job 2 routes to Worker 2 and finishes!
      var job1Started = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
      var releaseJob1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      async ValueTask<string> FailoverHandler(IJobExecutionContext<string> ctx, CancellationToken handlerCt)
      {
         if (ctx.Arguments == "hold-slot")
         {
            job1Started.TrySetResult(ctx.WorkerId);
            await releaseJob1.Task.WaitAsync(handlerCt);
         }

         return ctx.WorkerId;
      }

      await using var busyW1 = JobWorkerBuilder.Create()
         .WithWorkerId("busy-w1")
         .WithMaxConcurrency(1)
         .SubscribeQueue("busy-q")
         .RegisterHandlerWithResult<string, string>("busy.job", FailoverHandler)
         .UseTcp(harness.EndPoint)
         .Build();

      await using var busyW2 = JobWorkerBuilder.Create()
         .WithWorkerId("busy-w2")
         .WithMaxConcurrency(1)
         .SubscribeQueue("busy-q")
         .RegisterHandlerWithResult<string, string>("busy.job", FailoverHandler)
         .UseTcp(harness.EndPoint)
         .Build();

      await busyW1.StartAsync(ct);
      await busyW2.StartAsync(ct);
      await WaitUntilAsync(() => scheduler.OnlineWorkerCount == 4, TimeSpan.FromSeconds(3), ct);

      var holdEnq = await client.EnqueueAsync("busy.job", "hold-slot", queue: "busy-q", ct: ct);
      var firstWorkerId = await job1Started.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);

      var secondEnq = await client.EnqueueAsync("busy.job", "fast-job", queue: "busy-q", ct: ct);
      var secondRes = await client.WaitForJobResultAsync<string>(secondEnq.Success!.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(secondRes.Failed).IsFalse();
      await Assert.That(secondRes.Success).IsNotEqualTo(firstWorkerId);

      releaseJob1.TrySetResult();
      var firstRes = await client.WaitForJobResultAsync<string>(holdEnq.Success!.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(firstRes.Failed).IsFalse();
      await Assert.That(firstRes.Success).IsEqualTo(firstWorkerId);
   }

   #endregion

   #region Events, ExecutionContext, Timeout-With-Retry & Periodic Heartbeats

   [Test]
   [Timeout(15000)]
   public async Task EventsExecutionContextProgressClampingTimeoutRetryAndHeartbeats_WorkEndToEnd(CancellationToken ct)
   {
      await using var harness = await BrokerHarness.StartAsync(ct);

      // Scheduler events tracking.
      var schedEnqueued = new ConcurrentBag<string>();
      var schedDispatched = new ConcurrentBag<(string JobId, string WorkerId)>();
      var schedSucceeded = new ConcurrentBag<string>();

      await using var scheduler = JobSchedulerBuilder.Create()
         .WithTickInterval(TimeSpan.FromMilliseconds(20))
         .WithRetryPolicy(new RetryPolicy
         {
            MaxAttempts = 3,
            Backoff = new ConstantBackoffPolicy(TimeSpan.FromMilliseconds(30))
         })
         .UseTcp(harness.EndPoint)
         .Build();

      scheduler.Events.OnJobEnqueued.Add((ctx, _) =>
      {
         schedEnqueued.Add(ctx.Job.JobId);
         return ValueTask.CompletedTask;
      });
      scheduler.Events.OnJobDispatched.Add((ctx, _) =>
      {
         schedDispatched.Add((ctx.Job.JobId, ctx.WorkerId));
         return ValueTask.CompletedTask;
      });
      scheduler.Events.OnJobSucceeded.Add((ctx, _) =>
      {
         schedSucceeded.Add(ctx.Job.JobId);
         return ValueTask.CompletedTask;
      });

      // Worker events tracking.
      var workerStarted = new ConcurrentBag<string>();
      var workerCompleted = new ConcurrentBag<string>();
      var workerFailed = new ConcurrentBag<(string JobId, string Error)>();
      var workerCancelled = new ConcurrentBag<string>();

      // ExecutionContext + progress clamping synchronization.
      var watcherReady = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var cancelJobEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var capturedContextSummary = string.Empty;
      var capturedEmptyMetaCount = -1;
      var timeoutAttempts = 0;

      // Observer MQTT client to count periodic worker heartbeats.
      await using var hbObserver = MqttClientFactory.CreateTcp();
      var hbConnect = await hbObserver.ConnectAsync(new ConnectOptions
      {
         EndPoint = harness.EndPoint,
         ProtocolVersion = MqttProtocolVersion.V50,
         ClientIdUtf8Bytes = Encoding.UTF8.GetBytes($"hb-obs-{Guid.NewGuid():N}"),
         CleanSession = true
      }, ct);
      await Assert.That(hbConnect.Failed).IsFalse();

      var heartbeatCount = 0;
      var threeHeartbeatsObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      using var hbToken = hbObserver.AddMessageReceiveHandler((ctx, _) =>
      {
         if (ctx.Message.Topic == JobTopics.FormatWorkerHeartbeat("worker-telemetry"))
         {
            if (Interlocked.Increment(ref heartbeatCount) >= 3)
            {
               threeHeartbeatsObserved.TrySetResult();
            }
         }

         return ValueTask.CompletedTask;
      });

      var hbSub = await hbObserver.SubscribeAsync(
         SubscribeOptions.Create()
            .WithTopicFilter(JobTopics.FormatWorkerHeartbeat("worker-telemetry"), QualityOfServiceType.AtLeastOnce)
            .Build(),
         ct);
      await Assert.That(hbSub.Failed).IsFalse();

      await using var worker = JobWorkerBuilder.Create()
         .WithWorkerId("worker-telemetry")
         .WithHeartbeatInterval(TimeSpan.FromMilliseconds(50))
         .SubscribeQueue("obs-q")
         .RegisterHandler<string>("ctx.progress", async (ctx, handlerCt) =>
         {
            capturedContextSummary =
               $"{ctx.JobId}|{ctx.JobType}|{ctx.Queue}|{ctx.Attempt}|{ctx.MaxAttempts}|{ctx.WorkerId}|{ctx.Arguments}|{ctx.Metadata["env"]}";
            await watcherReady.Task.WaitAsync(handlerCt);
            await ctx.ReportProgressAsync(-25, "underflow", handlerCt);
            await Task.Delay(30, handlerCt);
            await ctx.ReportProgressAsync(200, "overflow", handlerCt);
            await Task.Delay(30, handlerCt);
         })
         .RegisterHandler<string>("ctx.empty.meta", (ctx, _) =>
         {
            capturedEmptyMetaCount = ctx.Metadata.Count;
            return ValueTask.CompletedTask;
         })
         .RegisterHandlerWithResult<string, int>("timeout.retry", async (ctx, handlerCt) =>
         {
            var attempt = Interlocked.Increment(ref timeoutAttempts);
            if (attempt == 1)
            {
               await Task.Delay(TimeSpan.FromSeconds(5), handlerCt);
            }

            return ctx.Attempt;
         })
         .RegisterHandler<string>("cancel.event.job", async (_, handlerCt) =>
         {
            cancelJobEntered.TrySetResult();
            await Task.Delay(TimeSpan.FromSeconds(20), handlerCt);
         })
         .UseTcp(harness.EndPoint)
         .Build();

      worker.Events.OnJobStarted.Add((ctx, _) =>
      {
         workerStarted.Add(ctx.JobId);
         return ValueTask.CompletedTask;
      });
      worker.Events.OnJobCompleted.Add((ctx, _) =>
      {
         workerCompleted.Add(ctx.JobId);
         return ValueTask.CompletedTask;
      });
      worker.Events.OnJobFailed.Add((ctx, _) =>
      {
         workerFailed.Add((ctx.JobId, ctx.ErrorMessage));
         return ValueTask.CompletedTask;
      });
      worker.Events.OnJobCancelled.Add((ctx, _) =>
      {
         workerCancelled.Add(ctx.JobId);
         return ValueTask.CompletedTask;
      });

      await using var client = JobClientBuilder.Create()
         .UseTcp(harness.EndPoint)
         .Build();

      await scheduler.StartAsync(ct);
      await worker.StartAsync(ct);
      await client.ConnectAsync(ct);

      // 1. Periodic worker heartbeat loop (HeartbeatInterval = 50ms -> >= 3 heartbeats).
      await threeHeartbeatsObserved.Task.WaitAsync(TimeSpan.FromSeconds(3), ct);
      await Assert.That(Volatile.Read(ref heartbeatCount)).IsGreaterThanOrEqualTo(3);

      // 2. IJobExecutionContext properties + ReportProgressAsync clamping (-25 -> 0, 200 -> 100).
      var ctxJobId = $"ctx-job-{Guid.NewGuid():N}";
      var observedProgress = new List<(string? Message, int Percent)>();
      var watchTask = Task.Run(async () =>
      {
         await foreach (var update in client.WatchJobStatusAsync(ctxJobId, stopOnTerminal: true, ct))
         {
            if (update.Message is "underflow" or "overflow")
            {
               observedProgress.Add((update.Message, update.ProgressPercent));
            }
         }
      }, ct);

      // Allow MQTT subscription to register before releasing progress calls.
      var ctxEnq = await client.EnqueueAsync(
         "ctx.progress",
         "payload-val",
         queue: "obs-q",
         maxAttempts: 4,
         metadata: new Dictionary<string, string> { ["env"] = "staging" },
         jobId: ctxJobId,
         ct: ct);
      await Assert.That(ctxEnq.Failed).IsFalse();

      await Task.Delay(80, ct);
      watcherReady.TrySetResult();
      await watchTask.WaitAsync(TimeSpan.FromSeconds(5), ct);

      await Assert.That(capturedContextSummary)
         .IsEqualTo($"{ctxJobId}|ctx.progress|obs-q|1|4|worker-telemetry|payload-val|staging");
      await Assert.That(observedProgress.Any(p => p.Message == "underflow" && p.Percent == 0)).IsTrue();
      await Assert.That(observedProgress.Any(p => p.Message == "overflow" && p.Percent == 100)).IsTrue();

      // Empty metadata defaults cleanly to empty read-only dictionary.
      var emptyMetaEnq = await client.EnqueueAsync("ctx.empty.meta", "x", queue: "obs-q", ct: ct);
      await client.WaitForJobCompletionAsync(emptyMetaEnq.Success!.JobId, TimeSpan.FromSeconds(3), ct);
      await Assert.That(capturedEmptyMetaCount).IsEqualTo(0);

      // 3. Timeout with retry (maxAttempts: 2) -> fails attempt 1 with timeout, succeeds on attempt 2!
      var timeoutEnq = await client.EnqueueAsync(
         "timeout.retry",
         "retry-me",
         queue: "obs-q",
         maxAttempts: 2,
         timeout: TimeSpan.FromMilliseconds(80),
         ct: ct);
      var timeoutRetryResult = await client.WaitForJobResultAsync<int>(timeoutEnq.Success!.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(timeoutRetryResult.Failed).IsFalse();
      await Assert.That(timeoutRetryResult.Success).IsEqualTo(2);

      // 4. Cooperative cancellation fires worker OnJobCancelled.
      var cancelEnq = await client.EnqueueAsync("cancel.event.job", "cancel-me", queue: "obs-q", ct: ct);
      await cancelJobEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
      await client.CancelJobAsync(cancelEnq.Success!.JobId, "stop-now", ct: ct);
      var cancelComp = await client.WaitForJobCompletionAsync(cancelEnq.Success.JobId, TimeSpan.FromSeconds(5), ct);
      await Assert.That(cancelComp.Success!.Status).IsEqualTo(JobStatus.Cancelled);

      // Wait briefly for worker event handlers to settle.
      await WaitUntilAsync(() => workerCancelled.Contains(cancelEnq.Success.JobId), TimeSpan.FromSeconds(2), ct);

      // Verify scheduler & worker events all fired accurately.
      await Assert.That(schedEnqueued).Contains(ctxJobId);
      await Assert.That(schedDispatched.Any(d => d.JobId == ctxJobId && d.WorkerId == "worker-telemetry")).IsTrue();
      await Assert.That(schedSucceeded).Contains(ctxJobId);

      await Assert.That(workerStarted).Contains(ctxJobId);
      await Assert.That(workerCompleted).Contains(ctxJobId);
      await Assert.That(workerFailed.Any(f => f.JobId == timeoutEnq.Success.JobId && f.Error.Contains("timed out"))).IsTrue();
      await Assert.That(workerCancelled).Contains(cancelEnq.Success.JobId);
   }

   #endregion

   #region Direct Scheduler API, Lifecycle Idempotency, Default Queue & Builder Guards

   [Test]
   [Timeout(15000)]
   public async Task DirectSchedulerApiLifecycleEdgesClearedQueuesAndBuilderGuards_BehaveAccurately(CancellationToken ct)
   {
      await using var harness = await BrokerHarness.StartAsync(ct);

      // 1. Unconnected StartAsync without EndPoint fails cleanly on both JobScheduler and JobWorker.
      await using (var noEpScheduler = JobSchedulerBuilder.Create().Build())
      {
         var startFail = await noEpScheduler.StartAsync(ct);
         await Assert.That(startFail.Failed).IsTrue();
         // StopAsync before ever starting is a safe no-op.
         await noEpScheduler.StopAsync(ct);
      }

      await using (var noEpWorker = JobWorkerBuilder.Create().Build())
      {
         var startFail = await noEpWorker.StartAsync(ct);
         await Assert.That(startFail.Failed).IsTrue();
         await noEpWorker.StopAsync(ct);
      }

      // 2. Direct scheduler API + double StartAsync/StopAsync idempotency + cleared Options.Queues defaulting to ["default"].
      var storage = new InMemoryJobStorage();
      await using var scheduler = JobSchedulerBuilder.Create()
         .WithTickInterval(TimeSpan.FromMilliseconds(20))
         .UseStorage(storage)
         .UseTcp(harness.EndPoint)
         .Build();

      var start1 = await scheduler.StartAsync(ct);
      var start2 = await scheduler.StartAsync(ct);
      await Assert.That(start1.Failed).IsFalse();
      await Assert.That(start2.Failed).IsFalse();

      // Empty JobType rejected.
      var badEnqueue = await scheduler.EnqueueAsync(new EnqueueJobRequest { JobType = "   " }, ct);
      await Assert.That(badEnqueue.Accepted).IsFalse();
      await Assert.That(badEnqueue.ErrorMessage).IsNotNull();

      // Custom JobId preserved & MaxAttempts <= 0 clamped to 1.
      var customId = $"custom-direct-{Guid.NewGuid():N}";
      var customEnqueue = await scheduler.EnqueueAsync(new EnqueueJobRequest
      {
         JobId = customId,
         JobType = "direct.echo",
         Queue = "default",
         Payload = JsonJobPayloadSerializer.Default.Serialize("direct-payload"),
         MaxAttempts = -5
      }, ct);
      await Assert.That(customEnqueue.Accepted).IsTrue();
      await Assert.That(customEnqueue.JobId).IsEqualTo(customId);

      var storedDirect = await storage.GetJobAsync(customId, ct);
      await Assert.That(storedDirect).IsNotNull();
      await Assert.That(storedDirect!.MaxAttempts).IsEqualTo(1);

      // Direct ScheduleRecurringAsync: invalid cron rejected; updating existing RecurringJobId replaces in-place.
      var badRecurring = await scheduler.ScheduleRecurringAsync(new ScheduleRecurringJobRequest
      {
         RecurringJobId = "direct-rec",
         CronExpression = "invalid",
         JobType = "direct.echo"
      }, ct);
      await Assert.That(badRecurring.Accepted).IsFalse();

      var recV1 = await scheduler.ScheduleRecurringAsync(new ScheduleRecurringJobRequest
      {
         RecurringJobId = "direct-rec",
         CronExpression = "@hourly",
         JobType = "direct.v1",
         Queue = "q1",
         MaxAttempts = 0
      }, ct);
      await Assert.That(recV1.Accepted).IsTrue();
      await Assert.That(storage.RecurringJobCount).IsEqualTo(1);

      var recV2 = await scheduler.ScheduleRecurringAsync(new ScheduleRecurringJobRequest
      {
         RecurringJobId = "direct-rec",
         CronExpression = "@daily",
         JobType = "direct.v2",
         Queue = "q2",
         MaxAttempts = 4
      }, ct);
      await Assert.That(recV2.Accepted).IsTrue();
      await Assert.That(storage.RecurringJobCount).IsEqualTo(1);

      var updatedRec = await storage.GetRecurringJobAsync("direct-rec", ct);
      await Assert.That(updatedRec!.CronExpression).IsEqualTo("@daily");
      await Assert.That(updatedRec.JobType).IsEqualTo("direct.v2");
      await Assert.That(updatedRec.Queue).IsEqualTo("q2");
      await Assert.That(updatedRec.MaxAttempts).IsEqualTo(4);

      // Worker with cleared Options.Queues defaults to ["default"] upon StartAsync and processes direct-payload!
      var directHandled = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
      await using var worker = JobWorkerBuilder.Create()
         .WithWorkerId("worker-cleared-queues")
         .RegisterHandler<string>("direct.echo", (ctx, _) =>
         {
            directHandled.TrySetResult(ctx.Arguments);
            return ValueTask.CompletedTask;
         })
         .UseTcp(harness.EndPoint)
         .Build();

      worker.Options.Queues.Clear();
      await Assert.That(worker.Options.Queues.Count).IsEqualTo(0);

      var wStart1 = await worker.StartAsync(ct);
      var wStart2 = await worker.StartAsync(ct);
      await Assert.That(wStart1.Failed).IsFalse();
      await Assert.That(wStart2.Failed).IsFalse();
      await Assert.That(worker.Options.Queues).Contains("default");

      var handledValue = await directHandled.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
      await Assert.That(handledValue).IsEqualTo("direct-payload");

      // Double StopAsync idempotency on both Worker and Scheduler.
      await worker.StopAsync(ct);
      await worker.StopAsync(ct);
      await scheduler.StopAsync(ct);
      await scheduler.StopAsync(ct);
   }

   [Test]
   public async Task Builders_ValidationGuards_ThrowExpectedExceptionsAcrossClientSchedulerAndWorkerBuilders()
   {
      var ep = new IPEndPoint(IPAddress.Loopback, 1883);

      // JobClientBuilder guards
      await Assert.That(() => JobClientBuilder.Create().WithClientId("")).Throws<ArgumentException>();
      await Assert.That(() => JobClientBuilder.Create().WithClientId("   ")).Throws<ArgumentException>();
      await Assert.That(() => JobClientBuilder.Create().WithSerializer(null!)).Throws<ArgumentNullException>();
      await Assert.That(() => JobClientBuilder.Create().UseTransport(null!, ep)).Throws<ArgumentNullException>();
      await Assert.That(() => JobClientBuilder.Create().UseMqttClient(null!)).Throws<ArgumentNullException>();

      // JobSchedulerBuilder guards
      await Assert.That(() => JobSchedulerBuilder.Create().WithSchedulerId("")).Throws<ArgumentException>();
      await Assert.That(() => JobSchedulerBuilder.Create().WithSchedulerId("   ")).Throws<ArgumentException>();
      await Assert.That(() => JobSchedulerBuilder.Create().WithTickInterval(TimeSpan.Zero)).Throws<ArgumentOutOfRangeException>();
      await Assert.That(() => JobSchedulerBuilder.Create().WithTickInterval(TimeSpan.FromMilliseconds(-5))).Throws<ArgumentOutOfRangeException>();
      await Assert.That(() => JobSchedulerBuilder.Create().WithDispatchBatchSize(0)).Throws<ArgumentOutOfRangeException>();
      await Assert.That(() => JobSchedulerBuilder.Create().WithRetryPolicy(null!)).Throws<ArgumentNullException>();
      await Assert.That(() => JobSchedulerBuilder.Create().WithSerializer(null!)).Throws<ArgumentNullException>();
      await Assert.That(() => JobSchedulerBuilder.Create().UseStorage(null!)).Throws<ArgumentNullException>();
      await Assert.That(() => JobSchedulerBuilder.Create().UseTransport(null!, ep)).Throws<ArgumentNullException>();
      await Assert.That(() => JobSchedulerBuilder.Create().UseMqttClient(null!)).Throws<ArgumentNullException>();

      // JobWorkerBuilder guards
      var voidHandler = new EdgePlainParameterlessHandler();
      var resHandler = new EdgeGeneratedResultHandler();

      await Assert.That(() => JobWorkerBuilder.Create().WithWorkerId("")).Throws<ArgumentException>();
      await Assert.That(() => JobWorkerBuilder.Create().WithWorkerId("   ")).Throws<ArgumentException>();
      await Assert.That(() => JobWorkerBuilder.Create().WithMaxConcurrency(0)).Throws<ArgumentOutOfRangeException>();
      await Assert.That(() => JobWorkerBuilder.Create().WithSerializer(null!)).Throws<ArgumentNullException>();
      await Assert.That(() => JobWorkerBuilder.Create().RegisterHandler<string>("", voidHandler)).Throws<ArgumentException>();
      await Assert.That(() => JobWorkerBuilder.Create().RegisterHandler<string>("j", (IJobHandler<string>)null!)).Throws<ArgumentNullException>();
      await Assert.That(() => JobWorkerBuilder.Create().RegisterHandler<string>("", (_, _) => ValueTask.CompletedTask)).Throws<ArgumentException>();
      await Assert.That(() => JobWorkerBuilder.Create().RegisterHandler<string>("j", (Func<IJobExecutionContext<string>, CancellationToken, ValueTask>)null!))
         .Throws<ArgumentNullException>();
      await Assert.That(() => JobWorkerBuilder.Create().RegisterGeneratedHandler<EdgeGeneratedVoidInstanceHandler, string>(null!))
         .Throws<ArgumentNullException>();
      await Assert.That(() => JobWorkerBuilder.Create().RegisterHandlerWithResult<EdgeCalcArgs, EdgeCalcResult>("", resHandler))
         .Throws<ArgumentException>();
      await Assert.That(() => JobWorkerBuilder.Create().RegisterHandlerWithResult<EdgeCalcArgs, EdgeCalcResult>("j", (IJobHandlerWithResult<EdgeCalcArgs, EdgeCalcResult>)null!))
         .Throws<ArgumentNullException>();
      await Assert.That(() => JobWorkerBuilder.Create().RegisterHandlerWithResult<string, string>("", (_, _) => ValueTask.FromResult("x")))
         .Throws<ArgumentException>();
      await Assert.That(() => JobWorkerBuilder.Create().RegisterHandlerWithResult<string, string>("j", (Func<IJobExecutionContext<string>, CancellationToken, ValueTask<string>>)null!))
         .Throws<ArgumentNullException>();
      await Assert.That(() => JobWorkerBuilder.Create().RegisterGeneratedHandlerWithResult<EdgeGeneratedResultHandler, EdgeCalcArgs, EdgeCalcResult>(null!))
         .Throws<ArgumentNullException>();
      await Assert.That(() => JobWorkerBuilder.Create().UseTransport(null!, ep)).Throws<ArgumentNullException>();
      await Assert.That(() => JobWorkerBuilder.Create().UseMqttClient(null!)).Throws<ArgumentNullException>();

      // Constructor null guards on JobClient & JobScheduler.
      await Assert.That(() => new JobClient(null!)).Throws<ArgumentNullException>();
      await Assert.That(() => new JobScheduler(null!, new InMemoryJobStorage())).Throws<ArgumentNullException>();
      await using var dummyMqtt = MqttClientFactory.Create(new MemoryNetworkClient(new MemoryTransportOptions()));
      await Assert.That(() => new JobScheduler(dummyMqtt, null!)).Throws<ArgumentNullException>();
   }

   #endregion

   #region Helpers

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

   private sealed class BrokerHarness(MqttServer broker, IPEndPoint endPoint) : IAsyncDisposable
   {
      public IPEndPoint EndPoint { get; } = endPoint;

      public static async Task<BrokerHarness> StartAsync(CancellationToken ct)
      {
         var port = GetFreeTcpPort();
         var endPoint = new IPEndPoint(IPAddress.Loopback, port);
         var broker = MqttServerFactory.CreateBuilder()
            .WithDefaultClientIdGenerator()
            .UseTcp(port)
            .Build();
         await broker.StartAsync();
         return new BrokerHarness(broker, endPoint);
      }

      private static int GetFreeTcpPort()
      {
         using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
         socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
         return ((IPEndPoint)socket.LocalEndPoint!).Port;
      }

      public async ValueTask DisposeAsync()
      {
         await broker.StopAsync();
         await broker.DisposeAsync();
      }
   }

   #endregion
}
