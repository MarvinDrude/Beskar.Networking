using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json;
using Beskar.Jobs.Common.Enums;
using Beskar.Jobs.Common.Models;
using Beskar.Jobs.Common.Scheduling;
using Beskar.Jobs.Common.Serialization;
using Beskar.Jobs.Common.Storage;
using Beskar.Jobs.Common.Telemetry;
using Beskar.Networking.Abstractions.Interfaces.Misc;

namespace Beskar.Jobs.Tests;

[NotInParallel]
public sealed class JobsCommonAndCronEdgeTests
{
   #region CronSchedule Edge Cases

   [Test]
   public async Task CronSchedule_FromInterval_ValidAndNonPositiveGuards()
   {
      var schedule = CronSchedule.FromInterval(TimeSpan.FromMilliseconds(350));
      var now = new DateTimeOffset(2026, 7, 1, 10, 0, 0, TimeSpan.Zero);

      await Assert.That(schedule.IsInterval).IsTrue();
      await Assert.That(schedule.Interval).IsEqualTo(TimeSpan.FromMilliseconds(350));
      await Assert.That(schedule.IsMatch(now)).IsTrue();
      await Assert.That(schedule.GetNextOccurrence(now, inclusive: true)).IsEqualTo(now);
      await Assert.That(schedule.GetNextOccurrence(now, inclusive: false)).IsEqualTo(now.AddMilliseconds(350));

      await Assert.That(() => CronSchedule.FromInterval(TimeSpan.Zero)).Throws<ArgumentOutOfRangeException>();
      await Assert.That(() => CronSchedule.FromInterval(TimeSpan.FromMilliseconds(-1))).Throws<ArgumentOutOfRangeException>();
   }

   [Test]
   [Arguments("")]
   [Arguments("invalid-cron")]
   [Arguments("* * *")]
   [Arguments("@nonexistent")]
   public async Task CronSchedule_ParseInvalid_ThrowsFormatException(string expression)
   {
      await Assert.That(() => CronSchedule.Parse(expression)).Throws<FormatException>();
   }

   [Test]
   public async Task CronSchedule_WeeklyAndEveryMinutesDaysTimeSpanFallback_EvaluateAccurately()
   {
      var weekly = CronSchedule.Parse("@weekly");
      await Assert.That(weekly.IsDayOfMonthWildcard).IsTrue();
      await Assert.That(weekly.IsDayOfWeekWildcard).IsFalse();

      // 2026-10-14 is Wednesday; next Sunday is 2026-10-18 00:00:00Z.
      var wednesday = new DateTimeOffset(2026, 10, 14, 12, 30, 0, TimeSpan.Zero);
      var sundayMidnight = new DateTimeOffset(2026, 10, 18, 0, 0, 0, TimeSpan.Zero);
      await Assert.That(weekly.GetNextOccurrence(wednesday)).IsEqualTo(sundayMidnight);
      await Assert.That(weekly.IsMatch(sundayMidnight)).IsTrue();
      await Assert.That(weekly.IsMatch(wednesday)).IsFalse();

      var everyMinutes = CronSchedule.Parse("@every 5m");
      await Assert.That(everyMinutes.Interval).IsEqualTo(TimeSpan.FromMinutes(5));

      var everyDays = CronSchedule.Parse("@every 2d");
      await Assert.That(everyDays.Interval).IsEqualTo(TimeSpan.FromDays(2));

      var everyTimeSpanFallback = CronSchedule.Parse("@every 00:01:30");
      await Assert.That(everyTimeSpanFallback.IsInterval).IsTrue();
      await Assert.That(everyTimeSpanFallback.Interval).IsEqualTo(TimeSpan.FromSeconds(90));
      await Assert.That(everyTimeSpanFallback.GetNextOccurrence(wednesday)).IsEqualTo(wednesday.AddSeconds(90));
   }

   [Test]
   public async Task CronSchedule_QuestionMarkWildcard_SetsWildcardFlagsAndEvaluatesCorrectly()
   {
      var domWildcard = CronSchedule.Parse("0 0 ? * MON");
      await Assert.That(domWildcard.IsDayOfMonthWildcard).IsTrue();
      await Assert.That(domWildcard.IsDayOfWeekWildcard).IsFalse();

      var dowWildcard = CronSchedule.Parse("0 0 15 * ?");
      await Assert.That(dowWildcard.IsDayOfMonthWildcard).IsFalse();
      await Assert.That(dowWildcard.IsDayOfWeekWildcard).IsTrue();

      // 2026-10-14 is Wednesday -> next Monday is 2026-10-19; next 15th is 2026-10-15.
      var wed = new DateTimeOffset(2026, 10, 14, 12, 0, 0, TimeSpan.Zero);
      await Assert.That(domWildcard.GetNextOccurrence(wed))
         .IsEqualTo(new DateTimeOffset(2026, 10, 19, 0, 0, 0, TimeSpan.Zero));
      await Assert.That(dowWildcard.GetNextOccurrence(wed))
         .IsEqualTo(new DateTimeOffset(2026, 10, 15, 0, 0, 0, TimeSpan.Zero));
   }

   [Test]
   public async Task CronSchedule_AllTwelveMonthsAndSevenWeekdays_ParseCaseInsensitivelyToExactBits()
   {
      var months = new[]
      {
         ("JAN", 1), ("feb", 2), ("Mar", 3), ("APR", 4), ("may", 5), ("Jun", 6),
         ("JUL", 7), ("aug", 8), ("Sep", 9), ("OCT", 10), ("nov", 11), ("Dec", 12)
      };

      foreach (var (name, monthNum) in months)
      {
         var sched = CronSchedule.Parse($"0 0 1 {name} *");
         await Assert.That(sched.MonthsMask).IsEqualTo((ushort)(1 << monthNum));
      }

      var weekdays = new[]
      {
         ("SUN", 0), ("mon", 1), ("Tue", 2), ("WED", 3), ("thu", 4), ("Fri", 5), ("SAT", 6)
      };

      foreach (var (name, dowNum) in weekdays)
      {
         var sched = CronSchedule.Parse($"0 0 * * {name}");
         await Assert.That(sched.DaysOfWeekMask).IsEqualTo((byte)(1 << dowNum));
      }
   }

   [Test]
   public async Task CronSchedule_NonUtcOffsetSubSecondTruncationImpossibleDateDefaultAndEquality_WorkAccurately()
   {
      // Non-UTC DateTimeOffset conversion: 14:00+02:00 == 12:00:00 UTC.
      var noonUtcSchedule = CronSchedule.Parse("0 12 * * *");
      var nonUtcMatch = new DateTimeOffset(2026, 6, 15, 14, 0, 0, TimeSpan.FromHours(2));
      var nonUtcBefore = new DateTimeOffset(2026, 6, 15, 13, 30, 0, TimeSpan.FromHours(2)); // 11:30 UTC

      await Assert.That(noonUtcSchedule.IsMatch(nonUtcMatch)).IsTrue();
      await Assert.That(noonUtcSchedule.GetNextOccurrence(nonUtcBefore))
         .IsEqualTo(new DateTimeOffset(2026, 6, 15, 12, 0, 0, TimeSpan.Zero));

      // Sub-second truncation with inclusive: true -> non-zero milliseconds advance to next occurrence.
      var second10 = CronSchedule.Parse("10 * * * * *");
      var exact = new DateTimeOffset(2026, 6, 15, 12, 0, 10, 0, TimeSpan.Zero);
      var withSubSeconds = new DateTimeOffset(2026, 6, 15, 12, 0, 10, 250, TimeSpan.Zero);

      await Assert.That(second10.GetNextOccurrence(exact, inclusive: true)).IsEqualTo(exact);
      await Assert.That(second10.GetNextOccurrence(withSubSeconds, inclusive: true))
         .IsEqualTo(new DateTimeOffset(2026, 6, 15, 12, 1, 10, TimeSpan.Zero));

      // Impossible calendar date (Feb 31) returns null.
      var feb31 = CronSchedule.Parse("0 0 31 FEB *");
      await Assert.That(feb31.GetNextOccurrence(exact)).IsNull();

      // Default struct returns null.
      CronSchedule emptySchedule = default;
      await Assert.That(emptySchedule.GetNextOccurrence(exact)).IsNull();

      // Equals(object) & GetHashCode() contract.
      var a = CronSchedule.Parse("0 12 * * MON");
      var b = CronSchedule.Parse("0 12 * * 1");
      var c = CronSchedule.Parse("0 13 * * MON");
      var intervalA = CronSchedule.FromInterval(TimeSpan.FromSeconds(10));
      var intervalB = CronSchedule.Parse("@every 10s");

      await Assert.That(a.Equals((object)b)).IsTrue();
      await Assert.That(a.GetHashCode()).IsEqualTo(b.GetHashCode());
      await Assert.That(a.Equals((object)c)).IsFalse();
      await Assert.That(a.Equals((object?)null)).IsFalse();
      await Assert.That(a.Equals("not-a-cron")).IsFalse();
      await Assert.That(intervalA.Equals((object)intervalB)).IsTrue();
      await Assert.That(intervalA.GetHashCode()).IsEqualTo(intervalB.GetHashCode());
   }

   #endregion

   #region JobStatus & JobStatusUpdate

   [Test]
   [Arguments(JobStatus.Scheduled, false)]
   [Arguments(JobStatus.Enqueued, false)]
   [Arguments(JobStatus.Dispatching, false)]
   [Arguments(JobStatus.Running, false)]
   [Arguments(JobStatus.AwaitingRetry, false)]
   [Arguments(JobStatus.Succeeded, true)]
   [Arguments(JobStatus.Failed, true)]
   [Arguments(JobStatus.Cancelled, true)]
   [Arguments(JobStatus.DeadLettered, true)]
   public async Task JobStatus_IsTerminal_MatchesExpectedForAllNineValues(JobStatus status, bool expectedTerminal)
   {
      await Assert.That(status.IsTerminal()).IsEqualTo(expectedTerminal);

      var update = new JobStatusUpdate
      {
         JobId = "job-status-check",
         JobType = "test.type",
         Status = status
      };
      await Assert.That(update.IsTerminal).IsEqualTo(expectedTerminal);
   }

   #endregion

   #region InMemoryJobStorage Edge Cases

   [Test]
   public async Task InMemoryJobStorage_UpsertVersionBumpClaimOrderingAwaitingRetryAndGuards_WorkAccurately()
   {
      var storage = new InMemoryJobStorage();
      var now = DateTimeOffset.UtcNow;

      // UpsertJobAsync version bump on existing job.
      await storage.UpsertJobAsync(new JobInstanceRecord { JobId = "v-job", JobType = "t", Version = 1 });
      await storage.UpsertJobAsync(new JobInstanceRecord { JobId = "v-job", JobType = "t", Version = 1 });
      var v2 = await storage.GetJobAsync("v-job");
      await Assert.That(v2!.Version).IsEqualTo(2L);

      await storage.UpsertJobAsync(new JobInstanceRecord { JobId = "v-job", JobType = "t", Version = 10 });
      var v10 = await storage.GetJobAsync("v-job");
      await Assert.That(v10!.Version).IsEqualTo(10L);

      await storage.UpsertJobAsync(new JobInstanceRecord { JobId = "v-job", JobType = "t", Version = 0 });
      var v11 = await storage.GetJobAsync("v-job");
      await Assert.That(v11!.Version).IsEqualTo(11L);

      // Fresh storage for ClaimDueJobsAsync ordering & AwaitingRetry tests.
      var claimStorage = new InMemoryJobStorage();
      await claimStorage.UpsertJobAsync(new JobInstanceRecord
      {
         JobId = "due-late",
         JobType = "t",
         Status = JobStatus.Enqueued,
         ScheduledAtUtc = now.AddSeconds(-1)
      });
      await claimStorage.UpsertJobAsync(new JobInstanceRecord
      {
         JobId = "due-retry-earliest",
         JobType = "t",
         Status = JobStatus.AwaitingRetry,
         ScheduledAtUtc = now.AddSeconds(-20)
      });
      await claimStorage.UpsertJobAsync(new JobInstanceRecord
      {
         JobId = "due-mid",
         JobType = "t",
         Status = JobStatus.Enqueued,
         ScheduledAtUtc = now.AddSeconds(-10)
      });
      await claimStorage.UpsertJobAsync(new JobInstanceRecord
      {
         JobId = "future-retry",
         JobType = "t",
         Status = JobStatus.AwaitingRetry,
         ScheduledAtUtc = now.AddMinutes(5)
      });

      // maxBatchSize <= 0 returns empty without claiming anything.
      await Assert.That((await claimStorage.ClaimDueJobsAsync(now, 0, TimeSpan.FromSeconds(10))).Count).IsEqualTo(0);
      await Assert.That((await claimStorage.ClaimDueJobsAsync(now, -5, TimeSpan.FromSeconds(10))).Count).IsEqualTo(0);

      // Claim 2 -> must return earliest two in strict ScheduledAtUtc ascending order (including AwaitingRetry).
      var batch = await claimStorage.ClaimDueJobsAsync(now, maxBatchSize: 2, lockDuration: TimeSpan.FromSeconds(10));
      await Assert.That(batch.Count).IsEqualTo(2);
      await Assert.That(batch[0].JobId).IsEqualTo("due-retry-earliest");
      await Assert.That(batch[1].JobId).IsEqualTo("due-mid");
      await Assert.That((await claimStorage.GetJobAsync("due-late"))!.Status).IsEqualTo(JobStatus.Enqueued);
      await Assert.That((await claimStorage.GetJobAsync("future-retry"))!.Status).IsEqualTo(JobStatus.AwaitingRetry);
   }

   [Test]
   public async Task InMemoryJobStorage_ActiveWorkerContinuationsPruningAndRecurringClone_HandleEdgeCases()
   {
      var storage = new InMemoryJobStorage();
      var now = DateTimeOffset.UtcNow;

      // Active worker query includes Dispatching AND Running, handles empty workerId.
      await storage.UpsertJobAsync(new JobInstanceRecord
      {
         JobId = "w-disp",
         JobType = "t",
         Status = JobStatus.Dispatching,
         AssignedWorkerId = "w-1"
      });
      await storage.UpsertJobAsync(new JobInstanceRecord
      {
         JobId = "w-run",
         JobType = "t",
         Status = JobStatus.Running,
         AssignedWorkerId = "w-1"
      });
      await storage.UpsertJobAsync(new JobInstanceRecord
      {
         JobId = "w-enq",
         JobType = "t",
         Status = JobStatus.Enqueued,
         AssignedWorkerId = "w-1"
      });

      var w1Jobs = await storage.GetActiveJobsByWorkerAsync("w-1");
      await Assert.That(w1Jobs.Count).IsEqualTo(2);
      await Assert.That(w1Jobs.Select(j => j.JobId)).Contains("w-disp");
      await Assert.That(w1Jobs.Select(j => j.JobId)).Contains("w-run");
      await Assert.That((await storage.GetActiveJobsByWorkerAsync("")).Count).IsEqualTo(0);
      await Assert.That((await storage.GetActiveJobsByWorkerAsync("   ")).Count).IsEqualTo(0);

      // Continuation query ignores non-Scheduled children & empty parentJobId.
      await storage.UpsertJobAsync(new JobInstanceRecord { JobId = "c-sched", JobType = "t", Status = JobStatus.Scheduled, ParentJobId = "p-1" });
      await storage.UpsertJobAsync(new JobInstanceRecord { JobId = "c-enq", JobType = "t", Status = JobStatus.Enqueued, ParentJobId = "p-1" });
      await storage.UpsertJobAsync(new JobInstanceRecord { JobId = "c-cancel", JobType = "t", Status = JobStatus.Cancelled, ParentJobId = "p-1" });

      var children = await storage.GetContinuationJobsAsync("p-1");
      await Assert.That(children.Count).IsEqualTo(1);
      await Assert.That(children[0].JobId).IsEqualTo("c-sched");
      await Assert.That((await storage.GetContinuationJobsAsync("")).Count).IsEqualTo(0);
      await Assert.That((await storage.GetContinuationJobsAsync("   ")).Count).IsEqualTo(0);

      // Pruning: removes expired Failed, Cancelled, DeadLettered; retains non-terminal & newer-terminal jobs.
      var pruneStorage = new InMemoryJobStorage();
      var cutoff = now.AddHours(-1);

      await pruneStorage.UpsertJobAsync(new JobInstanceRecord { JobId = "old-failed", JobType = "t", Status = JobStatus.Failed, CompletedAtUtc = now.AddHours(-2) });
      await pruneStorage.UpsertJobAsync(new JobInstanceRecord { JobId = "old-cancelled", JobType = "t", Status = JobStatus.Cancelled, CompletedAtUtc = now.AddHours(-3) });
      await pruneStorage.UpsertJobAsync(new JobInstanceRecord { JobId = "old-dlq", JobType = "t", Status = JobStatus.DeadLettered, CompletedAtUtc = now.AddHours(-4) });
      await pruneStorage.UpsertJobAsync(new JobInstanceRecord { JobId = "new-succeeded", JobType = "t", Status = JobStatus.Succeeded, CompletedAtUtc = now.AddMinutes(-10) });
      await pruneStorage.UpsertJobAsync(new JobInstanceRecord { JobId = "still-running", JobType = "t", Status = JobStatus.Running, CompletedAtUtc = now.AddHours(-5) });

      var pruned = await pruneStorage.PruneCompletedJobsAsync(cutoff);
      await Assert.That(pruned).IsEqualTo(3);
      await Assert.That(pruneStorage.JobCount).IsEqualTo(2);
      await Assert.That(await pruneStorage.GetJobAsync("new-succeeded")).IsNotNull();
      await Assert.That(await pruneStorage.GetJobAsync("still-running")).IsNotNull();
      await Assert.That(await pruneStorage.GetJobAsync("old-failed")).IsNull();
      await Assert.That(await pruneStorage.GetJobAsync("old-cancelled")).IsNull();
      await Assert.That(await pruneStorage.GetJobAsync("old-dlq")).IsNull();

      // RecurringJobRecord.Clone() deep-copies Payload array.
      var originalPayload = new byte[] { 10, 20, 30 };
      var recurring = new RecurringJobRecord
      {
         RecurringJobId = "rec-clone",
         CronExpression = "@daily",
         JobType = "clone.job",
         Queue = "q1",
         Payload = originalPayload,
         MisfirePolicy = MisfirePolicy.Skip,
         OverlapPolicy = OverlapPolicy.AllowConcurrent,
         MaxAttempts = 5,
         Timeout = TimeSpan.FromSeconds(15),
         IsPaused = true
      };

      var cloned = recurring.Clone();
      originalPayload[0] = 99;
      await Assert.That(cloned.Payload[0]).IsEqualTo((byte)10);
      cloned.Payload[1] = 88;
      await Assert.That(recurring.Payload[1]).IsEqualTo((byte)20);
      await Assert.That(cloned.MisfirePolicy).IsEqualTo(MisfirePolicy.Skip);
      await Assert.That(cloned.OverlapPolicy).IsEqualTo(OverlapPolicy.AllowConcurrent);
      await Assert.That(cloned.MaxAttempts).IsEqualTo(5);
      await Assert.That(cloned.Timeout).IsEqualTo(TimeSpan.FromSeconds(15));
      await Assert.That(cloned.IsPaused).IsTrue();
   }

   #endregion

   #region JsonJobPayloadSerializer & RetryPolicy

   [Test]
   public async Task JsonJobPayloadSerializer_NullReturnsEmptyAndCustomOptionsAreRespected()
   {
      var defaultSerializer = JsonJobPayloadSerializer.Default;
      var nullObjBytes = defaultSerializer.Serialize<object?>(null);
      var nullStrBytes = defaultSerializer.Serialize<string?>(null);
      await Assert.That(nullObjBytes.Length).IsEqualTo(0);
      await Assert.That(nullStrBytes.Length).IsEqualTo(0);

      var customOptions = new JsonSerializerOptions
      {
         PropertyNamingPolicy = null, // PascalCase instead of default camelCase
         WriteIndented = false
      };
      var customSerializer = new JsonJobPayloadSerializer(customOptions);
      await Assert.That(customSerializer.Options).IsSameReferenceAs(customOptions);

      var sample = new SamplePayload("Alpha", 7);
      var jsonBytes = customSerializer.Serialize(sample);
      var jsonText = Encoding.UTF8.GetString(jsonBytes);

      await Assert.That(jsonText).Contains("\"Name\":\"Alpha\"");
      await Assert.That(jsonText).Contains("\"Count\":7");

      var roundTripped = customSerializer.Deserialize<SamplePayload>(jsonBytes);
      await Assert.That(roundTripped).IsEqualTo(sample);
   }

   [Test]
   public async Task RetryPolicy_NegativeBackoffClampedToZeroAndNonPositiveAttemptTreatedAsOne()
   {
      var capturingBackoff = new CapturingBackoffPolicy(attempt =>
         attempt == 1 ? TimeSpan.FromMilliseconds(-50) : TimeSpan.FromMilliseconds(100 * attempt));

      var policy = new RetryPolicy
      {
         Backoff = capturingBackoff,
         MaxDelay = TimeSpan.FromSeconds(10)
      };

      // Negative delay from backoff policy must be clamped to TimeSpan.Zero.
      var d1 = policy.GetRetryDelay(1);
      await Assert.That(d1).IsEqualTo(TimeSpan.Zero);
      await Assert.That(capturingBackoff.LastRequestedAttempt).IsEqualTo(1);

      // retryAttempt <= 0 (0 and -3) must normalize to 1 before calling Backoff.GetNextDelay.
      var dZero = policy.GetRetryDelay(0);
      await Assert.That(capturingBackoff.LastRequestedAttempt).IsEqualTo(1);
      await Assert.That(dZero).IsEqualTo(TimeSpan.Zero);

      var dNeg = policy.GetRetryDelay(-3);
      await Assert.That(capturingBackoff.LastRequestedAttempt).IsEqualTo(1);
      await Assert.That(dNeg).IsEqualTo(TimeSpan.Zero);
   }

   #endregion

   #region JobMetrics Tags & Edge Guards

   [Test]
   public async Task JobMetrics_EmitsExactTagsAndSkipsNegativeQueueLagAndZeroDeltas()
   {
      var longMeasurements = new List<(string Name, long Value, Dictionary<string, object?> Tags)>();
      var doubleMeasurements = new List<(string Name, double Value, Dictionary<string, object?> Tags)>();
      var captureLock = new Lock();

      using var listener = new MeterListener();
      listener.InstrumentPublished = (instrument, meterListener) =>
      {
         if (instrument.Meter.Name == JobMetrics.MeterName)
         {
            meterListener.EnableMeasurementEvents(instrument);
         }
      };

      listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
      {
         var dict = new Dictionary<string, object?>(StringComparer.Ordinal);
         foreach (var tag in tags)
         {
            dict[tag.Key] = tag.Value;
         }

         lock (captureLock)
         {
            longMeasurements.Add((instrument.Name, measurement, dict));
         }
      });

      listener.SetMeasurementEventCallback<double>((instrument, measurement, tags, _) =>
      {
         var dict = new Dictionary<string, object?>(StringComparer.Ordinal);
         foreach (var tag in tags)
         {
            dict[tag.Key] = tag.Value;
         }

         lock (captureLock)
         {
            doubleMeasurements.Add((instrument.Name, measurement, dict));
         }
      });

      listener.Start();

      // Status tag mapping for all terminal states.
      JobMetrics.RecordJobCompleted(JobStatus.Succeeded);
      JobMetrics.RecordJobCompleted(JobStatus.Failed);
      JobMetrics.RecordJobCompleted(JobStatus.Cancelled);
      JobMetrics.RecordJobCompleted(JobStatus.DeadLettered);

      // Tagged counters & histograms.
      JobMetrics.RecordJobEnqueued("q-tags", "type.alpha");
      JobMetrics.RecordJobDispatched("q-tags", "type.alpha", 22.5);
      JobMetrics.RecordJobDispatched("q-tags", "type.neg", -10.0); // Negative queueLagMs must be skipped!
      JobMetrics.RecordJobRetry("type.alpha", 3);
      JobMetrics.RecordCronTriggered("cron-42");
      JobMetrics.RecordWorkerCrash("worker-77");
      JobMetrics.RecordExecutionDuration("type.alpha", succeeded: false, 99.5);

      // delta == 0 must be a complete no-op.
      JobMetrics.RecordActiveJobsChange(0);
      JobMetrics.RecordWorkersOnlineChange(0);

      List<(string Name, long Value, Dictionary<string, object?> Tags)> longs;
      List<(string Name, double Value, Dictionary<string, object?> Tags)> doubles;
      lock (captureLock)
      {
         longs = [.. longMeasurements];
         doubles = [.. doubleMeasurements];
      }

      var completedStatuses = longs
         .Where(m => m.Name == "beskar.jobs.completed")
         .Select(m => m.Tags["status"]?.ToString())
         .ToList();
      await Assert.That(completedStatuses).Contains("succeeded");
      await Assert.That(completedStatuses).Contains("failed");
      await Assert.That(completedStatuses).Contains("cancelled");
      await Assert.That(completedStatuses).Contains("dead_lettered");

      var enq = longs.Single(m => m.Name == "beskar.jobs.enqueued" && Equals(m.Tags["queue"], "q-tags"));
      await Assert.That(enq.Tags["job.type"]).IsEqualTo("type.alpha");

      var retry = longs.Single(m => m.Name == "beskar.jobs.retries" && Equals(m.Tags["job.type"], "type.alpha"));
      await Assert.That(retry.Tags["attempt"]).IsEqualTo(3);

      var cron = longs.Single(m => m.Name == "beskar.jobs.cron.triggered");
      await Assert.That(cron.Tags["recurring.id"]).IsEqualTo("cron-42");

      var crash = longs.Single(m => m.Name == "beskar.jobs.worker.crashes");
      await Assert.That(crash.Tags["worker.id"]).IsEqualTo("worker-77");

      // Zero deltas must not have emitted any measurement.
      await Assert.That(longs.Any(m => m.Name == "beskar.jobs.active")).IsFalse();
      await Assert.That(longs.Any(m => m.Name == "beskar.jobs.workers.online")).IsFalse();

      // Negative queue lag must NOT have been recorded, whereas positive lag was recorded with queue + job.type tags.
      var lagRecords = doubles.Where(m => m.Name == "beskar.jobs.queue.lag").ToList();
      await Assert.That(lagRecords.Count).IsEqualTo(1);
      await Assert.That(lagRecords[0].Value).IsEqualTo(22.5);
      await Assert.That(lagRecords[0].Tags["queue"]).IsEqualTo("q-tags");
      await Assert.That(lagRecords[0].Tags["job.type"]).IsEqualTo("type.alpha");

      var execDur = doubles.Single(m => m.Name == "beskar.jobs.execution.duration");
      await Assert.That(execDur.Tags["job.type"]).IsEqualTo("type.alpha");
      await Assert.That(execDur.Tags["status"]).IsEqualTo("failed");
   }

   #endregion

   private sealed record SamplePayload(string Name, int Count);

   private sealed class CapturingBackoffPolicy(Func<int, TimeSpan> selector) : IBackoffPolicy
   {
      public int LastRequestedAttempt { get; private set; }

      public TimeSpan GetNextDelay(int attempt)
      {
         LastRequestedAttempt = attempt;
         return selector(attempt);
      }
   }
}
