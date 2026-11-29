using Beskar.Networking.Abstractions.Comparers;
using Beskar.Networking.Abstractions.Threading;

namespace Beskar.Networking.Transports.Common.Tests;

public class ThreadingAndComparerTests
{
   [Test]
   public async Task AsyncLock_Uncontended_CompletesSynchronously()
   {
      using var asyncLock = new AsyncLock();

      var task = asyncLock.LockAsync();
      await Assert.That(task.IsCompletedSuccessfully).IsTrue();

      using var releaser = await task;
   }

   [Test]
   [Timeout(5000)]
   public async Task AsyncLock_MutualExclusionUnderContention_PreservesExactCounterSum(CancellationToken ct)
   {
      using var asyncLock = new AsyncLock();
      const int workers = 8;
      const int iterations = 25;
      var sharedCounter = 0;
      var activeInside = 0;
      var maxOverlap = 0;

      var tasks = Enumerable.Range(0, workers).Select(_ => Task.Run(async () =>
      {
         for (var i = 0; i < iterations; i++)
         {
            using var _ = await asyncLock.LockAsync(ct);
            var current = Interlocked.Increment(ref activeInside);
            if (current > maxOverlap)
            {
               Interlocked.Exchange(ref maxOverlap, current);
            }

            var snapshot = sharedCounter;
            await Task.Yield();
            sharedCounter = snapshot + 1;

            Interlocked.Decrement(ref activeInside);
         }
      }, ct)).ToArray();

      await Task.WhenAll(tasks);

      await Assert.That(maxOverlap).IsEqualTo(1);
      await Assert.That(sharedCounter).IsEqualTo(workers * iterations);
   }

   [Test]
   [Timeout(5000)]
   public async Task AsyncLock_PreCancelledAndMidWaitCancellation_DoesNotCorruptSemaphoreCount(CancellationToken ct)
   {
      using var asyncLock = new AsyncLock();

      // Pre-cancelled token
      using var preCancelled = new CancellationTokenSource();
      await preCancelled.CancelAsync();
      await Assert.That(async () => await asyncLock.LockAsync(preCancelled.Token))
         .Throws<OperationCanceledException>();

      // Lock must still be immediately acquirable
      var holder = await asyncLock.LockAsync(ct);

      // Mid-wait cancellation
      using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
      var waiterTask = asyncLock.LockAsync(waitCts.Token).AsTask();
      await Task.Delay(25, ct);
      await waitCts.CancelAsync();

      await Assert.That(async () => await waiterTask).Throws<OperationCanceledException>();

      holder.Dispose();

      // After holder releases, lock can be acquired and released cleanly once (semaphore count == 1)
      Task<LockReleaser> secondWait;
      using (await asyncLock.LockAsync(ct))
      {
         secondWait = asyncLock.LockAsync(ct).AsTask();
         await Assert.That(secondWait.IsCompleted).IsFalse();
      }

      using var secondHolder = await secondWait.WaitAsync(TimeSpan.FromSeconds(2), ct);
   }

   [Test]
   public async Task AsyncLock_DefaultReleaserIsNoOp_AndPostDisposeThrowsObjectDisposedException()
   {
      LockReleaser defaultReleaser = default;
      await Assert.That(() => defaultReleaser.Dispose()).ThrowsNothing();

      var asyncLock = new AsyncLock();
      asyncLock.Dispose();

      await Assert.That(async () => await asyncLock.LockAsync())
         .Throws<ObjectDisposedException>();
   }

   [Test]
   [Timeout(5000)]
   public async Task ReadWriteLock_AllowsMultipleConcurrentReaders_AndWriterExcludesReadersAndWriters(CancellationToken ct)
   {
      using var rwLock = new ReadWriteLock();

      using var reader1Entered = new ManualResetEventSlim(false);
      using var reader2Entered = new ManualResetEventSlim(false);
      using var releaseReaders = new ManualResetEventSlim(false);

      var r1 = Task.Run(() =>
      {
         using var _ = rwLock.EnterReadLock(ct);
         reader1Entered.Set();
         releaseReaders.Wait(ct);
      }, ct);

      var r2 = Task.Run(() =>
      {
         using var _ = rwLock.EnterReadLock(ct);
         reader2Entered.Set();
         releaseReaders.Wait(ct);
      }, ct);

      // Both readers must enter simultaneously before either releases
      await Assert.That(reader1Entered.Wait(TimeSpan.FromSeconds(2), ct)).IsTrue();
      await Assert.That(reader2Entered.Wait(TimeSpan.FromSeconds(2), ct)).IsTrue();

      // Writer must block while readers hold the lock
      using var writerEntered = new ManualResetEventSlim(false);
      using var releaseWriter = new ManualResetEventSlim(false);
      var writerTask = Task.Run(() =>
      {
         using var _ = rwLock.EnterWriteLock(ct);
         writerEntered.Set();
         releaseWriter.Wait(ct);
      }, ct);

      await Assert.That(writerEntered.Wait(TimeSpan.FromMilliseconds(50), ct)).IsFalse();

      releaseReaders.Set();
      await Task.WhenAll(r1, r2);

      // Now writer acquires the lock
      await Assert.That(writerEntered.Wait(TimeSpan.FromSeconds(2), ct)).IsTrue();

      // Both another reader and another writer must block while writer holds lock
      using var blockedReaderEntered = new ManualResetEventSlim(false);
      using var blockedWriterEntered = new ManualResetEventSlim(false);

      var blockedReader = Task.Run(() =>
      {
         using var _ = rwLock.EnterReadLock(ct);
         blockedReaderEntered.Set();
      }, ct);

      var blockedWriter = Task.Run(() =>
      {
         using var _ = rwLock.EnterWriteLock(ct);
         blockedWriterEntered.Set();
      }, ct);

      await Assert.That(blockedReaderEntered.Wait(TimeSpan.FromMilliseconds(50), ct)).IsFalse();
      await Assert.That(blockedWriterEntered.Wait(TimeSpan.FromMilliseconds(50), ct)).IsFalse();

      releaseWriter.Set();
      await Task.WhenAll(writerTask, blockedReader, blockedWriter);

      await Assert.That(blockedReaderEntered.IsSet).IsTrue();
      await Assert.That(blockedWriterEntered.IsSet).IsTrue();
   }

   [Test]
   public async Task ReadWriteLock_RecursionPoliciesAndDisposal()
   {
      // Default policy: SupportsRecursion
      using (var recursive = new ReadWriteLock())
      {
         using (recursive.EnterReadLock())
         using (recursive.EnterReadLock())
         {
            // nested reads allowed
         }

         using (recursive.EnterWriteLock())
         using (recursive.EnterWriteLock())
         {
            // nested writes allowed
         }
      }

      // NoRecursion policy throws LockRecursionException on nested read, nested write, and read->write upgrade
      using (var nonRecursive = new ReadWriteLock(LockRecursionPolicy.NoRecursion))
      {
         using (nonRecursive.EnterReadLock())
         {
            await Assert.That(() => { using var _ = nonRecursive.EnterReadLock(); })
               .Throws<LockRecursionException>();
            await Assert.That(() => { using var _ = nonRecursive.EnterWriteLock(); })
               .Throws<LockRecursionException>();
         }

         using (nonRecursive.EnterWriteLock())
         {
            await Assert.That(() => { using var _ = nonRecursive.EnterWriteLock(); })
               .Throws<LockRecursionException>();
         }
      }

      // Post-Dispose throws ObjectDisposedException
      var disposed = new ReadWriteLock();
      disposed.Dispose();

      await Assert.That(() => { using var _ = disposed.EnterReadLock(); }).Throws<ObjectDisposedException>();
      await Assert.That(() => { using var _ = disposed.EnterWriteLock(); }).Throws<ObjectDisposedException>();
   }

   [Test]
   public async Task ByteArrayEqualityComparer_EqualityAndHashCodeConsistencyAcrossViews()
   {
      var comparer = ByteArrayEqualityComparer.Instance;
      byte[] a = [1, 2, 3, 4];
      byte[] aCopy = [1, 2, 3, 4];
      byte[] diffByte = [1, 2, 3, 5];
      byte[] diffLen = [1, 2, 3];
      byte[] empty1 = [];
      byte[] empty2 = [];
      byte[]? nullBytes = null;

      await Assert.That(comparer.Equals(a, a)).IsTrue();
      await Assert.That(comparer.Equals(nullBytes, nullBytes)).IsTrue();
      await Assert.That(comparer.Equals(a, nullBytes)).IsFalse();
      await Assert.That(comparer.Equals(nullBytes, a)).IsFalse();
      await Assert.That(comparer.Equals(a, aCopy)).IsTrue();
      await Assert.That(comparer.Equals(a, diffByte)).IsFalse();
      await Assert.That(comparer.Equals(a, diffLen)).IsFalse();
      await Assert.That(comparer.Equals(empty1, empty2)).IsTrue();

      var arrayHash = comparer.GetHashCode(a);
      var spanHash = comparer.GetHashCode((ReadOnlySpan<byte>)aCopy.AsSpan());
      var roMemHash = comparer.GetHashCode((ReadOnlyMemory<byte>)aCopy.AsMemory());
      var memHash = comparer.GetHashCode(aCopy.AsMemory());

      await Assert.That(spanHash).IsEqualTo(arrayHash);
      await Assert.That(roMemHash).IsEqualTo(arrayHash);
      await Assert.That(memHash).IsEqualTo(arrayHash);

      await Assert.That(comparer.Equals((ReadOnlySpan<byte>)aCopy.AsSpan(), a)).IsTrue();
      await Assert.That(comparer.Equals((ReadOnlyMemory<byte>)aCopy.AsMemory(), a)).IsTrue();
      await Assert.That(comparer.Equals(aCopy.AsMemory(), a)).IsTrue();
      await Assert.That(comparer.Equals((ReadOnlySpan<byte>)diffByte.AsSpan(), a)).IsFalse();
   }

   [Test]
   public async Task ByteArrayEqualityComparer_CreateReturnsDefensiveCopy_AndDictionaryAlternateLookupsWork()
   {
      var comparer = ByteArrayEqualityComparer.Instance;
      var mutable = new byte[] { 10, 20, 30 };

      var createdFromSpan = comparer.Create((ReadOnlySpan<byte>)mutable.AsSpan());
      var createdFromRoMem = comparer.Create((ReadOnlyMemory<byte>)mutable.AsMemory());
      var createdFromMem = comparer.Create(mutable.AsMemory());

      mutable[0] = 99;

      await Assert.That(createdFromSpan).IsEquivalentTo(new byte[] { 10, 20, 30 });
      await Assert.That(createdFromRoMem).IsEquivalentTo(new byte[] { 10, 20, 30 });
      await Assert.That(createdFromMem).IsEquivalentTo(new byte[] { 10, 20, 30 });
      await Assert.That(ReferenceEquals(createdFromSpan, mutable)).IsFalse();
      await Assert.That(ReferenceEquals(createdFromRoMem, mutable)).IsFalse();
      await Assert.That(ReferenceEquals(createdFromMem, mutable)).IsFalse();

      var dict = new Dictionary<byte[], string>(comparer);

      // AlternateLookup<ReadOnlySpan<byte>>
      var spanLookup = dict.GetAlternateLookup<ReadOnlySpan<byte>>();
      var spanKey = new byte[] { 1, 2, 3 };
      var spanAdded = spanLookup.TryAdd(spanKey.AsSpan(), "via-span");
      var spanDuplicate = spanLookup.TryAdd(spanKey.AsSpan(), "dup");
      spanKey[0] = 255; // mutate source after TryAdd -> stored key must remain [1, 2, 3]
      var spanFound = spanLookup.TryGetValue(new byte[] { 1, 2, 3 }.AsSpan(), out var spanVal);

      // AlternateLookup<ReadOnlyMemory<byte>>
      var roMemLookup = dict.GetAlternateLookup<ReadOnlyMemory<byte>>();
      var roMemAdded = roMemLookup.TryAdd(new byte[] { 4, 5 }.AsMemory(), "via-romem");
      var roMemFound = roMemLookup.TryGetValue(new byte[] { 4, 5 }.AsMemory(), out var roMemVal);

      // AlternateLookup<Memory<byte>>
      var memLookup = dict.GetAlternateLookup<Memory<byte>>();
      var memAdded = memLookup.TryAdd(new byte[] { 6, 7, 8 }.AsMemory(), "via-mem");
      var memFound = memLookup.TryGetValue(new byte[] { 6, 7, 8 }.AsMemory(), out var memVal);

      await Assert.That(spanAdded).IsTrue();
      await Assert.That(spanDuplicate).IsFalse();
      await Assert.That(spanFound).IsTrue();
      await Assert.That(spanVal).IsEqualTo("via-span");

      await Assert.That(roMemAdded).IsTrue();
      await Assert.That(roMemFound).IsTrue();
      await Assert.That(roMemVal).IsEqualTo("via-romem");

      await Assert.That(memAdded).IsTrue();
      await Assert.That(memFound).IsTrue();
      await Assert.That(memVal).IsEqualTo("via-mem");
      await Assert.That(dict.Count).IsEqualTo(3);
   }
}
