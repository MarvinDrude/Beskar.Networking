using System.IO.Pipelines;
using System.Net;
using System.Threading.Channels;
using Beskar.Memory.Results;
using Beskar.Networking.Abstractions.Enums;
using Beskar.Networking.Abstractions.Errors;
using Beskar.Networking.Abstractions.Interfaces;
using Beskar.Networking.Abstractions.Models;
using Beskar.Networking.Abstractions.Threading;
using Beskar.Networking.Transports.Common.Hosting;
using Beskar.Networking.Transports.Common.Pipelines;

namespace Beskar.Networking.Transports.Common.Tests;

public class HostingAndPipelineTests
{
   private sealed class DummyPipe : IDuplexPipe
   {
      private readonly Pipe _inPipe = new();
      private readonly Pipe _outPipe = new();
      public PipeReader Input => _inPipe.Reader;
      public PipeWriter Output => _outPipe.Writer;
   }

   private sealed class MockStream(IDuplexPipe transport) : INetworkStream
   {
      public bool Disposed { get; private set; }
      public TaskCompletionSource DisposedTcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

      public long StreamId => 1;
      public INetworkSession Session => null!;
      public NetworkStreamDirection Direction => NetworkStreamDirection.Bidirectional;
      public IDuplexPipe Transport { get; } = transport;
      public NetworkStats Stats { get; set; }
      public DateTimeOffset CreatedAt { get; } = DateTimeOffset.UtcNow;

      public ValueTask<LockReleaser> AcquireWriterLock(CancellationToken cancellationToken = default) =>
         ValueTask.FromResult(default(LockReleaser));

      public ValueTask DisposeAsync()
      {
         Disposed = true;
         DisposedTcs.TrySetResult();
         return ValueTask.CompletedTask;
      }
   }

   private sealed class MockSession : INetworkSession
   {
      private readonly CancellationTokenSource _cts = new();
      private readonly Func<CancellationToken, ValueTask<Result<INetworkStream, NetworkCodeError>>> _acceptStream;

      public MockSession(Func<CancellationToken, ValueTask<Result<INetworkStream, NetworkCodeError>>> acceptStream)
      {
         _acceptStream = acceptStream;
      }

      public bool Disposed { get; private set; }
      public TaskCompletionSource DisposedTcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

      public Guid Id { get; } = Guid.NewGuid();
      public EndPoint RemoteAddress { get; } = new IPEndPoint(IPAddress.Loopback, 10001);
      public EndPoint LocalAddress { get; } = new IPEndPoint(IPAddress.Loopback, 10002);
      public bool IsSupportingMultiplexing => false;
      public bool IsSupportingUnidirectional => false;
      public CancellationToken SessionClosedToken => _cts.Token;
      public INetworkPropertyStore Properties { get; } = new NetworkPropertyStore();
      public NetworkStats Stats => default;
      public NetworkSessionStats SessionStats => default;
      public IReadOnlyCollection<INetworkStream> ActiveStreams => [];
      public DateTimeOffset CreatedAt { get; } = DateTimeOffset.UtcNow;
      public TransportKind Transport => TransportKind.Memory;
      public NetworkSecurityInfo SecurityInfo => new(false);

      public ValueTask<Result<INetworkStream, NetworkCodeError>> AcceptStreamAsync(CancellationToken ct = default) =>
         _acceptStream(ct);

      public ValueTask<Result<INetworkStream, NetworkCodeError>> OpenStreamAsync(
         NetworkStreamDirection direction = NetworkStreamDirection.Bidirectional, CancellationToken ct = default) =>
         throw new NotSupportedException();

      public ValueTask DisposeAsync()
      {
         Disposed = true;
         _cts.Dispose();
         DisposedTcs.TrySetResult();
         return ValueTask.CompletedTask;
      }
   }

   private sealed class MockListener(EndPoint localAddress, bool failBind = false) : INetworkListener
   {
      private readonly Channel<Result<INetworkSession, NetworkCodeError>> _queue =
         Channel.CreateUnbounded<Result<INetworkSession, NetworkCodeError>>();

      public int BindCount { get; private set; }
      public int UnbindCount { get; private set; }
      public bool IsBound { get; private set; }
      public TransportKind Transport => TransportKind.Memory;
      public EndPoint LocalAddress { get; } = localAddress;
      public NetworkListenerStats Stats => default;

      public void EnqueueSession(INetworkSession session) =>
         _queue.Writer.TryWrite(new Result<INetworkSession, NetworkCodeError>(session));

      public void EnqueueAcceptFailure(NetworkCodeError error) =>
         _queue.Writer.TryWrite(new Result<INetworkSession, NetworkCodeError>(error));

      public ValueTask<VoidResult<NetworkCodeError>> BindAsync(CancellationToken ct = default)
      {
         BindCount++;
         if (failBind)
         {
            return new ValueTask<VoidResult<NetworkCodeError>>(new NetworkCodeError(-10, "bind denied"));
         }

         IsBound = true;
         return new ValueTask<VoidResult<NetworkCodeError>>(true);
      }

      public ValueTask<VoidResult<NetworkCodeError>> UnbindAsync(CancellationToken ct = default)
      {
         UnbindCount++;
         IsBound = false;
         _queue.Writer.TryComplete();
         return new ValueTask<VoidResult<NetworkCodeError>>(true);
      }

      public async ValueTask<Result<INetworkSession, NetworkCodeError>> AcceptSessionAsync(CancellationToken ct = default)
      {
         return await _queue.Reader.ReadAsync(ct);
      }

      public async ValueTask DisposeAsync() => await UnbindAsync();
   }

   [Test]
   public async Task PipelineBuilder_EmptyOnionShortCircuitExceptionAndConcurrentReuse()
   {
      var pipe = new DummyPipe();

      // 1. Empty pipeline invokes finalNext
      var emptyInvoked = false;
      var emptyPipeline = new PipelineBuilder().Build();
      await emptyPipeline(pipe, () =>
      {
         emptyInvoked = true;
         return Task.CompletedTask;
      });
      await Assert.That(emptyInvoked).IsTrue();

      // 2. Multiple middlewares execute in FIFO onion order and receive exact pipe
      var trace = new List<string>();
      IDuplexPipe? observedPipe1 = null;
      IDuplexPipe? observedPipe2 = null;

      var onion = new PipelineBuilder()
         .Use(async (p, next) =>
         {
            observedPipe1 = p;
            trace.Add("M1-in");
            await next();
            trace.Add("M1-out");
         })
         .Use(async (p, next) =>
         {
            observedPipe2 = p;
            trace.Add("M2-in");
            await next();
            trace.Add("M2-out");
         })
         .Build();

      await onion(pipe, () =>
      {
         trace.Add("FINAL");
         return Task.CompletedTask;
      });

      await Assert.That(observedPipe1).IsSameReferenceAs(pipe);
      await Assert.That(observedPipe2).IsSameReferenceAs(pipe);
      await Assert.That(trace).IsEquivalentTo(["M1-in", "M2-in", "FINAL", "M2-out", "M1-out"]);

      // 3. Short-circuiting skips downstream and finalNext
      var downstreamCalled = false;
      var finalCalled = false;
      var shortCircuit = new PipelineBuilder()
         .Use((_, _) => Task.CompletedTask)
         .Use((_, next) =>
         {
            downstreamCalled = true;
            return next();
         })
         .Build();

      await shortCircuit(pipe, () =>
      {
         finalCalled = true;
         return Task.CompletedTask;
      });
      await Assert.That(downstreamCalled).IsFalse();
      await Assert.That(finalCalled).IsFalse();

      // 4. Exception propagation & outer catch
      var caughtByOuter = false;
      var catchingPipeline = new PipelineBuilder()
         .Use(async (_, next) =>
         {
            try
            {
               await next();
            }
            catch (InvalidOperationException)
            {
               caughtByOuter = true;
            }
         })
         .Use((_, _) => throw new InvalidOperationException("inner failure"))
         .Build();

      await catchingPipeline(pipe, () => Task.CompletedTask);
      await Assert.That(caughtByOuter).IsTrue();

      var propagatingPipeline = new PipelineBuilder()
         .Use((_, next) => next())
         .Use((_, _) => throw new ArgumentException("unhandled"))
         .Build();
      await Assert.That(async () => await propagatingPipeline(pipe, () => Task.CompletedTask))
         .Throws<ArgumentException>();

      // 5. Reusable & concurrent invocations have independent index state
      var invocationCount = 0;
      var concurrentPipeline = new PipelineBuilder()
         .Use(async (_, next) =>
         {
            await Task.Yield();
            await next();
         })
         .Use(async (_, next) =>
         {
            await Task.Yield();
            await next();
         })
         .Build();

      var concurrentTasks = Enumerable.Range(0, 16)
         .Select(_ => concurrentPipeline(pipe, () =>
         {
            Interlocked.Increment(ref invocationCount);
            return Task.CompletedTask;
         }))
         .ToArray();
      await Task.WhenAll(concurrentTasks);
      await Assert.That(invocationCount).IsEqualTo(16);
   }

   [Test]
   public async Task EndpointBuilder_MissingRequiredConfigThrows_AndListenOnPortBindsAny()
   {
      var ep = new IPEndPoint(IPAddress.Loopback, 1234);

      // Missing listener factory
      await Assert.That(() => new EndpointBuilder()
            .ListenOn(ep)
            .OnSession(_ => Task.CompletedTask)
            .Build())
         .Throws<ArgumentNullException>();

      // Missing endpoint
      await Assert.That(() => new EndpointBuilder()
            .UseTransport(e => new MockListener(e))
            .OnSession(_ => Task.CompletedTask)
            .Build())
         .Throws<ArgumentNullException>();

      // Missing session handler
      await Assert.That(() => new EndpointBuilder()
            .UseTransport(e => new MockListener(e))
            .ListenOn(ep)
            .Build())
         .Throws<ArgumentNullException>();

      // ListenOnPort binds IPAddress.Any
      EndPoint? factoryEndpoint = null;
      var def = new EndpointBuilder()
         .ListenOnPort(8080)
         .UseTransport(e =>
         {
            factoryEndpoint = e;
            return new MockListener(e);
         })
         .OnSession(_ => Task.CompletedTask)
         .Build();

      await Assert.That(def.EndPoint).IsEqualTo(new IPEndPoint(IPAddress.Any, 8080));
      await Assert.That(factoryEndpoint).IsEqualTo(new IPEndPoint(IPAddress.Any, 8080));
   }

   [Test]
   public async Task NetworkServerBuilder_AndEndpointCollection_AccumulateMultipleConfigureServers()
   {
      var capturedEndpoints = new List<EndPoint>();
      var customEp = new DnsEndPoint("example.local", 443);

      var server = NetworkServerBuilder.Create()
         .ConfigureServers(c =>
         {
            c.ListenAnyIP(5001, b => b
               .UseTransport(ep => { capturedEndpoints.Add(ep); return new MockListener(ep); })
               .OnSession(_ => Task.CompletedTask));
            c.ListenLocalhost(5002, b => b
               .UseTransport(ep => { capturedEndpoints.Add(ep); return new MockListener(ep); })
               .OnSession(_ => Task.CompletedTask));
         })
         .ConfigureServers(c =>
         {
            c.Listen(customEp, b => b
               .UseTransport(ep => { capturedEndpoints.Add(ep); return new MockListener(ep); })
               .OnSession(_ => Task.CompletedTask));
         })
         .Build();

      await Assert.That(capturedEndpoints.Count).IsEqualTo(3);
      await Assert.That(capturedEndpoints[0]).IsEqualTo(new IPEndPoint(IPAddress.Any, 5001));
      await Assert.That(capturedEndpoints[1]).IsEqualTo(new IPEndPoint(IPAddress.Loopback, 5002));
      await Assert.That(capturedEndpoints[2]).IsEqualTo(customEp);

      // StopAsync before StartAsync unbinds cleanly without throwing
      await Assert.That(async () => await server.StopAsync()).ThrowsNothing();
   }

   [Test]
   public async Task NetworkServer_StartAsync_WhenBindFails_ThrowsInvalidOperationException()
   {
      var failingListener = new MockListener(new IPEndPoint(IPAddress.Loopback, 1111), failBind: true);
      var server = NetworkServerBuilder.Create()
         .ConfigureServers(c => c.ListenLocalhost(1111, b => b
            .UseTransport(_ => failingListener)
            .OnSession(_ => Task.CompletedTask)))
         .Build();

      await Assert.That(async () => await server.StartAsync()).Throws<InvalidOperationException>();
      await server.StopAsync();
      await Assert.That(failingListener.UnbindCount).IsEqualTo(1);
   }

   [Test]
   [Timeout(5000)]
   public async Task NetworkServer_EndToEndAcceptPipelineErrorResilienceAndMultiEndpoint(CancellationToken ct)
   {
      var listener1 = new MockListener(new IPEndPoint(IPAddress.Loopback, 2001));
      var listener2 = new MockListener(new IPEndPoint(IPAddress.Loopback, 2002));

      var ep1Trace = new List<string>();
      var ep1GoodDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var ep2Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var throwOnNextSession = false;

      var server = NetworkServerBuilder.Create()
         .ConfigureServers(c =>
         {
            c.ListenLocalhost(2001, b => b
               .UseTransport(_ => listener1)
               .ConfigurePipeline(p => p.Use(async (_, next) =>
               {
                  lock (ep1Trace) ep1Trace.Add("mw-before");
                  await next();
                  lock (ep1Trace) ep1Trace.Add("mw-after");
               }))
               .OnSession(s =>
               {
                  if (throwOnNextSession)
                  {
                     throw new InvalidOperationException("handler boom");
                  }

                  lock (ep1Trace) ep1Trace.Add($"handler:{s.Id}");
                  ep1GoodDone.TrySetResult();
                  return Task.CompletedTask;
               }));

            c.ListenLocalhost(2002, b => b
               .UseTransport(_ => listener2)
               .OnSession(_ =>
               {
                  ep2Done.TrySetResult();
                  return Task.CompletedTask;
               }));
         })
         .Build();

      await server.StartAsync(ct);

      try
      {
         await Assert.That(listener1.BindCount).IsEqualTo(1);
         await Assert.That(listener2.BindCount).IsEqualTo(1);

         // 1. Failed AcceptSessionAsync must not kill accept loop
         listener1.EnqueueAcceptFailure(new NetworkCodeError(-1, "transient accept error"));

         // 2. Failed AcceptStreamAsync must still dispose session
         var failingStreamSession = new MockSession(_ =>
            ValueTask.FromResult(new Result<INetworkStream, NetworkCodeError>(new NetworkCodeError(-2, "stream failed"))));
         listener1.EnqueueSession(failingStreamSession);
         await failingStreamSession.DisposedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
         await Assert.That(failingStreamSession.Disposed).IsTrue();

         // 3. Throwing SessionHandler must still dispose both stream & session and keep loop accepting
         throwOnNextSession = true;
         var throwingStream = new MockStream(new DummyPipe());
         var throwingSession = new MockSession(_ =>
            ValueTask.FromResult(new Result<INetworkStream, NetworkCodeError>(throwingStream)));
         listener1.EnqueueSession(throwingSession);
         await throwingStream.DisposedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
         await throwingSession.DisposedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
         await Assert.That(throwingStream.Disposed).IsTrue();
         await Assert.That(throwingSession.Disposed).IsTrue();

         // 4. Subsequent healthy session on endpoint 1 executes middleware -> handler -> middleware and disposes both
         throwOnNextSession = false;
         lock (ep1Trace) ep1Trace.Clear();
         var goodStream = new MockStream(new DummyPipe());
         var goodSession = new MockSession(_ =>
            ValueTask.FromResult(new Result<INetworkStream, NetworkCodeError>(goodStream)));
         listener1.EnqueueSession(goodSession);

         // 5. Concurrent session on endpoint 2
         var ep2Stream = new MockStream(new DummyPipe());
         var ep2Session = new MockSession(_ =>
            ValueTask.FromResult(new Result<INetworkStream, NetworkCodeError>(ep2Stream)));
         listener2.EnqueueSession(ep2Session);

         await ep1GoodDone.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
         await ep2Done.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
         await goodStream.DisposedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
         await goodSession.DisposedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
         await ep2Stream.DisposedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
         await ep2Session.DisposedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);

         await Assert.That(ep1Trace).IsEquivalentTo(["mw-before", $"handler:{goodSession.Id}", "mw-after"]);
      }
      finally
      {
         await server.StopAsync();
      }

      await Assert.That(listener1.UnbindCount).IsEqualTo(1);
      await Assert.That(listener2.UnbindCount).IsEqualTo(1);
   }

   [Test]
   public async Task NetworkClientBuilder_ThrowsWithoutConnector_AndForwardsEndpointTokenAndResult()
   {
      var ep = new IPEndPoint(IPAddress.Loopback, 3333);

      await Assert.That(async () => await NetworkClientBuilder.Create().ConnectAsync(ep))
         .Throws<ArgumentNullException>();

      using var cts = new CancellationTokenSource();
      EndPoint? receivedEp = null;
      CancellationToken receivedCt = default;
      var session = new FakeNetworkSession();

      var successResult = await NetworkClientBuilder.Create()
         .UseConnector((target, token) =>
         {
            receivedEp = target;
            receivedCt = token;
            return ValueTask.FromResult(new Result<INetworkSession, NetworkCodeError>(session));
         })
         .ConnectAsync(ep, cts.Token);

      await Assert.That(successResult.IsSuccess).IsTrue();
      await Assert.That(successResult.Success).IsSameReferenceAs(session);
      await Assert.That(receivedEp).IsEqualTo(ep);
      await Assert.That(receivedCt).IsEqualTo(cts.Token);

      var errorResult = await NetworkClientBuilder.Create()
         .UseConnector((_, _) => ValueTask.FromResult(
            new Result<INetworkSession, NetworkCodeError>(new NetworkCodeError(404, "not found"))))
         .ConnectAsync(ep);

      await Assert.That(errorResult.Failed).IsTrue();
      await Assert.That(errorResult.Error.Code).IsEqualTo(404);
      await Assert.That(errorResult.Error.Message).IsEqualTo("not found");

      await session.DisposeAsync();
   }
}
