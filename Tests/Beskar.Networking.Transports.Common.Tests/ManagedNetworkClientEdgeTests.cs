using System.IO.Pipelines;
using System.Net;
using Beskar.Memory.Results;
using Beskar.Networking.Abstractions.Backoffs;
using Beskar.Networking.Abstractions.Enums;
using Beskar.Networking.Abstractions.Errors;
using Beskar.Networking.Abstractions.Interfaces;
using Beskar.Networking.Abstractions.Managed;
using Beskar.Networking.Abstractions.Managed.Events;
using Beskar.Networking.Abstractions.Models;
using Beskar.Networking.Abstractions.Options;
using Beskar.Networking.Abstractions.Threading;
using ConnectionState = Beskar.Networking.Abstractions.Managed.ConnectionState;

namespace Beskar.Networking.Transports.Common.Tests;

public class ManagedNetworkClientEdgeTests
{
   private readonly EndPoint _endpoint = new IPEndPoint(IPAddress.Loopback, 9999);

   private sealed class StubStream : INetworkStream
   {
      public long StreamId => 1;
      public INetworkSession Session => null!;
      public NetworkStreamDirection Direction { get; init; } = NetworkStreamDirection.Bidirectional;
      public IDuplexPipe Transport => null!;
      public NetworkStats Stats { get; set; }
      public DateTimeOffset CreatedAt { get; } = DateTimeOffset.UtcNow;

      public ValueTask<LockReleaser> AcquireWriterLock(CancellationToken cancellationToken = default) =>
         ValueTask.FromResult(default(LockReleaser));

      public ValueTask DisposeAsync() => ValueTask.CompletedTask;
   }

   private sealed class ConfigurableSession : INetworkSession
   {
      private readonly CancellationTokenSource _cts = new();

      public bool Disposed { get; private set; }
      public bool ThrowOnDispose { get; set; }
      public Func<NetworkStreamDirection, CancellationToken, ValueTask<Result<INetworkStream, NetworkCodeError>>>? OnOpenStream { get; set; }
      public Func<CancellationToken, ValueTask<Result<INetworkStream, NetworkCodeError>>>? OnAcceptStream { get; set; }

      public Guid Id { get; } = Guid.NewGuid();
      public EndPoint RemoteAddress { get; } = new IPEndPoint(IPAddress.Loopback, 9999);
      public EndPoint LocalAddress { get; } = new IPEndPoint(IPAddress.Loopback, 5555);
      public bool IsSupportingMultiplexing => true;
      public bool IsSupportingUnidirectional => true;
      public CancellationToken SessionClosedToken => _cts.Token;
      public INetworkPropertyStore Properties { get; } = new NetworkPropertyStore();
      public NetworkStats Stats => default;
      public NetworkSessionStats SessionStats => default;
      public IReadOnlyCollection<INetworkStream> ActiveStreams => [];
      public DateTimeOffset CreatedAt { get; } = DateTimeOffset.UtcNow;
      public TransportKind Transport => TransportKind.Tcp;
      public NetworkSecurityInfo SecurityInfo => new(false);

      public void TriggerClose() => _cts.Cancel();

      public ValueTask<Result<INetworkStream, NetworkCodeError>> OpenStreamAsync(
         NetworkStreamDirection direction = NetworkStreamDirection.Bidirectional,
         CancellationToken ct = default) =>
         OnOpenStream is not null
            ? OnOpenStream(direction, ct)
            : ValueTask.FromResult(new Result<INetworkStream, NetworkCodeError>(new StubStream { Direction = direction }));

      public ValueTask<Result<INetworkStream, NetworkCodeError>> AcceptStreamAsync(CancellationToken ct = default) =>
         OnAcceptStream is not null
            ? OnAcceptStream(ct)
            : ValueTask.FromResult(new Result<INetworkStream, NetworkCodeError>(new StubStream()));

      public ValueTask DisposeAsync()
      {
         Disposed = true;
         _cts.Dispose();
         if (ThrowOnDispose)
         {
            throw new InvalidOperationException("session dispose boom");
         }

         return ValueTask.CompletedTask;
      }
   }

   [Test]
   public async Task Constructor_NullInnerClientThrows_AndNullOptionsUsesDefaults()
   {
      await Assert.That(() => new NetworkClient(null!)).Throws<ArgumentNullException>();

      var inner = new FakeNetworkClient();
      await using var client = new NetworkClient(inner, options: null);

      await Assert.That(client.State).IsEqualTo(ConnectionState.Disconnected);
      await Assert.That(client.IsConnected).IsFalse();
      await Assert.That(client.Session).IsNull();
      await Assert.That(client.LocalAddress).IsNull();
      await Assert.That(client.RemoteAddress).IsNull();
      await Assert.That(client.Transport).IsEqualTo(inner.Transport);
   }

   [Test]
   [Timeout(5000)]
   public async Task ConnectAsync_WhenAlreadyConnectedConnectingReconnectingOrFailed_ReturnsCachedOrErrorMinusOne(CancellationToken ct)
   {
      // 1. Already Connected returns cached session without calling inner client again
      var session = new ConfigurableSession();
      var inner1 = new FakeNetworkClient
      {
         OnConnectAsync = (_, _) => ValueTask.FromResult(new Result<INetworkSession, NetworkCodeError>(session))
      };
      await using var client1 = new NetworkClient(inner1, new AutoReconnectOptions { IsEnabled = false });

      var first = await client1.ConnectAsync(_endpoint, ct);
      var second = await client1.ConnectAsync(_endpoint, ct);

      await Assert.That(first.IsSuccess).IsTrue();
      await Assert.That(second.IsSuccess).IsTrue();
      await Assert.That(second.Success).IsSameReferenceAs(session);
      await Assert.That(inner1.ConnectCount).IsEqualTo(1);
      await Assert.That(client1.LocalAddress).IsEqualTo(session.LocalAddress);
      await Assert.That(client1.RemoteAddress).IsEqualTo(session.RemoteAddress);

      // 2. While Connecting, concurrent ConnectAsync returns error -1
      var connectStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var releaseConnect = new TaskCompletionSource<Result<INetworkSession, NetworkCodeError>>(TaskCreationOptions.RunContinuationsAsynchronously);
      var inner2 = new FakeNetworkClient
      {
         OnConnectAsync = async (_, _) =>
         {
            connectStarted.TrySetResult();
            return await releaseConnect.Task;
         }
      };
      await using var client2 = new NetworkClient(inner2, new AutoReconnectOptions { IsEnabled = false });

      var inFlight = client2.ConnectAsync(_endpoint, ct).AsTask();
      await connectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);

      var whileConnecting = await client2.ConnectAsync(_endpoint, ct);
      await Assert.That(whileConnecting.Failed).IsTrue();
      await Assert.That(whileConnecting.Error.Code).IsEqualTo(-1);

      releaseConnect.TrySetResult(new NetworkCodeError(42, "stop"));
      await inFlight;

      // 3. While Reconnecting & after reaching Failed, ConnectAsync returns error -1
      var reconnectingHit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var allowFail = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var failedHit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      var inner3 = new FakeNetworkClient
      {
         OnConnectAsync = (_, _) => ValueTask.FromResult(
            new Result<INetworkSession, NetworkCodeError>(new NetworkCodeError(500, "down")))
      };
      await using var client3 = new NetworkClient(inner3, new AutoReconnectOptions
      {
         IsEnabled = true,
         MaxRetryAttempts = 1,
         BackoffPolicy = new ConstantBackoffPolicy(TimeSpan.FromMilliseconds(5))
      });

      client3.Reconnecting.Add(async (_, token) =>
      {
         reconnectingHit.TrySetResult();
         await allowFail.Task.WaitAsync(token);
      });
      client3.ConnectionFailed.Add((_, _) =>
      {
         failedHit.TrySetResult();
         return ValueTask.CompletedTask;
      });

      await client3.ConnectAsync(_endpoint, ct);
      await reconnectingHit.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);

      var whileReconnecting = await client3.ConnectAsync(_endpoint, ct);
      await Assert.That(whileReconnecting.Failed).IsTrue();
      await Assert.That(whileReconnecting.Error.Code).IsEqualTo(-1);

      allowFail.TrySetResult();
      await failedHit.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);

      await Assert.That(client3.State).IsEqualTo(ConnectionState.Failed);
      var whileFailed = await client3.ConnectAsync(_endpoint, ct);
      await Assert.That(whileFailed.Failed).IsTrue();
      await Assert.That(whileFailed.Error.Code).IsEqualTo(-1);
   }

   [Test]
   public async Task ConnectAsync_FailureWithReconnectDisabled_TransitionsCleanlyAndReturnsInnerError()
   {
      var expectedError = new NetworkCodeError(503, "Service Unavailable");
      var inner = new FakeNetworkClient
      {
         OnConnectAsync = (_, _) => ValueTask.FromResult(new Result<INetworkSession, NetworkCodeError>(expectedError))
      };

      await using var client = new NetworkClient(inner, new AutoReconnectOptions { IsEnabled = false });
      var transitions = new List<(ConnectionState From, ConnectionState To)>();
      client.StateChanged += (from, to) => transitions.Add((from, to));

      var result = await client.ConnectAsync(_endpoint);

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(503);
      await Assert.That(result.Error.Message).IsEqualTo("Service Unavailable");
      await Assert.That(client.State).IsEqualTo(ConnectionState.Disconnected);
      await Assert.That(inner.ConnectCount).IsEqualTo(1);
      await Assert.That(transitions).IsEquivalentTo([
         (ConnectionState.Disconnected, ConnectionState.Connecting),
         (ConnectionState.Connecting, ConnectionState.Disconnected)
      ]);
   }

   [Test]
   [Timeout(5000)]
   public async Task ConnectAsync_CancelledMidFlightByDisconnect_DisposesLateSessionAndReturnsErrorMinusOne(CancellationToken ct)
   {
      var lateSession = new ConfigurableSession();
      var connectEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      var inner = new FakeNetworkClient
      {
         OnConnectAsync = async (_, token) =>
         {
            // Complete synchronously inside CancelAsync (before DisconnectAsync disposes _clientLifetimeCts)
            var tcs = new TaskCompletionSource<Result<INetworkSession, NetworkCodeError>>();
            using var reg = token.Register(() =>
               tcs.TrySetResult(new Result<INetworkSession, NetworkCodeError>(lateSession)));
            connectEntered.TrySetResult();
            return await tcs.Task;
         }
      };

      await using var client = new NetworkClient(inner, new AutoReconnectOptions { IsEnabled = false });

      var connectTask = client.ConnectAsync(_endpoint, ct).AsTask();
      await connectEntered.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);

      await client.DisconnectAsync(ct);

      var result = await connectTask.WaitAsync(TimeSpan.FromSeconds(2), ct);
      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(-1);
      await Assert.That(lateSession.Disposed).IsTrue();
      await Assert.That(client.State).IsEqualTo(ConnectionState.Disconnected);
      await Assert.That(client.Session).IsNull();
   }

   [Test]
   public async Task OpenStreamAndAcceptStream_ReturnErrorWhenDisconnected_AndDelegateWhenConnected()
   {
      var openedStream = new StubStream { Direction = NetworkStreamDirection.Unidirectional };
      var acceptedStream = new StubStream { Direction = NetworkStreamDirection.Bidirectional };
      NetworkStreamDirection? capturedDirection = null;

      var session = new ConfigurableSession
      {
         OnOpenStream = (dir, _) =>
         {
            capturedDirection = dir;
            return ValueTask.FromResult(new Result<INetworkStream, NetworkCodeError>(openedStream));
         },
         OnAcceptStream = _ => ValueTask.FromResult(new Result<INetworkStream, NetworkCodeError>(acceptedStream))
      };

      var inner = new FakeNetworkClient
      {
         OnConnectAsync = (_, _) => ValueTask.FromResult(new Result<INetworkSession, NetworkCodeError>(session))
      };

      await using var client = new NetworkClient(inner, new AutoReconnectOptions { IsEnabled = false });

      // While disconnected -> error -1
      var openDisc = await client.OpenStreamAsync();
      var acceptDisc = await client.AcceptStreamAsync();
      await Assert.That(openDisc.Failed).IsTrue();
      await Assert.That(openDisc.Error.Code).IsEqualTo(-1);
      await Assert.That(acceptDisc.Failed).IsTrue();
      await Assert.That(acceptDisc.Error.Code).IsEqualTo(-1);

      // Connect -> delegates to active session
      await client.ConnectAsync(_endpoint);
      var openConn = await client.OpenStreamAsync(NetworkStreamDirection.Unidirectional);
      var acceptConn = await client.AcceptStreamAsync();

      await Assert.That(openConn.IsSuccess).IsTrue();
      await Assert.That(openConn.Success).IsSameReferenceAs(openedStream);
      await Assert.That(capturedDirection).IsEqualTo(NetworkStreamDirection.Unidirectional);
      await Assert.That(acceptConn.IsSuccess).IsTrue();
      await Assert.That(acceptConn.Success).IsSameReferenceAs(acceptedStream);
   }

   [Test]
   public async Task StateChanged_ExactTransitionsAndNoEventWhenAlreadyDisconnected()
   {
      var session = new ConfigurableSession();
      var inner = new FakeNetworkClient
      {
         OnConnectAsync = (_, _) => ValueTask.FromResult(new Result<INetworkSession, NetworkCodeError>(session))
      };

      await using var client = new NetworkClient(inner, new AutoReconnectOptions { IsEnabled = false });
      var transitions = new List<(ConnectionState From, ConnectionState To)>();
      client.StateChanged += (from, to) => transitions.Add((from, to));

      // Disconnect while already Disconnected must NOT fire StateChanged
      await client.DisconnectAsync();
      await Assert.That(transitions.Count).IsEqualTo(0);

      await client.ConnectAsync(_endpoint);
      await client.DisconnectAsync();
      await client.DisconnectAsync(); // second disconnect also no StateChanged

      await Assert.That(transitions).IsEquivalentTo([
         (ConnectionState.Disconnected, ConnectionState.Connecting),
         (ConnectionState.Connecting, ConnectionState.Connected),
         (ConnectionState.Connected, ConnectionState.Disconnected)
      ]);
   }

   [Test]
   [Timeout(5000)]
   public async Task OnSessionClosed_ReconnectDisabledTransitionsToDisconnected_AndStaleSessionIgnored(CancellationToken ct)
   {
      var session1 = new ConfigurableSession();
      var session2 = new ConfigurableSession();
      var call = 0;

      var inner = new FakeNetworkClient
      {
         OnConnectAsync = (_, _) => ValueTask.FromResult(
            new Result<INetworkSession, NetworkCodeError>(++call == 1 ? session1 : session2))
      };

      await using var client = new NetworkClient(inner, new AutoReconnectOptions { IsEnabled = false });

      var disconnectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      client.Disconnected.Add((_, _) =>
      {
         disconnectedTcs.TrySetResult();
         return ValueTask.CompletedTask;
      });

      await client.ConnectAsync(_endpoint, ct);
      await Assert.That(client.State).IsEqualTo(ConnectionState.Connected);

      // Closing active session with IsEnabled = false -> transitions to Disconnected without reconnecting
      session1.TriggerClose();
      await disconnectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);

      await Assert.That(client.State).IsEqualTo(ConnectionState.Disconnected);
      await Assert.That(client.Session).IsNull();
      await Assert.That(inner.ConnectCount).IsEqualTo(1);

      // Reconnect manually to session2, then ensure triggering session1 again (stale) does NOT disturb session2
      await client.ConnectAsync(_endpoint, ct);
      await Assert.That(client.State).IsEqualTo(ConnectionState.Connected);
      await Assert.That(client.Session).IsSameReferenceAs(session2);

      // Re-invoking close on already-canceled stale session1 must leave session2 intact
      session1.TriggerClose();
      await Assert.That(client.State).IsEqualTo(ConnectionState.Connected);
      await Assert.That(client.Session).IsSameReferenceAs(session2);
   }

   [Test]
   public async Task DisconnectAndDisposeAsync_SwallowInnerAndSessionExceptions_AndStillFireDisconnected()
   {
      var session = new ConfigurableSession { ThrowOnDispose = true };
      var inner = new FakeNetworkClient
      {
         OnConnectAsync = (_, _) => ValueTask.FromResult(new Result<INetworkSession, NetworkCodeError>(session)),
         OnDisconnectAsync = _ => throw new IOException("inner disconnect boom")
      };

      var client = new NetworkClient(inner, new AutoReconnectOptions { IsEnabled = false });
      var disconnectedCount = 0;
      client.Disconnected.Add((ev, _) =>
      {
         disconnectedCount++;
         return ValueTask.CompletedTask;
      });

      await client.ConnectAsync(_endpoint);

      await Assert.That(async () => await client.DisposeAsync()).ThrowsNothing();
      await Assert.That(session.Disposed).IsTrue();
      await Assert.That(client.State).IsEqualTo(ConnectionState.Disconnected);
      await Assert.That(client.Session).IsNull();
      await Assert.That(disconnectedCount).IsEqualTo(1);
   }

   [Test]
   [Timeout(5000)]
   public async Task MaxRetryAttempts_UnlimitedRetriesPastFive_ZeroFailsImmediately_AndEventsExposeAttemptDelayAndError(CancellationToken ct)
   {
      // 1. MaxRetryAttempts == -1 retries past default 5 attempts (succeed on attempt 7, i.e. 1 initial + 6 reconnects)
      var finalSession = new ConfigurableSession();
      var attempts = 0;
      var innerUnlimited = new FakeNetworkClient
      {
         OnConnectAsync = (_, _) =>
         {
            var c = Interlocked.Increment(ref attempts);
            return c < 7
               ? ValueTask.FromResult(new Result<INetworkSession, NetworkCodeError>(new NetworkCodeError(-2, "retry")))
               : ValueTask.FromResult(new Result<INetworkSession, NetworkCodeError>(finalSession));
         }
      };

      var expectedDelay = TimeSpan.FromMilliseconds(2);
      await using var clientUnlimited = new NetworkClient(innerUnlimited, new AutoReconnectOptions
      {
         IsEnabled = true,
         MaxRetryAttempts = -1,
         BackoffPolicy = new ConstantBackoffPolicy(expectedDelay)
      });

      var observedEvents = new List<(int Attempt, TimeSpan Delay, NetworkClient Client)>();
      var connectedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      clientUnlimited.Reconnecting.Add((ev, _) =>
      {
         observedEvents.Add((ev.Attempt, ev.Delay, ev.Client));
         return ValueTask.CompletedTask;
      });
      clientUnlimited.Connected.Add((_, _) =>
      {
         connectedTcs.TrySetResult();
         return ValueTask.CompletedTask;
      });

      await clientUnlimited.ConnectAsync(_endpoint, ct);
      await connectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);

      await Assert.That(clientUnlimited.State).IsEqualTo(ConnectionState.Connected);
      await Assert.That(observedEvents.Count).IsEqualTo(6);
      for (var i = 0; i < 6; i++)
      {
         await Assert.That(observedEvents[i].Attempt).IsEqualTo(i + 1);
         await Assert.That(observedEvents[i].Delay).IsEqualTo(expectedDelay);
         await Assert.That(observedEvents[i].Client).IsSameReferenceAs(clientUnlimited);
      }

      // 2. MaxRetryAttempts == 0 transitions straight to Failed without retry connect calls
      var innerZero = new FakeNetworkClient
      {
         OnConnectAsync = (_, _) => ValueTask.FromResult(
            new Result<INetworkSession, NetworkCodeError>(new NetworkCodeError(500, "nope")))
      };
      await using var clientZero = new NetworkClient(innerZero, new AutoReconnectOptions
      {
         IsEnabled = true,
         MaxRetryAttempts = 0,
         BackoffPolicy = new ConstantBackoffPolicy(TimeSpan.FromMilliseconds(5))
      });

      var reconnectingCalled = false;
      var failedEventTcs = new TaskCompletionSource<ConnectionFailedEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
      clientZero.Reconnecting.Add((_, _) =>
      {
         reconnectingCalled = true;
         return ValueTask.CompletedTask;
      });
      clientZero.ConnectionFailed.Add((ev, _) =>
      {
         failedEventTcs.TrySetResult(ev);
         return ValueTask.CompletedTask;
      });

      await clientZero.ConnectAsync(_endpoint, ct);
      var failedEvent = await failedEventTcs.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);

      await Assert.That(clientZero.State).IsEqualTo(ConnectionState.Failed);
      await Assert.That(reconnectingCalled).IsFalse();
      await Assert.That(innerZero.ConnectCount).IsEqualTo(1); // initial only, zero retry connects
      await Assert.That(failedEvent.Client).IsSameReferenceAs(clientZero);
      await Assert.That(failedEvent.Error.Code).IsEqualTo(-1);
   }
}
