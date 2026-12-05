# Observability

The clients, servers and agents of go-ieee20305 report what they do through
two plug points in their configuration: a `Logger` and a `Metrics`. Both
are interfaces of a few methods, nil by default (silent), and free of
dependencies. Adapt them to slog, Prometheus, OpenTelemetry or whatever you
run, in your own code.

## Logging

```go
type Logger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
}
```

Set `Logger` in `client.Config`, `server.Config`, `agent.Config`,
`discovery.BrowseOptions`, `discovery.AdvertiseOptions` and
`tlsccm.Options`. Ready-made adapters:

| Constructor | Writes to |
|---|---|
| `ieee20305.NewSlogLogger(h slog.Handler)` | a `log/slog` handler, at its levels |
| `ieee20305.NewStdLogger(l *log.Logger, debug bool)` | a standard `log.Logger`, with the level in front |
| `ieee20305.NopLogger()` | nowhere (what nil means) |

A `FieldLogger` (`With(kv ...any) FieldLogger`), which both adapters are,
gets a `component` field naming the package (`server`, `client`, `agent`,
`discovery`, `tlsccm`).

What is logged:

| Level | Server | Client | Agent |
|---|---|---|---|
| Debug | every request: method, path, device LFDI, status, duration; refused requests with their reason | every request: method, path, status or error, duration; retries | — |
| Info | devices provisioned and registered; subscriptions created | — | started; waiting for registration |
| Warn | each failed notification attempt; lists trimmed | — | failures it retries; Responses or readings dropped; events left out beyond `MaxEvents` |
| Error | 5xx answers; event statuses it cannot write; a `Metrics` method that did not return normally | a `Metrics` method that did not return normally | the error that stops `Run`; a handler or `Metrics` method that did not return normally |

A Logger is called from many goroutines and must not block. A Logger
method that does not return normally loses its entry, and the library goes
on (see [Callbacks](#callbacks)).

## Metrics

Each package has its own `Metrics` interface. The methods are synchronous,
called from the goroutines doing the work: they must be safe for
concurrent use, quick, and must not block. Embed the package's `NopMetrics`
to implement only some. Optional interfaces extend them, and are found by
type assertion: a wrapper of a `Metrics` must implement and forward them
itself, since a struct that embeds the `Metrics` interface implements
none. `Server.MetricsExtensions()` and `Client.MetricsExtensions()` say
which ones the library found; assert them at compile time in your
adapter (`var _ server.EventMetrics = promServer{}`), as
`examples/observability` does.

### `client.Metrics`

```go
OnRequest(method, path string)
OnResponse(method, path string, status int, d time.Duration)
OnError(method, path string, d time.Duration, err error)
// client.AttemptMetrics, optional:
OnRetry(method, path string, attempt int, err error, wait time.Duration)
```

They are called once per call of the client, whatever its retries. `d`
includes the retries. `path` is an href of the server: aggregate it before
using it as a label. Classify `err` with the sentinels of
[ERRORS.md](ERRORS.md).

### `server.Metrics`

```go
OnRequest(method string)
OnResponse(method, resource string, status int, d time.Duration)
// server.NotificationMetrics, optional:
OnNotification(resource string, d time.Duration, err error)
OnSubscriptionCancelled(resource string, status uint8)
// server.EventMetrics, optional:
OnEventTransition(element string, from, to schedule.Status)
```

`resource` is the WADL resource ID of the request's target, such as
`EndDeviceList` (`""` for a path the server does not have). There are a few
hundred at most, so it can be a label as it is. A notification is reported
once its delivery ends, after retries. `status` is 0 for a request the
server did not answer: its handling (a hook, the `Store`, the
`Authorizer`) panicked or called `runtime.Goexit` before anything was
written, and net/http closed the connection.

### `agent.Metrics`

```go
OnPoll(d time.Duration, err error)
OnEvent(fs agent.FunctionSet, t schedule.Transition)
OnResponse(fs agent.FunctionSet, status uint8, err error)
```

### Counters

What a limit leaves out is counted where it happens, and read on demand:

| Call | Counts |
|---|---|
| `Agent.EventStats(fs)` | `Refused`: the events of the polls the agent left out beyond `Config.MaxEvents`. `Coalesced`, `Dropped`: the transitions a handler did not get because it had fallen behind |
| `Agent.DroppedObservations()` | the log records and `Metrics.OnPoll` and `Metrics.OnResponse` calls dropped because 64 already waited for the agent's observation goroutine, or because the agent was closed |
| `Scheduler.Stats()` | the same, for one `schedule.Scheduler`; `Dropped` also counts the transitions `Close` discarded |
| `Client.DroppedObservations()` | the log records and `Metrics` calls dropped because 64 already waited for the client's observation goroutine |
| `Client.AbandonedCallbacks()`, `Client.AbandonedTotal()` | the calls of a `RetryPolicy` of the application the client stopped waiting for after 1 s (or at the end of the call's context): those still running, and all of them; the request was not sent again |
| `NotificationHandler.BusyAnswers()` | the notifications answered 503 at once because another of their subscription was being handled |
| `Advertisement.WriteErrors()`, `Advertisement.DroppedLogRecords()` | the packets the transport did not write (logged one record at a time, with the count so far); the log records dropped because 16 already waited for the `Logger` |
| `discovery.BrowseDroppedLogRecords()` | the log records of every `Browse` dropped because 16 already waited for its `Logger`, or because its browsing had ended |
| `Server.Stats()` | `RefusedResources`: the resources clients were refused beyond `Config.MaxDeviceResources`. `TrimmedResources`: the items of lists clients post to that the server deleted to keep `Config.MaxListItems`. `RefusedNotificationURIs`: the notificationURIs `Config.NotificationURIAllowed` refused, at a POST or PUT and before deliveries. `NotificationSlotTimeouts`: the attempts to deliver a notification that found no slot within 30 s, of their owner's share or of `Config.NotificationWorkers`. `EventStatusWriteTimeouts`: the writes of an event's status that did not finish within 30 s. `DroppedEventTransitions`: the transitions `EventMetrics` was not told of, beyond its queue of 256 or discarded by `Close`. `DiscardedStatusWrites`: the event status writes `Close` discarded. `DiscardedNotifications`: the subscriptions whose notification `Close` cut short. `WithheldNotifications`: the notifications not sent because the owner of the subscription is a device the server has no record of |

### A Prometheus adapter, in your code

```go
type promServer struct {
	server.NopMetrics
	requests *prometheus.HistogramVec // labels: method, resource, status
}

func (m promServer) OnResponse(method, resource string, status int, d time.Duration) {
	m.requests.WithLabelValues(method, resource, strconv.Itoa(status)).Observe(d.Seconds())
}

srv, err := server.New(server.Config{Metrics: promServer{requests: ...}})
```

## Facts

Besides the aggregate metrics, the server and the notification handler
report each request as a typed fact, keyed so that the facts of one
request can be joined. Each is reported once its stage is done, and says
nothing of a later one. A fact callback that panics is stopped and logged;
it changes no answer.

| Callback | Stage | Key | Says |
|---|---|---|---|
| `server.Config.OnAuthorization(AuthorizationDecision)` | the `Authorizer` decided, before the server handles the request | `ID` (that of the request), or `Subscription` for a notification | `Outcome`: allowed, refused, failed (a panic or Goexit), ended (allowed too late); `Status` of the refusal; `Err`; the client's `LFDI` and `Role` |
| `server.Config.OnRequestDone(RequestReport)` | the server handed its answer to the `http.ResponseWriter`, or wrote none | `ID`, from 1 since `New`, and the client's `LFDI` when `Identified` | `Status` (0 for none), `Outcome` (answered, no certificate, not found, invalid, too large, forbidden, resource limit, notification URI, refused, decision ended, closed, failed, not answered, ...), `Resource`, `Err`, `Duration` |
| `server.Config.OnResponse(ctx, href, doc)` | a Response of a device was stored, before the answer | `href` | the Response document |
| `client.NotificationConfig.OnNotification(NotificationReport)`, `agent.Config.OnNotification` | the handler answered a request | `Subscription` (the Notification's subscriptionURI, once decoded), `RemoteAddr` | `Outcome`: taken, duplicate, refused, ended, method not allowed, unsupported type, too large, invalid, not taken, not answered; `Status`; `Err` |

`ID` and `LFDI` are keys, not metric labels: use `Outcome`, `Method` and
`Resource` as labels. A status below 400 says the server changed its
resources, not that the client received the answer or a device acted on
it. Without these callbacks nothing is built: the unset path allocates
as before (`TestServeHTTP_AllocationBudgetUnset`,
`TestNotificationHandler_AllocationBudgetUnset`).

The agent reports what it posts: `agent.Metrics.OnResponse` with the
status of each Response. A handler that failed gets no Response that says
the device started or completed the event; one that returns an
`*agent.ResponseError` gets a Response of its status.

## Callbacks

The library calls code of the application on goroutines of its own. What
each may do:

| Callback | Called on | While it runs | May call `Close` |
|---|---|---|---|
| `agent.Config.OnAssignments`, `OnFile`, `OnDefaultDERControl` | the agent's delivery goroutine, one call at a time | the poll waits up to 10 s for its result, then logs at Warn level and polls on; the polls meanwhile leave it the latest value | yes: that `Close` does not wait for it |
| `agent.Config.OnDERControl` and the other handlers of events | a goroutine of the agent per function set, one transition at a time | the transitions and Responses of that function set wait, within `MaxEvents`; the other function sets and the polls go on | yes: that `Close` does not wait for the handlers |
| `agent.Config.Readings` | the metering goroutine of `Run` | the next post of readings waits; `Run` returns without waiting for it | yes |
| `agent.Metrics` | `OnPoll`, `OnResponse`: the agent's observation goroutine. `OnEvent`: the goroutine of the handler | `OnPoll`, `OnResponse`: nothing waits; calls beyond 64 waiting are dropped and counted (`Agent.DroppedObservations`). `OnEvent`: as for the handler | yes |
| `server.Metrics.OnRequest`, `OnResponse` | the goroutine `net/http` serves the request on | the request waits | yes |
| `server.Config.Authorizer`, `OnAuthorization`, `OnRequestDone`, `OnResponse`, `NotificationURIAllowed` | the goroutine `net/http` serves the request on; for a notification, the goroutine that delivers it | the request, or that subscription, waits | yes: an `Authorizer` that allows after it refuses (`ErrDecisionEnded`) |
| `client.NotificationConfig.Authorize`, `OnNotification`, the `handle` function | the goroutine `net/http` serves the notification on | the notification waits; while `handle` runs, another notification of its subscription is answered 503 with `Retry-After` at once (`NotificationBusy`, counted by `BusyAnswers`), and no lock of the handler is held | n/a |
| `server.NotificationMetrics` | the goroutine that delivers the notifications of the subscription | that subscription waits | yes: that `Close` does not wait for the deliveries |
| `server.EventMetrics` | a goroutine of the server, after the state is written, in order | the next transitions wait in a queue of 256; beyond it they are dropped and counted (`Stats.DroppedEventTransitions`); the states are written all the same | yes: that `Close` does not wait for it |
| `client.Metrics`, `client.AttemptMetrics` | the client's observation goroutine, with its `Logger` | nothing waits; calls beyond 64 waiting are dropped and counted (`Client.DroppedObservations`) | n/a |
| `client.Config.RetryPolicy` (of the application) | a goroutine of its own | the call waits 1 s at most, and within its context; then the request is not sent again, and the call is abandoned and counted (`Client.AbandonedCallbacks`, `Client.AbandonedTotal`) | n/a |
| `ieee20305.Logger` | any of them; for an `agent.Agent` and a `client.Client`, its observation goroutine; for `discovery.Advertise` and `discovery.Browse`, a goroutine of their own; for `tlsccm.NewListener`, a goroutine of the listener's own (see [tlsccm](tlsccm/README.md)) | what logs waits; an agent, a client, an advertisement, a browser and a `tlsccm` listener wait for nothing: a record that finds 64 (agent, client, listener) or 16 (advertisement, browser) waiting is dropped and counted (`Agent.DroppedObservations`, `Client.DroppedObservations`, `Advertisement.DroppedLogRecords`, `BrowseDroppedLogRecords`) | no |

A handler, a `Metrics` method or `Readings` that does not return normally
is stopped where the library calls it. The library logs that at Error
level, as `<callback> did not return normally: <value>` followed by the
stack of the goroutine, once it holds none of its locks, and goes on: a
handler or a function of a poll as if it had returned an error (the poll
fails and is tried again; of the Responses of the event, those that do
not say the device started or completed it are posted), a `Metrics`
method as if it had returned. An event handler, an `EventMetrics` method
or a `NotificationURIAllowed` on a notifier's goroutine that calls
`runtime.Goexit` ends that goroutine; the library goes on, with the next
transition, state or change, on another. A server's `Authorizer` that
panics refuses with 500; a fact callback (`OnAuthorization`,
`OnRequestDone`, `OnResponse`, `OnNotification`) that panics is stopped
and changes no answer. A `Logger` method that does not
return normally loses its entry; an agent and an advertisement log that at
Error level and go on with the next on a new goroutine. On a server's notifier goroutines, code
of the application that panics or calls `runtime.Goexit` (a hook that
reads the resource, the `Store`, the `Profile`'s codec,
`NotificationRetry`, the `NotificationClient` and its `Transport`) ends
that attempt only: it is logged at Error level, reported to
`NotificationMetrics.OnNotification` as a notification that failed, and
the subscription stays, notified at its next change. On the goroutine
that writes the state of an event, a `Store` that panics or calls
`runtime.Goexit` is logged at Error level and leaves the state of that
transition unwritten, and the writes go on. Elsewhere, other code
the application gives the library (a `Store`, `Hooks`, a `FlowPolicy`, a
`RetryPolicy`, a `Clock`, a `PacketTransport`'s `ReadPacket` and
`Close`) is not stopped: it must return. A `PacketTransport.WritePacket`
that panics fails its packet, which is logged at Warn level; one that
ends its goroutine is logged at Error level, and the advertisement goes
on on a new goroutine.

A `Close` does not wait for these callbacks, on any goroutine: it waits
until none of the library's goroutines runs library code, and counts
those it left in application code (`Server.AbandonedCallbacks`,
`Agent.AbandonedCallbacks`) until each returns. What they do after `Close`
changes nothing: a change of the store fails with `ErrClosed`, a delivery
whose context ended is not retried, `EventMetrics` is told of no
transition, and an agent's Response is posted with a context that ended.

## Retries

Retries are configured, not hidden:

| Where | Setting | Default |
|---|---|---|
| Client | `Config.RetryPolicy`, `Config.RetryPOST` | `NoRetry()` |
| Agent | `Config.Backoff` | from 1 s up to 5 min, with jitter, without end, except after errors waiting does not fix |
| Server notifications | `Config.NotificationRetry`, `Config.NotificationCancelAfter` | a 5xx (503, 429 too) from 1 s up to 5 min, with jitter, for up to 24 h; a 4xx, a transport error or a timeout cancels at once |

`ieee20305.ExponentialBackoff` retries what `ieee20305.Retryable` says may
succeed, and honours a server's `Retry-After`, up to 24 hours. Write your own
`RetryPolicy` for anything else. Retries show in the Debug log, in
`client.AttemptMetrics.OnRetry`, and in the Warn lines of the agent and
the notifier.

## Tracing a session

To see the documents themselves, wrap the server's handler or the client's
transport. The interop suite does this with `IEEE20305_INTEROP_TRACE=1`;
see `interop/server_test.go`.
