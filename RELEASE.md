# go-ieee20305 Releases

Releases are cut with the `Release` workflow (semantic versioning, annotated
tag, GitHub release). The section of the version below, up to the `---` that
ends it, is the release's notes. Before v1.0.0 a minor release may change the
API. From v0.5.0 the nested module tlsccm is released on its own, with its
notes in [tlsccm/RELEASE.md](tlsccm/RELEASE.md).

## v0.18.1

**Date:** 2026-12-13
**Previous release:** v0.18.0

### Summary

An agent under the CSIP-AUS profile reads its tariffs: the pricing
function set took only the base TariffProfile, and the CSIP-AUS codec
decodes a TariffProfileList into `*csipaus.TariffProfile`, so every tariff
of a CSIP-AUS server was skipped and `OnTimeTariffInterval` never called.

### Fixed

- agent: pricing takes a TariffProfile a profile's document embeds
  (`csipaus.TariffProfile`), as the scheduler already takes the events
  of a profile. With an agent of the CSIP-AUS profile against ANU's Envoy
  (ieee20305-interop v0.4.4, csip-aus fixture) the active import and
  export intervals and their prices now reach `OnTimeTariffInterval`,
  where none did. The agent does not read the CombinedTimeTariffIntervalList
  that CSIP-AUS adds to a TariffProfile (INTEROPERABILITY.md).

### Tests

- agent `TestPricingOfAProfile`: the TariffProfile of IEEE 2030.5 and that
  of CSIP-AUS are pricing programs, a nil one and other documents are not.
  It failed on v0.18.0 with "*csipaus.TariffProfile: [] false <nil>".
- e2e `TestCSIPAUSPricing`: a CSIP-AUS agent against this module's server
  configured for CSIP-AUS (`csipserver.Configure`) schedules a tariff
  interval active now, calls `OnTimeTariffInterval` with its
  `*csipaus.TimeTariffInterval` and posts its PriceResponses. On v0.18.0 no
  interval became active.
- interop `poll-pricing`: when the fixture has a tariff interval active
  from the start, an agent of this module on the device schedules it
  (`checkAgentActive`, which `poll-controls` now uses for DER too). Against
  Envoy with the csip-aus fixture of ieee20305-interop v0.4.6 it failed on
  v0.18.0 ("the agent has no active event of Pricing") and passes now.

---

## v0.18.0

**Date:** 2026-12-05
**Previous release:** v0.17.0

### Summary

A `client.Client` no longer runs the `Metrics` and `Logger` of the
application on the goroutine of its calls, and no longer waits without a
bound for a `RetryPolicy` of the application. Its `Metrics` and `Logger`
run on an observation goroutine of the client's, from a bounded queue
that drops and counts; a `RetryPolicy` of the application is waited for
one second at most, then abandoned and counted, and the request is not
sent again. An agent's poll loop, which makes its calls through its
`Client`, goes on while these block.

### Breaking

gorelease against v0.17.0: compatible, three additions (`Client.DroppedObservations`, `Client.AbandonedCallbacks`, `Client.AbandonedTotal`). No option restores the behaviour this release removes. These behaviours change:

- client: **`Metrics` (and `AttemptMetrics.OnRetry`) and the `Logger` run on the client's observation goroutine**, one at a time and in order, from a queue of 64; a call or record that finds it full is dropped and counted (`Client.DroppedObservations`). The goroutine runs only while calls or records wait for it.
  - Before: they ran on the goroutine of the call of the client (a `Get`, a `Post`, …), which waited for them; one that blocked held the call, and an agent's polls with it.
  - Now: a `Metrics` method or a record may come after the call of the client returned.
  - Who notices: code that reads its `Metrics` right after a call of the client returns, as tests do; wait for the counts instead. A test in a `testing/synctest` bubble can call `synctest.Wait`.
- client: **a `RetryPolicy` of the application runs on a goroutine of its own, and the call waits for its answer one second at most, and no longer than its context.** One that has not answered by then is abandoned and counted (`Client.AbandonedCallbacks` while it runs, `Client.AbandonedTotal`), logged at Warn level, and the default applies: the request is not sent again, and the call returns its error. One that panics or calls `runtime.Goexit` is logged with its stack, and the default applies. `ieee20305.NoRetry` and `ieee20305.ExponentialBackoff` are the library's and still run on the goroutine of the call.
  - Before: the call waited for it as long as it ran; a panic reached the caller of the client, and a `runtime.Goexit` ended the caller's goroutine.
  - Who notices: a `RetryPolicy` that takes longer than one second to decide (its answer is not used), or code that recovers the panics of its `RetryPolicy` around the calls of the client.

Migration:

```go
c, err := client.New(client.Config{Server: url, HTTPClient: hc, Metrics: m, Logger: log, RetryPolicy: p})
// After the calls, what the client did not tell or wait for:
dropped := c.DroppedObservations() // Metrics calls and log records beyond 64 waiting
gone := c.AbandonedTotal()         // calls of p the client stopped waiting for (1 s)
```

Consumers in the organisation (the org go.mod search finds ieee20305ctl and ieee20305-interop; the sast-triage probe modules are not consumers):

- ieee20305ctl: its `client.Config` (`internal/conn/conn.go:164`) sets no `Metrics`, `Logger` or `RetryPolicy`, and its agent's `Client` is that one: no change. Its agent's `Metrics` and `Logger` are the agent's, unchanged since v0.17.0.
- ieee20305-interop (`own/go-ieee20305/client.go:55`): sets no `Metrics`, `Logger` or `RetryPolicy`: no change.
- No other repository of the organisation imports the module.

### Added

- client: `Client.DroppedObservations`, `Client.AbandonedCallbacks`, `Client.AbandonedTotal`.

### Fixed

- discovery: right after `Advertisement.Close`, `AbandonedCallbacks` could count for a moment the goroutine of the advertisement's `Logger`, which had already returned from its last call. `Close` waits for that goroutine through its queue (`internal/lane`), and the queue reported the goroutine as ended before the worker's `End`, which takes it off the count, had run. The queue now reports the end after `End`. The agent, the server, the client and `Browse` were not affected: their counts do not depend on that report. Regression tests:
  - `TestCloseWithAHeldWriteIsBounded`: under `-race -count=200 -cpu 4` it failed before the fix with "AbandonedCallbacks = 2 with the write held, want 1", and in 98 of 100 runs with a yield forced after the end.
  - `TestOrderDropAndClose`: failed in about 1 of 2000 runs on v0.17.0.
  - Both pass in every run after the fix.

### Documentation

- ARCHITECTURE.md ("Application code": the client's `HTTPClient`, `Metrics` and `Logger`, `RetryPolicy`; the agent's poll loop), TESTING.md (the `client.Client` rows), API.md, OBSERVABILITY.md (Counters; Callbacks, where the `agent.Metrics` row now says that `OnResponse` runs on the observation goroutine, as it does since v0.17.0, and the `Logger` row names the browser).

### Tests

Each fails on v0.17.0.

| Row | Test | On v0.17.0 |
|---|---|---|
| C1, C8 | `TestCallsGoOnWhileMetricsAndLoggerBlock` (Metrics, Logger): 100 calls of `Get` while one blocks | "100 calls of Get do not return while the Metrics blocks" (and the Logger) |
| C1 | `TestPollsGoOnWhileTheClientMetricsBlock` (agent): the `Metrics` of the agent's `Client` held | "0 polls in 10s (PollRate 1s); B1 reached its handler: false" |
| C1, C6 | `TestARetryPolicyThatDoesNotAnswerIsAbandoned` | "Get does not return while its RetryPolicy does not answer" |
| C1, C6 | `TestARetryPolicyIsWaitedForWithinTheContext` | the call does not end with its context (the bubble deadlocks) |
| C10 | `TestARetryPolicyThatFailsIsLogged` (panic, goexit) | the panic reaches the caller; `runtime.Goexit` ends the caller's goroutine |
| C10 | `TestMetricsThatEndTheirGoroutineAreReported` | "test executed panic(nil) or runtime.Goexit": the `Metrics` ends the caller's goroutine |

- discovery: `TestBrowseLoggerThatBlocksHoldsNoBrowsing` and `TestBrowseWithAHeldTransport` first wait for the browsers of earlier tests to leave their transport and Logger. `BrowseAbandonedCallbacks` counts every `Browse`, and in a shuffled run one of an earlier test could return during theirs.
- e2e: `TestObservability` waits for the client's `Metrics`, which may come after its calls returned.
- internal/leakcheck: the runtime's cleanup and finalizer goroutines are also recognised by their entry function (`runtime.runCleanups`, `runtime.runfinq`, `runtime.runFinalizers`), because a goroutine dump need not name their creator. The goroutine checks of agent, discovery and server no longer count one that runs a cleanup (#36).

---

## v0.17.0

**Date:** 2026-12-05
**Previous release:** v0.16.0

### Summary

No code of the application runs any longer on the goroutines that every
event or every poll shares. A server's event timer and an agent's poll
loop read no clock of the application: they keep time by the operating
system's clock, corrected by the last reading, which requests (server) or
a goroutine of its own (agent) make. An agent tells `Metrics.OnResponse`
on its observation goroutine. A `schedule.Scheduler` calls
`Options.Conflicts` with no lock held. A `discovery` browser calls its
`Logger` on a goroutine of its own. `Close` of a server and of an agent
lets the work queued finish for one second, then discards and counts the
rest. A new server schedules the events of its store when it starts. A
server sends no notifications to a device it has no record of, and by
default an aggregator registers only the devices assigned to it.

### Breaking

gorelease against v0.16.0 reports seven compatible additions and no incompatible change. No option restores a behaviour this release removes. These behaviours change:

- server: **the timer of the events reads neither `Config.Clock` nor `Config.EventClock`, and `EventClock`'s `AfterFunc` is not called.**
  - Before: the scheduler's timer goroutine, which activates the events of every device, called `Now` (and `EventClock.AfterFunc`); a call that blocked held every event of every device in its state.
  - Now: the server reads `EventClock.Now` when a request or an `Admin` call changes the store, and `Clock` wherever it needs the time, on the goroutines of requests, `Admin` calls, status writes and notifications; between two readings it keeps the time of the events by the operating system's clock, corrected by the last reading, with timers of the operating system.
  - Who notices: a test that drives the events with a fake `EventClock` and its `AfterFunc`. Advance the fake clock, then change a resource (any change reads it), or run the test in a `testing/synctest` bubble and let time pass.
- agent: **`Config.Clock` is read in `New` and then once per poll on a goroutine of its own, and its `AfterFunc` is not called.**
  - Before: the scheduling called `Now` and `AfterFunc` on `Run`'s goroutine and on their timers; a call that blocked stopped the polls.
  - Now: a reading that has not returned when the next is due leaves that one out; between readings the agent keeps time as the server does. `Close` abandons a goroutine held in the clock, counted (`AbandonedCallbacks`).
  - Who notices: a test that drives an agent's events with a fake clock's `AfterFunc`; let a poll read the clock after advancing it.
- agent: **`Metrics.OnResponse` runs on the agent's observation goroutine**, with the `Logger` and `Metrics.OnPoll`, from the same queue of 64 (`DroppedObservations`).
  - Before: it ran on the goroutine that posted the Response, the poll loop for a Response sent again, and a call that blocked stopped the polls.
  - Who notices: code that expects `OnResponse` before the post of the Response returns, or none after `Run` returns.
- server, agent: **`Close` waits for the work queued for one second at most, then discards and counts the rest.**
  - Server: the status writes still to be made, the transitions queued for `EventMetrics` and the notifications queued get one second to finish; what is left is counted in `Stats.DiscardedStatusWrites`, `Stats.DroppedEventTransitions` and `Stats.DiscardedNotifications`. Requests that come meanwhile are answered 503.
  - Agent: the handlers get one second to take the transitions queued for them, with the agent's context, so that their Responses are posted; the transitions left are counted in `EventStats(fs).Dropped`; log records and `Metrics` calls after `Close` are dropped and counted (`DroppedObservations`).
  - Before: `Close` returned at once and dropped all of it, uncounted.
  - Who notices: code that measures how long `Close` takes (up to one second more when work is queued), or that reads these counters after `Close`.
- schedule: **`Options.Conflicts` is called with no lock of the `Scheduler` held**, by the `Upsert` or `UpsertAll` that adds or changes an event, once for each pair of overlapping events; the answers are kept until one of the two changes. `Close` counts the transitions it discards in `Stats().Dropped`; `Drain` (new) lets the subscribers take what is queued first.
  - Before: `evaluate` called it with the lock held, at every change, timer and query; one that blocked held the `Scheduler`, one that called it deadlocked, and one that panicked could leave the event applied.
  - Who notices: a `Conflicts` that is not a pure function of its two events (its answers are now kept), or that counts its calls.
- server: **the failure of `EventMetrics` (a panic or `runtime.Goexit`) is logged after its replacement starts, through the writers' queue.** Before, the `Logger` was called first, and one that blocked held every transition after it.
- server: **a status write keeps its slot until the `Store` returns**, so that at most 16 writes are in the `Store` at once, whatever it does with its context. The write is still counted after 30 s (`Stats.EventStatusWriteTimeouts`) and tried again when it failed.
  - Who notices: a `Store` that ignores the end of its context; while 16 of its calls are held, the next status writes wait.
- server: **a new server schedules the events of its store when it starts**: those that ended no longer ago than `EventRetention`. Their status follows from the time, as if the server had run all along. `New` fails when the store cannot list them.
  - Before: a server scheduled an event only when it was told of a change of it, and the status of the others stayed as the last server left it.
  - Who notices: a server over a persistent `Store` that holds events; their EventStatus is written at start.
- server: **a device the server has no record of** (an EndDevice found in a store of v0.10.0 or before) **is sent no notifications** until it posts its EndDevice or the operator provisions it (`Admin.ProvisionDevice`). The notifications so withheld are counted (`Stats.WithheldNotifications`); a cancellation withheld deletes its subscription.
  - Before: they were sent.
  - Who notices: a server over a store of v0.10.0 or before whose devices subscribed. Provision those devices to resume their notifications.
- server: **secure default: an aggregator registers only the devices the operator assigned it** (`DeviceSpec.ManagedBy`). First-claim enrolment, in which the first aggregator to post the EndDevice of an LFDI the server was not given registers and manages it (as CSIP-AUS aggregators enrol the devices of their sites), is an explicit opt-in: `Config.AggregatorFirstClaim`. Read the warning in [SECURITY.md](SECURITY.md#device-identity) before enabling it. `Config.AssignedDevicesOnly` is deprecated: it is the default, and set it overrides `AggregatorFirstClaim`.
  - Before: first claim was the default; `AssignedDevicesOnly` turned it off.
  - Who notices: a deployment whose aggregators enrol devices the operator did not provision: their posts are answered 403. Provision the devices with `DeviceSpec.ManagedBy`, or set `AggregatorFirstClaim`.
- discovery: **`Browse` calls its `Logger` on a goroutine of its own, from a queue of 16; a record that finds it full, or that comes after the browsing ended, is dropped and counted (`BrowseDroppedLogRecords`).** `BrowseAbandonedCallbacks` also counts a `Logger` call still in progress when the browsing ended.
  - Before: the goroutines that read the responses, deliver and write the queries called the `Logger`; one that blocked held the browsing, and the channel was not closed when the context ended.
  - Who notices: code that expects a record before the call that made it returns.

Migration:

```go
// A server whose aggregators enrol the devices of their sites by first
// claim (as before v0.17.0): opt in, knowing what it allows.
cfg := server.Config{AggregatorFirstClaim: true}
// The default instead: provision each device for its aggregator.
_, err := srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: device, ManagedBy: aggregator})

// After Close, the work Close discarded:
st := srv.Stats()
_ = st.DiscardedStatusWrites + st.DroppedEventTransitions + st.DiscardedNotifications
_ = ag.EventStats(agent.DER).Dropped
```

Consumers in the organisation (the org go.mod search finds ieee20305ctl and ieee20305-interop; the sast-triage probe modules are not consumers):

- ieee20305ctl (go-ieee20305 v0.16.0):
  - `cmd/client` sets `Metrics.OnEvent` and `Metrics.OnResponse` (`cmd/client/run.go:99,119`): `OnResponse` now runs on the observation goroutine, so its record can follow the post, and can follow the return of `Run`; it already waits after `Close` until `AbandonedCallbacks` is 0. `Close` takes up to one second more while a handler is slow. It sets no `Config.Clock`.
  - `cmd/server` implements `EventMetrics.OnEventTransition` (`internal/site/site.go:623`) and reports `Stats().DroppedEventTransitions` (`cmd/server/root.go:346`): the transitions `Close` discards are now in that count, and `Close` lets `OnEventTransition` take those queued for up to one second. It sets no `Clock` or `EventClock`, and runs on the memory store, so the events loaded at start and the devices with no record do not apply.
  - Its flag `--assigned-devices-only` (`cmd/server/root.go:71`) sets the deprecated `AssignedDevicesOnly`: it still compiles, and is now the default. Without the flag its servers now refuse first-claim enrolment by aggregators; the devices of its seeds with `managed_by` (`internal/site/site.go:431-436`) register as before. To keep first claim, it needs a flag for `AggregatorFirstClaim`; that belongs to its adoption of this release, in its own PR.
- ieee20305-interop (`own/go-ieee20305`, go-ieee20305 v0.16.0): runs a server with `InBandRegistration` and no aggregator, on the memory store, and no `Clock`; `Close` takes up to one second more when work is queued. No other change applies.
- No other repository of the organisation imports the module.

### Correction to v0.16.0

The notes of v0.16.0 said that the status of events is written "at most
16 at once". That held only for a `Store` that returns when its context
ends: a write freed its slot after 30 s whether or not the `Store` had
returned, so with a `Store` that ignores its context more than 16 writes
could be in it at once. From v0.17.0 a write keeps its slot until the
`Store` returns (see Breaking).

### Added

- server: `Config.AggregatorFirstClaim`; `Stats.DiscardedStatusWrites`, `Stats.DiscardedNotifications`, `Stats.WithheldNotifications`.
- schedule: `Scheduler.Drain`.
- discovery: `BrowseDroppedLogRecords`.

### Deprecated

- server: `Config.AssignedDevicesOnly`, now the default.

### Documentation

- ARCHITECTURE.md (Events; "Application code": the shared goroutines, the clocks, `Options.Conflicts`, `Close`), TESTING.md (the C1 to C12 rows of the tests below; the agent's C12 is no longer n/a: `TestC12NothingConfigured`), API.md, OBSERVABILITY.md (Counters), SECURITY.md (the first-claim warning), LIMITATIONS.md.

### Tests

Each fails on v0.16.0.

| Row | Test | On v0.16.0 |
|---|---|---|
| C1 | `TestEventTimerRunsNoApplicationClock` (`Clock`, `EventClock`): events at +10 s and +20 s while a clock read on the timer blocks | "events that started 59m50s and 59m40s ago: Active false, false"; `EventClock.AfterFunc` called |
| C1, C7 | `TestPollsGoOnWhileOnResponseBlocks`: `Metrics.OnResponse` held on a Response sent again | "0 polls in 10s (PollRate 1s)" |
| C1 | `TestPollsGoOnWhileTheClockBlocks`: `Config.Clock` held | "1 polls in 10s (PollRate 1s)" |
| C1, C2 | `TestConflictsRunsWithNoLockHeld` (Blocks, Reenters) | `Stats`, `Events` and `Cancel` do not return while `Conflicts` blocks; a `Conflicts` that calls `Events` deadlocks |
| C2, C7 | `TestConflictsAskedAgainAfterAConcurrentChange`: a `Conflicts` that upserts another event | the `Upsert` does not return |
| C4 | `TestConflictsThenClosed`: a `Conflicts` that closes the `Scheduler` | the `UpsertAll` does not return |
| C10 | `TestConflictsThatPanicsEndsOnlyItsUpsert` | the event of the `Upsert` whose `Conflicts` panicked is applied |
| C5 | `TestConflictsAskedOncePerPair` | "Conflicts called 5 times after the timer, a query, a removal and a cancellation, want 1" |
| C10 | `TestEventMetricsFailureLogHoldsNoTransition` (Goexit, panic): a `Logger` that blocks on the failure record | "EventMetrics told of 0 of 5 transitions" |
| C5, C6 | `TestStatusWritesInTheStoreStayWithinTheirSlots`: a `Store` that ignores its context | "64 status writes in the Store at once after 2m0s, of at most 16" |
| C11 | `TestCloseCountsTheEventTransitionsItDiscards` (server) | "Close discarded 10 transitions queued for EventMetrics and counted 0" |
| C11 | `TestCloseDrainsStatusWritesAndEventMetrics` | "EventMetrics told of 0 of 10 transitions"; the events are not Active |
| C11 | `TestCloseCountsTheTransitionsItDiscards` (agent) | "Close discarded 2 transitions … and counted 0"; "DroppedObservations went up by 0, want 1" |
| C11 | `TestCloseDrainsTheQueuedTransitions` (agent) | "1 of 3 transitions handled"; "0 Responses posted, want 3" |
| C11 | `TestCloseCountsTheTransitionsItDiscards` (schedule) | "Close discarded 2 of 3 Received transitions and counted 0 (Stats.Dropped)" |
| C9 | `TestEventsOfTheStoreAreScheduledAtStart`: a new server over the store of the last | the scheduler of the new server knows no event; the event is not Active after 1m |
| C1, C5 | `TestNoNotificationsToADeviceWithNoRecord`: two devices with no record of one party, a listener that never answers, and a recorded device | "1 deliveries held and 2 made, want none held and the one of the recorded device" |
| — | `TestAnAggregatorRegistersOnlyItsAssignedDevicesByDefault` | "an aggregator registers an LFDI the server was not given: 201, want 403" |
| C1, C8, C11 | `TestBrowseLoggerThatBlocksHoldsNoBrowsing` | "21 of 40 responses not read while the Logger blocks"; the channel is not closed after the context ended |
| — | `TestRuntimeCleanupsAreNotLeaks` (`internal/leakcheck`): a goroutine of the runtime that runs a cleanup | reported as a leak |

---

## v0.16.0

**Date:** 2026-12-05
**Previous release:** v0.15.0

### Summary

A server no longer makes one device's changes wait for another's. The
mirrors of a device, and its Responses in a list, are reserved per
device: a `Store` that is slow or does not return in one device's post
holds that device only. A reservation is waited for 30 s at most,
whatever the context of the request. The work of a post of mirror
readings is bounded: the resources of the device are counted once per
post, and a client's post is refused beyond 4096 items. Matching a change
against the list subscriptions reads no store. The status of each event
is written on a goroutine of its own, bounded to 30 s: a write held in
the `Store` holds its event only.

### Breaking

gorelease against v0.15.0 reports one compatible addition (`Stats.EventStatusWriteTimeouts`). Five behaviours change:

- server: **a change waits for its domain 30 s at most, then fails with `ieee20305.ErrUnavailable`** (503), whatever its context.
  - Before: it waited as long as its context allowed; a request without a deadline waited for as long as the domain was held.
  - Who notices: an application whose `Store` takes longer than 30 s for one change; the changes of that domain that wait behind it now get 503.
- server: **the mirrors and readings of a device, and its Responses in a list, are reserved per device.**
  - Before: the creations in `/mup`, or in one ResponseList, of every device waited for each other.
  - Now: a post of a mirror reserves the device's mirrors and, when what it creates counts against `Config.MaxDeviceResources`, the device's budget, for the whole post; a Response reserves the device's Responses in that list.
  - Who notices: nobody, unless a `Store` relied on the server to serialize the creations of different devices in one list. A `Store` must be safe for concurrent use.
- server: **a client's post of mirror readings that would create or update more than 4096 items** (or `Config.MaxListItems`, when greater) **is refused with 413**, and stores nothing. The items are the MeterReadings, their ReadingTypes and Readings, the ReadingSets and their Readings. An operator's post is not bounded.
  - Who notices: a device that posts more than 4096 readings at once. Beyond `Config.MaxListItems` they were trimmed after the post anyway.
- server: **the status of an event is written on a goroutine of its own**, at most 16 at once and one at a time per event, with a context that ends after 30 s.
  - Before: one goroutine wrote the status of every event, with `context.Background`; one `Store` call that did not return, or a reservation that stayed held, stopped every later status write.
  - Now: a write that does not finish within 30 s frees its slot and is counted (`Stats.EventStatusWriteTimeouts`); one that failed then is tried again, unless a later transition of its event replaced it. The writes of different events may reach the `Store` and `EventMetrics` in another order than before; those of one event keep theirs. The writes log through a queue of 64 of their own.
  - Who notices: a `Store` that counts on one writer, or code that reads the order of the transitions of different events in `EventMetrics`.
- server: **the resources of a device the server has no record of (Unrecorded) are refused before their budget is reserved.** Before, such a request waited for any other of those devices before it was refused. The answer, 403, is the same.

### Added

- server: `Stats.EventStatusWriteTimeouts`.

### Documentation

- ARCHITECTURE.md (Events; `Store` in "Application code"), API.md (Concurrency), OBSERVABILITY.md (Counters, Callbacks), and the docs of the reservations.

### Tests

Each fails on v0.14.0, whose server code v0.15.0 keeps.

| Row | Test | On v0.14.0 |
|---|---|---|
| C1 | `TestAHeldPostHoldsNoOtherDevice` (a mirror, a Response): while one device's `Store` call is held, three other devices post to the same list | the other posts do not return |
| C1 | `TestALongMirrorPostHoldsNoOtherDevice`: the default MemStore, one device's post of 4000 readings halfway through; another device posts a mirror | the other post does not return |
| C5 | `TestAMirrorPostCountsResourcesOnce`: a `Store` that is no OwnerCounter is read once per post to count the resources | 205 reads for 200 readings |
| C5 | `TestAMirrorPostIsBounded` | 4096 readings are stored |
| C5 | `TestMatchingAChangeReadsNoStore`: a post reads the store as often with 50 list subscriptions as with none | 2607 reads of list members against 7 |
| C1, C6 | `TestAHeldStatusWriteHoldsOnlyItsEvent`: 50 events become Active while the write of another is held; the held write is counted after 30 s | no other event is written |
| C2, C6 | `TestAStoreThatCancelsTheEventItWrites` | the write waits for itself |
| C5, C6 | `TestAReservationWaitIsBounded` | the wait does not end |
| C5 | `TestAnUnrecordedDeviceWaitsForNoOne` | the request waits |

---

## v0.15.0

**Date:** 2026-12-05
**Previous release:** v0.14.0

### Summary

Application code no longer runs on the goroutines that do the library's
protocol work, in four places. A `schedule.Scheduler` calls its `Clock`
with no lock held. An agent runs `OnAssignments`, `OnFile` and
`OnDefaultDERControl` on a delivery goroutine and waits for each at most
10 s, and runs its `Logger` and `Metrics.OnPoll` on an observation
goroutine with a bounded queue. A `client.NotificationHandler` answers a
notification of a subscription that is being handled with 503 at once
instead of holding it. A `discovery` advertisement calls its `Logger` on
a goroutine of its own, so that a blocked `Logger` holds no answer.

This is follow-up work on CONC-R01 and CONC-R02 (otfabric/engineering
policy 1.8) for this repository. Five API additions; the behaviour
changes are listed under Breaking.

### Breaking

gorelease against v0.14.0 reports five compatible additions and no incompatible change. Five behaviours change:

- schedule: **the `Scheduler` calls `Clock.Now`, `AfterFunc` and the timer's `Stop` with no lock held, and `Close` calls no method of the `Clock`.**
  - Before: the `Scheduler` called them with its lock held. A `Clock` that blocked held every method of the `Scheduler`, and one that called the `Scheduler` deadlocked.
  - Now: a `Clock` may call the `Scheduler`. A blocked `Now` or `AfterFunc` holds only the call that made it. `Close` stops only a timer of the standard library (`*time.Timer`); the timer of another `Clock` is left to fire, and its call finds the `Scheduler` closed and changes nothing. Two reads of the clock that race are put in order: a read that a later read overtook counts as the later one.
  - Who notices: a `Clock` that counts on the `Scheduler`'s lock, or that expects `Close` to stop its timers. The fake clocks of the tests of this repository needed no change but one count.
- agent: **`OnAssignments`, `OnFile` and `OnDefaultDERControl` run on the agent's delivery goroutine, one call at a time, with a context that ends when the agent is closed.**
  - A poll hands its call over and waits up to 10 s for its result; its error fails the poll as before. One that has not returned by then is logged at Warn level and goes on, and the poll goes on without it. Its later error is logged. The polls that come while it runs leave it the latest value: assignments and the default control are coalesced, Files are queued by href, each delivered once.
  - Before: they ran on the goroutine of `Start` or `Run`, with its context, and a call that blocked stopped the polls.
  - Who notices: code that reads the context of `Run` in these callbacks, or that counts on a poll never going on without them.
- agent: **the `Logger` and `Metrics.OnPoll` run on the agent's observation goroutine, in order, from a queue of 64; a record or a call that finds it full is dropped and counted (`Agent.DroppedObservations`).**
  - Before: they ran on the goroutine that logged or polled, which waited for them.
  - What may still run after `Close` or `Run` returns: the records and calls queued by then. `AbandonedCallbacks` counts the goroutine until it ends.
  - Who notices: code that expects a record or an `OnPoll` call before the call that made it returns, or none after `Run` returns.
- client: **a notification of a subscription whose previous notification is still being handled is answered 503 with `Retry-After: 1` at once** (`NotificationBusy`, counted by `NotificationHandler.BusyAnswers`). The server retries it.
  - Before: it waited for its turn for as long as its request lasted, then got 503 (`NotificationEnded`). A `handle` function that posted to its own handler waited for its own request's context.
  - Who notices: a server, or a test, that sends notifications of one subscription at the same time and expects them all to be taken without a retry.
- discovery: **an advertisement calls its `Logger` on a goroutine of its own, from a queue of 16; a record that finds it full is dropped and counted (`Advertisement.DroppedLogRecords`). A packet the transport did not write is counted (`Advertisement.WriteErrors`) and logged with the count so far, one record at a time.**
  - Before: the goroutines that read queries and write packets called the `Logger`, and a `Logger` that blocked held the answers. Each failed packet was logged.
  - Who notices: code that counts the warnings of failed writes; read `WriteErrors` instead.

Consumers in the organisation:

- ieee20305ctl (go-ieee20305 v0.14.0, `cmd/client`): sets `OnAssignments`, `OnDefaultDERControl`, `Metrics.OnPoll` and a `Logger`, all quick and writing to a locked writer, and reads no context in them. Its `poll`, `poll_failed` and `start_failed` records now come from the observation goroutine: a record of the last poll can follow the return of `Run`. If its output must be complete when the command ends, wait after `Close` until `AbandonedCallbacks` is 0. It serves the agent's `NotificationHandler`: a server that sends two notifications of one subscription at once gets 503 for the second and retries.
- ieee20305-interop (`own/go-ieee20305`, go-ieee20305 v0.9.1): uses `client.NewNotificationHandler`; no change until it moves to this release, then the busy answer applies to its notification scenarios.
- No other repository of the organisation imports the module.

### Added

- agent: `Agent.DroppedObservations`.
- client: `NotificationBusy`, `NotificationHandler.BusyAnswers`.
- discovery: `Advertisement.WriteErrors`, `Advertisement.DroppedLogRecords`.

### Documentation

- API.md (Concurrency, agent, client, discovery), ARCHITECTURE.md ("Application code": the `Logger` and `Clock`, the poll callbacks of the agent, `Metrics.OnPoll`, the `NotificationHandler`), OBSERVABILITY.md (Callbacks, Counters), TESTING.md (C1, C7, C8, C10 and C11 of `agent`; C1 of `client`; C8 and C10 of `discovery`; `schedule`), and the docs of `schedule.Clock`, `agent.Config`, `agent.Metrics`, `client.NotificationHandler` and `discovery.AdvertiseOptions.Logger`.

### Tests

Each of these fails on v0.14.0: the call does not return, or the polls or answers stop.

| Row | Test | On v0.14.0 |
|---|---|---|
| C1 (schedule) | `TestC01BlockingClockHoldsOnlyItsCall`: a `Now` or `AfterFunc` that blocks holds no other call | the other calls do not return |
| C2 (schedule) | `TestC02ReentrantClock`: `Now`, `AfterFunc` and `Stop` call the `Scheduler` | deadlock |
| C11 (schedule) | `TestC11CloseWithABlockedClock` | `Close` does not return |
| C11 (agent) | `TestC11CloseWithAHeldClock`: `Close` and `Events` return while a clock read is held | they do not return |
| C1 (agent) | `TestC01HeldPollCallbackDoesNotStopPolling`: each of `OnAssignments`, `OnFile`, `OnDefaultDERControl`, `Metrics.OnPoll` and the `Logger` held, the polls go on | the polls stop |
| C1 (client) | `TestC01BusySubscriptionAnswers503AtOnce`; `TestHandleMayPostToItsOwnHandler` | the second notification waits for its request to end |
| C8 (discovery) | `TestC08BlockedLoggerHoldsNoAnswer` | no answer is written while the `Logger` blocks |

Also new: `TestNowOrdersRacingReads` (schedule); `TestC08BlockedLoggerDropsAndCounts` (C8: records beyond 64 are dropped and counted), `TestLoggerGoexitIsReported`, `TestPollCallbackGoexit`, `TestLateErrorIsLoggedAndClosedDelivers`, `TestQueuedFileNoLongerListed` (agent); `TestLoggerGoexitIsReported` (discovery); and the tests of the bounded queue they share (`internal/lane`).

---

## v0.14.0

**Date:** 2026-12-04
**Previous release:** v0.13.0

### Summary

The server serializes each change only with the changes of its own
domain, and waits for that domain within the change's context. The
domains are a device's registration, a list, a device's mirrors, a
budget, and a resource whose EventStatus the server keeps. Before, all
registrations waited on one lock, and lists and nodes waited on locks
that no context ended.

A registration that the store left unfinished is read back before the
device's next change. The Logger is no longer called while a domain is
held. In `discovery`, `Advertisement.Close` and the end of `Browse` no
longer wait without a bound for a transport whose `Close` or `ReadPacket`
does not return; the goroutines left in the transport are counted. One
API addition; the behaviour changes are listed under Breaking.

The policy pin moves from 1.7 to 1.9 (otfabric/engineering policy 1.8,
CONC-R01 and CONC-R02 for application code; policy 1.9, GO-001 with the
Go floor at 1.26). Every finding of the policy 1.8 review of this
repository is closed, in v0.10.0 to v0.14.0 and tlsccm v0.4.1 to v0.6.0.

Findings of the policy 1.8 review (`audit/reviews/policy-1.8/go-ieee20305.md`
in otfabric/engineering):

- **Closed:** SEP-4: the `Store` and the `Logger` ran under the registration lock and the locks of lists and nodes, and a `Store` change that did not finish was not treated as uncertain (C9).

### Breaking

gorelease against v0.13.0 reports one compatible addition (`discovery.BrowseAbandonedCallbacks`). Six behaviours change:

- server: **a change waits for its domain within its context, then fails with `ieee20305.ErrUnavailable`** (503 over HTTP).
  - Before: a registration, `ProvisionDevice`, `Register`, `RemoveDevice` or a DELETE of an EndDevice waited for every other registration in progress, without a bound. The writes of an event's resource, and the creations in a Response or mirror list, waited without a bound for the one in progress.
  - Now: only the changes of the same device, list, mirrors, budget or resource wait, and each waits only as long as its context allows.
  - Who notices: an application whose `Store` blocks, and whose clients or `Admin` calls change the same device at the same time. Those calls now get 503 or the error, where before they waited.
- server: **a `Store` that calls `Admin` with the context it was given, for the domain it is writing or one before it, gets `ieee20305.ErrConflict` at once.**
  - Before: such a call waited for itself forever, or for every registration.
  - Who notices: a `Store` that calls `Admin` while it writes. Calling `Admin` for another device, list or resource, later in the order, still works.
- server: **a registration whose change failed, and which the server could not undo, leaves the device uncertain.**
  - The device's next change first reads it back from the store, as a start does (its record and its EndDevice), and fails with `ieee20305.ErrUnavailable` until that read succeeds.
  - Before: the server kept what it believed, and a device whose EndDevice the store had stored, though the call failed, got a second EndDevice.
  - The `Store` contract now says that a call that returned changes nothing afterwards.
  - Who notices: an application with a `Store` that fails after it has committed a change, or that commits after it returned.
- server: **an item whose creation failed partway is deleted** (its node, parts and membership), instead of being left in the store.

- discovery: **`Advertisement.Close` waits for the transport's `Close` and its `ReadPacket` for at most one second** after the goodbyes, then returns an error that matches `ieee20305.ErrTimeout`.
  - Before: `Close` called the transport's `Close` and then waited for `ReadPacket` to return, both without a bound.
  - What may still run after `Close` returns: the goroutine in that `Close` or `ReadPacket`, until it returns. `AbandonedCallbacks` counts it.
  - A transport `Close` that panics or calls `runtime.Goexit` is now an error of `Close`.
  - Who notices: an application whose `PacketTransport.Close` does not unblock `ReadPacket`, which its contract requires. The transport of `NewMulticastTransport` does.
- discovery: **when `Browse`'s context ends, its channel is closed without waiting for the transport.**
  - The transport is closed on a goroutine of its own.
  - The queries after the first are written on a sender goroutine, from a queue of 16. A query that finds the queue full is dropped and logged, and the browser queries again later.
  - A goroutine still in the transport's `ReadPacket`, `WritePacket` or `Close` is counted by `discovery.BrowseAbandonedCallbacks` until it returns, and a query queued at that point is not written.
  - Before: the channel was closed only once the transport had closed and its `ReadPacket` had returned. Before that, a `WritePacket` that blocked held the delivery of services.
  - Who notices: code that expects the transport to be closed as soon as the channel closes. With the transport of `NewMulticastTransport`, it closes at once.

### Added

- discovery: `BrowseAbandonedCallbacks`.

### Changed

- The repository pins otfabric/engineering policy 1.9 (`.otfabric/policy.yaml`, mode `enforce`), and the documentation check runs `otfabric-policy` v1.9.0. AGENTS.md says so.

### Fixed

- server: registrations of one aggregator in progress at the same time count against `Config.MaxManagedDevices`. Before, the registration lock made them wait for each other instead.
- server: the `Logger` is called after the server releases the domain it logs about: a registration, a trim of a list, the readings of a mirror.

### Documentation

- API.md (Concurrency), ARCHITECTURE.md (`Store`, `Logger` and the `discovery` `PacketTransport` in "Application code"), TESTING.md (C1, C2, C3, C5, C6, C9, C10 and C11 of `server`; `discovery`), and the `Store`, `Admin`, `Browse` and `Advertisement.Close` docs.

### Tests

The new tests are in `server/reserve_internal_test.go` and `discovery/lastout_test.go`. Each fails on the old behaviour: one registration lock, waits that ignore the context, no uncertainty and no undo.

| Row | Test | On the old behaviour |
|---|---|---|
| C1 | `TestAHeldStoreHoldsOneDevice`: while one device's registration is held, another device registers, is provisioned and is removed; the held device's next change gets 503 | another device's changes do not return |
| C5 | `TestEveryChangeWaitsWithinItsContext`: each domain is held and its change gets 503; also `TestRegistrationsInProgressCount` | they do not return |
| C6 | `TestConflictingChangesWaitWithinTheirContexts`: three rounds of 30 changes each fail at the end of their context, leaving no goroutine or waiter behind | they do not return |
| C2 and C3 | `TestAStoreThatCallsAdminWithItsContext`, `TestReservationOrder` | the registration does not return |
| C9 | `TestARegistrationThatDidNotFinish`, `TestARegistrationThatFailedIsUndone`, `TestReconcilingADevice`, `TestDeletionOfAnEndDeviceWhoseDeviceWent`, `TestTheEndDeviceListIsCreatedOnce` | the device is not uncertain; the failed item is left in the store |
| C10 | `TestAStoreThatDoesNotReturnNormally`: a panic or `runtime.Goexit` after the store committed | the device gets a second EndDevice |
| C11 | `TestCloseWhileAStoreHoldsARegistration` | a change of the held device after `Close` does not return |
| C11 (discovery) | `TestCloseWithAHeldTransport` (`ReadPacket`, `Close`) and `TestBrowseWithAHeldTransport` (`ReadPacket`, `WritePacket`) | `Close` does not return; the channel is not closed |
| C10 (discovery) | `TestATransportCloseThatFails` (panic, `runtime.Goexit`) | the panic reaches the caller of `Close` |

The C11 tests of `server` (every case of `TestCloseAbandonsHeldApplicationCode`), `agent` (`TestCloseAbandonsAHeldHandler`, `TestRunDoesNotWaitForHeldReadings`) and `discovery` also compare the goroutines against those that existed before the test. After `Close`, `Run` or the end of `Browse` returns, only the goroutines in the held code are left, and none is left once that code returns.

---

## v0.13.0

**Date:** 2026-12-04
**Previous release:** v0.12.0

### Summary

A `discovery.Advertisement` writes its packets on one goroutine of its
own, with no lock held while the transport writes: a `WritePacket` that
blocks no longer holds the reading of queries or `Close`. `Close` waits
for the goodbyes one second at most. Two API additions; one behaviour
changes, under Breaking. The policy pin stays at 1.7.

Findings of the policy 1.8 review (`audit/reviews/policy-1.8/go-ieee20305.md`
in otfabric/engineering):

- **Closed:** SEP-9: `discovery.Advertisement` wrote through the `PacketTransport` under its lock, which the reading of queries and `Close` waited for.
- **Open:** SEP-4: the `Store` and the `Logger` still run under the registration lock and the locks of lists and nodes, and a `Store` call that times out is not treated as uncertain (C9).

### Breaking

No API change is incompatible (gorelease against v0.12.0: compatible additions). One behaviour changes:

- discovery: **`Advertisement.Close` waits for the goodbyes one second at most.** Before, it waited without a bound for a `WritePacket` in progress and then for the goodbyes, under the advertisement's lock.

  Now the goodbyes are written after the packets queued before them. When the transport has not written them within one second, `Close` closes the transport all the same and returns an error that matches `ieee20305.ErrTimeout`.

  What may still run after `Close` returns: the goroutine in that `WritePacket`, until it returns; it writes nothing more.

  How to detect it: `Advertisement.AbandonedCallbacks` counts it, and is 0 once it has returned.

  Who notices: an application whose `PacketTransport` blocks in `WritePacket` for a second or more at `Close`, or that treats any error of `Close` as fatal. The `PacketTransport` of `NewMulticastTransport` writes UDP and does not block.

  Answers to queries now wait for the transport in a queue of 32; an answer that finds the queue full is dropped and counted (`Advertisement.DroppedAnswers`), as multicast DNS answers are best effort and the querier asks again. Before, the reading of queries waited for each answer's write.

### Added

- discovery: `Advertisement.AbandonedCallbacks`, `Advertisement.DroppedAnswers`.

### Fixed

- discovery: a `WritePacket` that panics fails its packet, which is logged, and the advertisement goes on; one that ends its goroutine is logged at Error level, and the advertisement goes on on a new goroutine. Before, either ended the goroutine that read the queries or the one that announced.

### Documentation

- ARCHITECTURE.md ("Application code"), API.md, OBSERVABILITY.md, TESTING.md (C1 to C12 of `discovery`).

### Tests

Each test runs in a `testing/synctest` bubble over the in-memory bus, and fails when the advertisement writes answers under its lock and `Close` writes the goodbyes itself, as v0.12.0 did:

- C1: `TestAHeldWriteHoldsNoQuery`: with a write held, 37 further queries are read, 32 answers wait and 5 are dropped and counted. On the old behaviour, 37 queries stay unread.
- C11: `TestCloseWithAHeldWriteIsBounded`: `Close` returns after one second with `ErrTimeout`, counts the held writer, and nothing is written after it. On the old behaviour, `Close` does not return.
- C4: `TestCloseFromWritePacket`: a `WritePacket` that calls `Close`. On the old behaviour, `Close` does not return.
- C10: `TestAFailingWritePacket` (panic, `runtime.Goexit`, also on the goodbyes).

---

## v0.12.0

**Date:** 2026-12-04
**Previous release:** v0.11.0

### Summary

`Server.Close` and `Agent.Close` no longer wait for code of the
application, and count what they leave running (otfabric/engineering
policy 1.8, CONC-R01 and CONC-R02). `EventMetrics` no longer holds the
writing of the states of events. A `NotificationHandler` holds no lock
while its `handle` function runs. A `FlowPolicy` answer that comes after
its request ended is not stored. Four API additions; three behaviours
change, under Breaking. This release does not claim policy 1.8
compliance; the pin stays at 1.7.

Findings of the policy 1.8 review (`audit/reviews/policy-1.8/go-ieee20305.md`
in otfabric/engineering):

- **Closed:**
  - SEP-2: the event writer ran `EventMetrics` before each state write, so a blocked observer stopped every event becoming Active.
  - SEP-3: `Server.Close`, `Agent.Close` and `Agent.Run` waited for code of the application without a bound.
  - SEP-6: the client's `NotificationHandler` ran `handle` under a mutex of the subscription.
  - SEP-8: a `FlowPolicy` answer was stored after its request ended; the admission bound of request-path callbacks is now documented.
- **Mitigated:** none.
- **Open:**
  - SEP-4: the `Store` and the `Logger` still run under the registration lock and the locks of lists and nodes, and a `Store` call that times out is not treated as uncertain (C9).
  - SEP-9: `discovery.Advertisement` still writes through the `PacketTransport` under its lock.

### Breaking

No API change is incompatible (gorelease against v0.11.0: compatible additions). Three behaviours change:

- server: **`Server.Close` does not wait for code of the application.** Before, it waited for every goroutine of the server: the notifier's workers, and the goroutine that writes the states of events. Now `Close` ends their contexts, and waits until none of them runs code of the library.

  What may still run after `Close` returns: a goroutine that was in code of the application when `Close` returned, until that code returns. That code is one of these:
  - an attempt to deliver a notification: a `Get` hook, the `Store`, the `Profile`'s codec, the `Authorizer`, `NotificationRetry`, `NotificationURIAllowed`, the `NotificationClient` and its `Transport`, `NotificationMetrics`, or the `Logger`;
  - the write of the state of an event: the `Store`, and the notifications it schedules;
  - `EventMetrics.OnEventTransition`.

  Nothing such a goroutine does then changes anything: a change of the store fails with `ErrClosed`, a delivery whose context ended is not retried, no further notification or write starts, and `EventMetrics` is told of nothing more.

  How to detect them: `Server.AbandonedCallbacks` counts them after `Close`, and is 0 once all have ended.

  Code of the application may call `Close` from any goroutine, a goroutine it waits for included.

  Who notices: a host that relied on `Close` returning only after every callback had returned (to free what its callbacks use, say). It polls `AbandonedCallbacks` until it is 0.
- agent: **`Agent.Close` does not wait for a handler of events, and `Run` does not wait for `Readings`.** Before, `Close` on another goroutine waited for the handlers in progress, and `Run` for `Readings` before it returned.

  What may still run after `Close` (or `Run`) returns: a goroutine that is handling a transition (`Metrics.OnEvent`, the handler, its Response, the `Logger`), or Run's metering (`Readings`, the client's HTTP transport, the `Logger`), until that code returns. A handler that returns after `Close` has its Response posted with the agent's context, which `Close` ended: none is sent.

  How to detect them: `Agent.AbandonedCallbacks`.

  Who notices: a device that frees what its handlers or `Readings` use once `Close` or `Run` returns. It polls `AbandonedCallbacks` until it is 0.
- server: **`EventMetrics.OnEventTransition` is told after the state is written, on a goroutine of its own.** Before, it was called before the write, on the goroutine that writes the states, and no state was written while it ran.

  Now the transitions written wait for it, in order, in a queue of 256. Those beyond that queue are not told; `Stats.DroppedEventTransitions` counts them. The states are written all the same.

  While the writer falls behind (a `Store` that is slow), the server keeps one transition per event still to be written, the latest. A transition that a later one of the same event replaces before it is written is neither written nor told: intermediate transitions may coalesce under a backlog. A `Profile.ElementName` that panics is now stopped where `EventMetrics` is called, and the state is written.

  Who notices: an `EventMetrics` that counts every transition, or reads the store expecting the state not yet written. It reads `DroppedEventTransitions`, and finds the new state already written.

ieee20305ctl and ieee20305-interop's own adapter set no `EventMetrics`, call `Close` at the end of the process and take no counts from it; neither needs a code change.

### Added

- server: `Server.AbandonedCallbacks`: after `Close`, the goroutines of the server still in code of the application.
- server: `Config.NotificationURIAllowedContext`: `NotificationURIAllowed` with the context of the request, or of the attempt to deliver a notification, which `Close` ends. `New` refuses both together (`ErrConfiguration`).
- server: `Stats.DroppedEventTransitions`.
- agent: `Agent.AbandonedCallbacks`: after `Close`, or once `Run` returned, the goroutines of the agent still in code of the application.

### Fixed

- client: the `NotificationHandler` held a mutex of the subscription while `handle` ran, so every further notification of that subscription waited on it, past the end of its request; a `handle` that posted to its own handler never returned. Now a notification waits for its subscription's turn only as long as its request lasts, and is then answered 503 (`NotificationEnded`). The notifications of a subscription are still handled one at a time.
- server: a `FlowPolicy` answer that came after its request's context ended was stored. It is now not stored, and the request ends with the context's error.
- server: an attempt to deliver a notification that waited for a slot of the server could take the slot a delivery gave back as `Close` ended it, and post its notification while `Close` ran. It now fails with the context's error and posts nothing.

### Documentation

- ARCHITECTURE.md: new section "Application code", with each callback's goroutine, the locks held, what it may call, its context, and what happens when it does not return; abandoned execution across restarts (none).
- TESTING.md: the C1 to C12 table for `server`, `agent` and the `NotificationHandler`, with n/a reasons and the open rows.
- OBSERVABILITY.md: the callbacks table and Close.
- SECURITY.md: Close, and the admission bound of request-path callbacks (the application's `http.Server`).
- API.md, and the comments of `Server.Close`, `Agent.Close`, `Config` (both), `EventMetrics`, `NotificationHandler` and `NotificationEnded` (docs/api regenerated).

### Tests

Each test below fails on v0.11.0's code, by mutant or on its sources, as noted. The `testing/synctest` tests hold the code on a gate, and their bubble requires every goroutine to have ended once it is released.

- `server/abandon_internal_test.go`:
  - C1, C11: `TestCloseAbandonsHeldApplicationCode` holds each piece of application code in turn: `NotificationClient`, `NotificationURIAllowed`, `NotificationURIAllowedContext`, `NotificationRetry`, `NotificationMetrics`, a `Get` hook, the `Authorizer`, the `Store` and the `Logger` on a worker, the `Store` on the writer, and `EventMetrics`. In each case `Close` returns, `AbandonedCallbacks` is 1 and then 0 once released, and a change after `Close` fails with `ErrClosed`. With `Close` waiting for every goroutine (a mutant of `internal/track`), all 11 fail ("Close waits for X, which is held").
  - C4: `TestCloseFromApplicationCodeOfTheServer`: each piece of code calls `Close`, directly and from a goroutine it waits for. Under the same mutant they do not return.
  - C2, C3: `TestApplicationCodeMayCallTheServer`.
- `server/events_observer_internal_test.go`:
  - C1, C8: `TestABlockedEventMetricsHoldsNoStatusWrite`. With `EventMetrics` held, 296 further events become Active, 40 transitions are dropped and counted, and none is told after `Close`. With `EventMetrics` called before the write on the writer, as in v0.11.0, it fails ("the writer waits for it").
  - C6: `TestHeldStatusWritesWaitOnePerEvent`.
  - C10: `TestEventObserverContainsApplicationCode`, `TestEventWriterGoexit`; `TestEventWriterLogsAFailedWrite`, `TestEventWriterWithoutEventMetrics`.
- `server/faults_internal_test.go`: C7: `TestFlowPolicyAnswerAfterTheRequestEnded`. On v0.11.0's `metering.go` the answer is stored.
- `agent/abandon_test.go` (over an in-memory transport):
  - C1, C11: `TestCloseAbandonsAHeldHandler` (a handler, `Metrics.OnEvent`; no Response after `Close`) and `TestRunDoesNotWaitForHeldReadings`.
  - C4: `TestCloseFromAHandlerDoesNotWaitForIt`.
  - Under the mutant above all of them fail.
- `client/notify_turn_test.go`: C1: `TestNotificationWaitsForItsTurnWithinItsRequest`; C2: `TestHandleMayPostToItsOwnHandler`. Both block on v0.11.0's `client/notify.go`.
- `internal/track`: `TestGoroutineCounts`, `TestWaitLibraryWaits`. `server`: `TestNotificationURIAllowedTwice`. `agent`: C11: `TestRunEndsTheMeteringWhileItSleeps`.
- C7, C11: `TestAcquireAfterClose` (a slot taken after `Close` starts nothing). Without the check it fails ("acquire after Close = <nil>"); `TestNotificationSlotWaitBounded`, which failed 26 times in 600 runs on v0.11.0 under `-race` with coverage ("delivered 1"), passes 600 of 600. C5, C11: `TestCloseWithSlowReceiversHeld`: receivers that hold every slot and ignore the context of their requests get the timeout of one attempt as their deadline; `Close` returns at once, counts them, and the attempt that waited for a slot posts nothing. With `Close` waiting for every goroutine it does not return.
- `TestCloseWaitsForHandler` and `TestServerCloseWaitsForMetrics` are replaced by `TestCloseDoesNotWaitForHandler` and `TestServerCloseDoesNotWaitForMetrics`. `TestEventWriterContainsApplicationPanics` covers the `Store` only: the `Profile` is no longer called on the writer. `TestEventMetricsGoexit`, `TestServerMetricsDoNotReturnNormally` and the e2e `observe` test wait for `EventMetrics`, which is now told after the write.

---

## v0.11.0

**Date:** 2026-12-04
**Previous release:** v0.10.0

### Summary

The server shares its notification workers and its resource budget by the
owner that answers for them: an aggregator together with the devices it
manages. An owner holds at most an eighth of the workers (otfabric/engineering
policy 1.8, CONC-R02), an aggregator registers a bounded number of
devices, and the server keeps in its store which aggregator manages each
device, so that these bounds hold across restarts. Two API additions;
five behaviours change, under Breaking.

Closes GHSA-p9g8-9pp2-pg83, together with v0.10.0: the devices an
aggregator registers each had a share of the notification workers of
their own, so that one aggregator could hold every worker. They now share
one share with their aggregator, and it takes 8 owners to hold every
worker.

Closes GHSA-r74g-66rp-333v, together with v0.7.0: the devices an aggregator
registers each had a resource budget of their own, and their number had no
bound. An aggregator now registers at most `Config.MaxManagedDevices`
devices the server was not given, and it and every device it manages have
one budget of `Config.MaxDeviceResources` together. Both this and the
share of the notification workers hold across restarts with a persistent
store: the server records in the store which aggregator manages each
device, and a device it finds without a record creates no resources.

### Added

- server: `Config.NotificationWorkersPerOwner`, the share of one owner: an eighth of `NotificationWorkers` when zero (2 of the default 16), at least 1, at most `NotificationWorkers`; negative is `ErrConfiguration`.
- server: `Config.MaxManagedDevices`, the devices one aggregator registers that the server was not given: 1000 when zero; no cap when negative. Its comment documents the records of devices. A registration beyond it is refused with 403, as a request beyond `MaxDeviceResources` is (`OutcomeResourceLimit`), and counted in `Stats.RefusedResources`. The devices the operator assigned the aggregator do not count.

### Breaking

No API change is incompatible (gorelease against v0.10.0: compatible additions). Five behaviours change:

- server: **an aggregator and every device it manages share one share** of the notification workers. Before, each device, whether the operator assigned it to the aggregator (`DeviceSpec.ManagedBy`) or the aggregator registered it, had a share of its own. A device no aggregator manages keeps its own share; the operator's subscriptions share one.
- server: **the share of an owner is an eighth of `NotificationWorkers`** (2 of the default 16), where it was a quarter (4). The others of that owner wait, for 30 s at most, as before; under the default `NotificationRetry` a notification that found no worker in that time is sent again after its delay.

- server: **an aggregator and every device it manages own at most `MaxDeviceResources` together** (100000 by default). Before, each device had that budget of its own. A request beyond it is refused with 403 and counted, as before; the EndDevice of a device the aggregator registers now counts against it too, and its registration is refused when it does not fit.
- server: **an aggregator registers at most `MaxManagedDevices` (1000) devices the server was not given**; the next registration is refused with 403. Before, the number had no bound. A device the operator removes (`Admin.RemoveDevice`) or the aggregator deletes frees its place.
- server: **the server keeps a record of each device in its store**, written before the device's EndDevice: a `Node` at `/_device/<LFDI>` without a `Value`, whose `Resource` (`_RegisteredDevice`, `_AssignedDevice` or `_Device`) says whether an aggregator manages the device and whose `Owner` is that aggregator (one of its resources). No client reads it (404). A `Store` of the application keeps it as any node; one that keeps only the resources it knows must keep these too. After a restart, a device an aggregator registered is still its own, and counts against both caps; a record left without an EndDevice by a registration that did not finish is deleted at the next start. **A device whose EndDevice the server finds without a record**, as in a store written by v0.10.0 or before, **creates no resources** (403, counted) and shares one share of the notification workers with the other such devices, until the operator provisions it (`Admin.ProvisionDevice`, which an application that provisions its devices at each start does) or the device posts its EndDevice itself.

Who notices: a server with aggregators whose devices' listeners answer slowly, or with many subscriptions changing at once, sets `NotificationWorkersPerOwner` (and `NotificationWorkers`). A server whose aggregators register more than 1000 devices, or whose aggregators' devices together own more than one device's budget, sets `MaxManagedDevices` and `MaxDeviceResources`; the latter is also the budget of a device no aggregator manages.

```go
srv, err := server.New(server.Config{
	NotificationWorkers: 64, NotificationWorkersPerOwner: 16,
	MaxManagedDevices: 5000, MaxDeviceResources: 1_000_000,
})
```

A server with a persistent `Store` provisions its devices again after the upgrade (`Admin.ProvisionDevice`), as it does at each start to give them their roles, or has them post their EndDevice; until then the devices of a store written by v0.10.0 create no resources.

Consumers (otfabric/engineering `audit/dependency-graph.md`): ieee20305ctl (`internal/site/site.go`) and ieee20305-interop's own adapter (`own/go-ieee20305/server.go`) set none of these fields and use the default in-memory store, so no record is ever missing at their start; neither needs a code change.

### Documentation

- SECURITY.md: the identities of devices that register in band are only as bounded as the TLS trust configuration: every certificate the client CAs issue is an owner of its own. LIMITATIONS.md: the residual of the share (8 owners hold every worker), and that of an aggregator's budget (one per aggregator, across restarts). SECURITY.md: the limits table, the aggregator's bounds and the records of devices. The comments of `Config.NotificationWorkers` and `Config.MaxDeviceResources` (docs/api regenerated).

### Tests

- `server/owner_share_internal_test.go` (`testing/synctest`, a Transport without a network): `TestNotificationShareOfAnAggregator` (C5: an aggregator registers EndDevices for 8 LFDIs it makes up, through the server's handler, with subscriptions whose listeners do not answer; they hold 2 of the 16 workers together, and a device of the server's own is notified at once); `TestNotificationEightOwnersFillTheWorkers` (C5: 8 independent devices hold 2 workers each, all 16; a ninth gets none). Both fail on v0.10.0.
- `server/owner_share_option_internal_test.go`: `TestNotificationWorkersPerOwner` (the default, the bound, `ErrConfiguration`).
- `server/managed_budget_internal_test.go` (through the server's handler): `TestRegistrationsOfAnAggregatorCapped` (an aggregator registers EndDevices for 1000 LFDIs it makes up; the 1001st is refused with 403 and counted), `TestRegistrationsOfAnAggregatorWithinItsBudget` (with a budget of five EndDevices, the aggregator's own and four more, the fifth it registers is refused and leaves nothing), `TestDevicesOfAnAggregatorShareItsBudget` (once one device of the aggregator used the budget up, a post for another is refused; a device of its own keeps its budget). All three fail on v0.10.0.
- `server/managed_option_internal_test.go`: `TestMaxManagedDevices` (the option, devices the operator assigned do not count, a removed device frees its place, no cap when negative).
- `server/managed_restart_internal_test.go` (a new server on the store of the first): `TestRegistrationsOfAnAggregatorAfterARestart` (after 1000 registrations and a restart, the aggregator still acts for its devices and its 1001st registration is refused), `TestDevicesOfAnAggregatorShareItsBudgetAfterARestart`. Both fail on v0.10.0.
- `server/managed_record_internal_test.go`: `TestDeviceWithoutARecord` (devices whose records are gone, as in a store of v0.10.0, create nothing and share one share until provisioned or until they post their EndDevice; a record without an EndDevice is deleted at start; a GET of a record is 404), `TestRecordFaults`, `TestRecordFaultsOfAKnownDevice`, `TestRegistrationWithACountThatFails` (a store that fails to keep, delete or count).

---

## v0.10.0

**Date:** 2026-12-04
**Previous release:** v0.9.1

### Summary

Application code on the server's own goroutines and the CCM_8 listener's
handshakes are contained and bounded (otfabric/engineering policy 1.8,
CONC-R01 and CONC-R02). The server stops application code that panics on
the goroutines that deliver notifications and write event states; it
shares the slots that deliver notifications between the owners of
subscriptions and bounds the wait for one; tlsccm v0.4.1 bounds the
connections its listener holds and calls the `Logger` off the handshake
path. One API addition; one behaviour change, under Breaking.

Findings of the policy 1.8 review this release closes:

- SEP-1 (GHSA-g6fm-628r-pv6c): application code that panicked on the notifier or the event-status writer ended the process.
- SEP-5 (GHSA-p9g8-9pp2-pg83): the deliveries of one owner of subscriptions could hold every notification slot, with no bound on the wait for one. A `NotificationClient` Transport that ignores the context of its request still holds its slot until it returns: that bound is left to SEP-3 (a bounded `Close` and the accounting of abandoned application code).
- SEP-7 (GHSA-f5jv-2ghv-r823), in tlsccm v0.4.1: the listener held connections without a bound and called the `Logger` before closing a failed handshake.

Still open: SEP-2, SEP-3, SEP-4, SEP-6, SEP-8, SEP-9.

### Added

- server: `Stats.NotificationSlotTimeouts` counts the attempts to deliver a notification that found no slot within their wait.

### Changed

- server: the subscriptions of one owner (the device or aggregator that posted them, or the operator) have at most a quarter of `Config.NotificationWorkers` (4 of the default 16), and at least one, at once. The deliveries of one device, however many subscriptions it has and however slowly its listeners answer, no longer hold every slot.

### Breaking

No API change is incompatible (gorelease against v0.9.1: a compatible addition). One behaviour changes:

- server: an attempt to deliver a notification waits for a slot for 30 seconds at most, where it waited until a slot was free. It then fails with an error that matches `ieee20305.ErrUnavailable`, and `Config.NotificationRetry` decides, as for a listener that answered 503: the default sends it again after its delay. A `NotificationRetry` of the application that does not retry `ErrUnavailable` cancels the subscription. Under the default the notification is delivered later, with the resource as it is then.

Consumers (otfabric/engineering `audit/dependency-graph.md`): ieee20305ctl and ieee20305-interop's own adapter set no `NotificationRetry`; neither needs a code change.

### Fixed

- server: code of the application that panicked on a goroutine that delivers notifications (a `Get` hook, the `Store`, the `Profile`'s codec, `NotificationRetry`, the `NotificationClient` and its `Transport`) ended the process. It now ends that attempt only: it is logged at Error level with its stack and reported to `NotificationMetrics.OnNotification` as a notification that failed, and the subscription stays, notified at its next change. The same holds for a `runtime.Goexit` there, which no longer loses a change that came during the attempt.
- server: a `Store` or `Profile` that panicked on the goroutine that writes the states of the events ended the process. It is logged at Error level, the state of that transition is not written, and the writer goes on with the next transition.

### tlsccm v0.4.1

Released with this version as `tlsccm/v0.4.1`. No API change.

- The listener holds at most 1024 connections before `Accept` returns them, in their handshake or handshaken and waiting for `Accept`. A connection over that is closed as soon as it is accepted, and logged. Before, each accepted connection had a goroutine of its own, without a bound.
- A handshake failure closes its connection and releases its place before it is logged, and the `Logger` is called on a goroutine of the listener's own, in order. A `Logger` that does not keep up loses entries (at most 64 wait; the number lost is logged after the next entry) and holds no connection; one that panics loses its entry, where it ended the process before; one that calls `runtime.Goexit` loses its entry and the listener goes on.
- `Close` waits for a call of the `Logger` in progress for at most a second, and leaves it running after that; before, it waited for every handshake failure until the `Logger` returned. It still relies on the inner listener's `Close` to end a blocked `Accept`, as `net.Listener` documents.

### Tests

Mapped to C1 to C12 of otfabric/engineering `standards/concurrency.md`:

- `server`: `TestNotifierContainsApplicationPanics`, `TestNotifierGoexitDuringChange`, `TestEventWriterContainsApplicationPanics` (C10): after the failure the server goes on, the failure is logged and counted, the next change is notified or the next state written, and no goroutine is left behind.
- `server`: `TestNotificationShareOfOwner`, `TestNotificationSlotWaitBounded` (C5), `TestNotificationShareWaitEndsWithClose` (C11) and `TestNotificationShareReleased` (C6), with `testing/synctest` and a Transport without a network.
- `tlsccm`: `TestListenerLoggerFailureContained` (C10), `TestListenerPendingHandshakeBound` (C1, C5, C11: the abandoned `Logger` call told apart from the listener's own goroutines, none of which is left), `TestListenerFailedHandshakesWithoutLogger` (C1, C6), and `TestLogLaneDrops`, `TestLogLaneGoexit`, `TestLogLaneCloseAbandons` (`testing/synctest`).

---

## v0.9.1

**Date:** 2026-11-29
**Previous release:** v0.9.0

Tests only: the library is unchanged from v0.9.0.

### Tests

- `agent/handle_test.go` covers, within the `agent` package, the paths of v0.9.0 that only the `e2e` suite exercised: the status of a `ResponseError` is posted, wrapped or not; no Started or Completed Response follows a handler that failed, while the receipt is still answered; a handler that calls `runtime.Goexit` is answered as one that failed and the function set's loop goes on with the next transition; a Response the server refuses is logged (#18).

---

## v0.9.0

**Date:** 2026-11-29
**Previous release:** v0.8.0

### Summary

Decision points and facts (otfabric/engineering policy 1.7, SEC-R02 and
OBS-R02). The server takes a supplemental `Authorizer`, asked before
every request and every notification, and reports each decision and each
request as a typed, keyed fact. The client's notification handler reports
each request it answers. A failing callback no longer changes what the
library says or does: an unanswered request reports status 0, and an
agent whose handler failed posts no Response that says the device carried
out the event. The API changes are additions only; two behaviour changes
are listed under Breaking.

### Added

- server: `Config.Authorizer` (`Authorizer`, `AuthorizationRequest`): the application's own refusals, on top of the server's checks and before any effect, for each request and each notification. Its error selects the status (an `*HTTPError`, or a sentinel: 404 for `ErrNotFound`, and so on; 403 by default). A panic refuses with 500, a `runtime.Goexit` answers nothing, and one that allows after `Close` or after its request ended refuses with `ErrDecisionEnded` (503). A refused notification cancels its subscription.
- server: `Config.OnAuthorization` receives each `AuthorizationDecision` (allowed, refused, failed, ended), keyed by the request's `ID`; `New` refuses it without an `Authorizer`.
- server: `Config.OnRequestDone` receives a `RequestReport` for each request: its `ID`, the client's `LFDI` and `Role`, the resource, the status (0 for none), a `RequestOutcome`, the error and the duration.
- server: `Server.MetricsExtensions` says which optional `Metrics` interfaces the server found; `Stats.TrimmedResources` and `Stats.RefusedNotificationURIs`.
- client: `NotificationConfig.OnNotification` receives a `NotificationReport` (outcome, status, subscription, error) for each request the handler answers; `Client.MetricsExtensions`.
- agent: `ResponseError`: a handler of events returns it to answer its transition with a Response of its status (an opt-out, a rejection). `Config.OnNotification` forwards the reports of the `NotificationHandler`.
- Docs: the decision points, what each is told of the peer and how it was established (SECURITY.md); the facts and their stages (OBSERVABILITY.md); what the decision points do not cover (LIMITATIONS.md).

### Changed

- client: a `NotificationConfig.Authorize` that allows after the request ended refuses with 503.
- server: `Config.NotificationURIAllowed` that panics refuses the URI, on a request and before a notification, and is logged.
- The examples assert at compile time that their `Metrics` implement the optional interfaces; `examples/server` shows an `Authorizer`.
- CI: otfabric/engineering policy 1.7, otfabric-policy v1.7.0.

### Breaking

No API change is incompatible (gorelease against v0.8.0: compatible additions only). Two behaviours change:

- agent: after an event handler that returned an error, panicked or called `runtime.Goexit`, the agent no longer posts a Response of status 2 (started) or 3 (completed) for that transition; the other Responses (received, cancelled, superseded, rejected expired) are posted as before. A device that wants the server to see a status after a failure returns an `*agent.ResponseError`.
- server: `Metrics.OnResponse` reports status 0, not 200, for a request whose handling panicked or ended its goroutine before anything was written (net/http then closes the connection).

Consumers (otfabric/engineering `audit/dependency-graph.md`): ieee20305ctl and ieee20305-interop's own adapter. Their event handlers return nil, so the first change does not reach them; ieee20305ctl's server metrics log status 0 only for requests it did not answer. Neither needs a code change to take v0.9.0.

### Fixed

- server: a hook or the `Store` that panicked or ended its goroutine was reported to `Metrics.OnResponse` as answered with 200.
- server: a `Config.OnResponse` that panicked lost the answer of a Response that was stored; it is stopped and logged.
- server: a `NotificationURIAllowed` that panicked on the notifier's goroutine ended the process, and one that called `runtime.Goexit` stopped the notifications of its subscription for good.
- server: an `EventMetrics.OnEventTransition` that called `runtime.Goexit` stopped the writing of event states; the transition is written and the writer goes on.
- agent: an event handler that called `runtime.Goexit` stopped its function set; the agent answers that transition and handles the next.

---

## v0.8.0

**Date:** 2026-11-15
**Previous release:** v0.7.0

### Summary

Tighter bounds and stricter checks across the server, the client and agent,
discovery and tlsccm. The client now validates the documents of its server,
aggregators no longer register devices assigned to others, and the lists a
device posts to are capped per device. Two new options; several behaviour
changes, see Changed.

### Added

- server: `Config.AssignedDevicesOnly` lets aggregators register only the devices the operator assigned them (`DeviceSpec.ManagedBy`).
- agent: `Config.NotificationAuthorize` decides whether the `NotificationHandler` takes a request (see `client.NotificationConfig.Authorize`).

### Changed

- client: notifications and server documents that violate the schema's facets or cardinalities are refused: a `NotificationHandler` answers 400, other calls fail with `ErrProtocol` wrapping the `*ValidationError`. Servers that send over-length strings now fail these calls.
- server: an aggregator no longer registers a device the operator gave the server without assigning it to that aggregator.
- server: `DefaultNotificationURIAllowed` also refuses IPv6 literals that embed a refused IPv4 address (IPv4-compatible, IPv4-translated, NAT64, 6to4), names with an empty label, and the hosts-file names of loopback (`ip6-localhost`, `ip6-loopback`, `localhost.localdomain`, `localhost6`).
- server: each notification attempt is bounded to one minute by the notifier itself, whatever the timeout of the `NotificationClient`.
- server: `MaxListItems` also caps MirrorUsagePoints, MeterReadings, ReadingSets and FlowReservationResponses, by deleting the oldest, so a device that goes on adding them no longer reaches `MaxDeviceResources` through them. In lists of every client it counts each device's own items. Deleting a MirrorUsagePoint deletes its UsagePoint.
- server: a PUT of a MirrorUsagePoint takes a MirrorUsagePoint only, and keeps its deviceLFDI for clients that are not operators.
- server: links a client wrote to resources it cannot read are sent as links to a resource the server does not have.
- agent: the `NotificationHandler` ignores notifications of subscriptions that are not the agent's, and returns the same handler on every call. A notification no longer ends the wait after a failed poll.
- agent: the server's pollRate is capped at 24 hours.
- client: `Retry-After` waits are capped at 24 hours. `NewHTTPClient` bounds response headers to 64 KiB.
- security: a TLS configuration without a pool of roots fails every handshake with an error that matches `ErrConfiguration` as well as `ErrCertificate`. `NotificationTLSConfig` documents that a listener dialed by IP address is identified by its chain alone.
- discovery: the multicast transport drops packets from sources not on the local link (RFC 6762, section 11): on a host with /32 or point-to-point addresses only link-local peers are heard.
- discovery: `Browse` caps cached TTLs at 75 minutes, and keeps the standard's TXT keys and at most 16 others, within 1300 bytes.
- dnsmsg: a name may follow at most 126 compression pointers; more is `ErrFormat`.
- tlsccm: SHA-1 handshake signatures are neither offered nor used, and a TLS 1.2 peer must send `signature_algorithms` (RFC 9155, as in Go 1.25).
- tlsccm: the client refuses a server that picks a curve it did not offer (ported from Go 1.25).
- Extension elements keep the namespaces of their content when re-encoded, including prefixes and default namespaces declared on the element or enclosing elements; an element with a duplicate attribute is refused.

### Fixed

- server: deleting or trimming a subscription stops its pending and retried notifications.
- server: putting a subscription again while it is being notified no longer races with the delivery; the next attempt uses the new notificationURI.
- server: the doc of `Config.NotificationRetry` now says what the default does: a transport error or a timeout is not retried, and cancels the subscription.
- server: a device that deletes its own EndDevice keeps the role and aggregator the operator gave it.
- server: a cancelled event is no longer briefly set Active by a queued transition.
- server: mirrored readings with many mRIDs in one request are handled in linear time.
- server: the href counters of deleted resources are dropped.
- agent: `Run` returns a permanent poll error at once while it mirrors metering.
- agent: the subscribed poll interval no longer overflows.
- client: a `%` outside a bracketed IPv6 literal is no longer read as a zone when matching the server's host.
- client: large `Retry-After` values no longer wrap.
- discovery: `Advertise` answers a query with work linear in its size (known answers checked once per record, repeated questions answered once).
- discovery: `Browse` queries missing SRV, TXT and address records at doubling intervals, splits queries into messages of at most 9000 bytes, and skips cache reconciliation for packets with nothing to cache.
- dnsmsg: decoding a name no longer allocates per label; compressed names decode in bounded time.
- Re-encoded documents no longer get two `xmlns:xsi` attributes, or xsi names moved to the XML Schema instance namespace, when the content binds `xsi` itself.
- tlsccm: the CCM length encoding of associated data of 65280 bytes or more follows RFC 3610; a nonce of the wrong length is refused before use.
- csipaus: `LimitsOf` returns false for a nil `*DERControl` or `*DefaultDERControl` instead of panicking.
- Build and tooling: the fuzz workflow validates its duration input; the schema fetcher refuses archive members with backslashes or non-local paths; the upstream check tolerates short publication dates.

---

## v0.7.0

**Date:** 2026-11-14
**Previous release:** v0.6.0

### Summary

Bounds on what an agent, a scheduler and a server keep for a peer, and a
defined lifecycle for the agent and the server. `Agent.Close` ends `Run`.
A handler or a `Metrics` method may call `Close`. Code of the application
that does not return normally is stopped where the library calls it and
logged. Four limits are new and on by default, each with a value that
turns it off; see Breaking. No exported identifier is removed or changed.

### Breaking

- **schedule**: a `Scheduler` keeps at most `Options.MaxEvents` events,
  1000 (`DefaultMaxEvents`) by default. A new event beyond that is refused:
  `Upsert` and `UpsertAll` leave it out and `Stats().Refused` counts it. An
  update of an event the Scheduler keeps is never refused, and a removed
  event makes room. `MaxEvents: -1` keeps every event, as v0.6.0 did.
- **schedule**: the transitions that wait for a subscriber that does not
  read them are bounded by `Options.QueueSize`, four times `MaxEvents` by
  default. A call queues at most two transitions per event, so a subscriber
  that is less than `QueueSize` transitions behind sees every transition,
  as in v0.6.0. A full queue keeps the latest transition of each event and
  then drops the oldest; `Stats().Coalesced` and `Dropped` count what it
  leaves out. `QueueSize: -1` (or `MaxEvents: -1`) queues without bound, as
  v0.6.0 did.
- **agent**: an agent keeps at most `Config.MaxEvents` events of a function
  set, 1000 by default, and with them at most 4000 transitions that wait
  for the handler of that function set. Of the events a server lists
  beyond that, the agent keeps those it has and leaves out the new ones in
  the order of the lists; it logs that at Warn level and counts them in
  `Agent.EventStats`. `MaxEvents: -1` keeps every event and every
  transition, as v0.6.0 did.
- **agent**: the events of a poll are resolved together, after the events
  the server no longer lists are forgotten. In v0.6.0 each event was
  resolved as it was read, so which of several overlapping events was
  superseded could depend on the order of the server's list, and an event
  the server had just dropped could still supersede a new one. The outcome
  is now the same for every order of the list. No option restores the old
  one.
- **server**: one device owns at most `Config.MaxDeviceResources`
  resources, 100 times `MaxListItems` (100000) by default: its EndDevice with
  the lists the server creates in it, and what clients create for it (DERs,
  LogEvents, Responses, subscriptions, mirrors with their MeterReadings,
  ReadingSets and Readings, flow reservation requests and their answers). A
  request of a client that would create a resource beyond that is answered
  403 and counted in `Server.Stats().RefusedResources`; a flow reservation
  request or a new mirror is refused before any of its resources is made.
  The operator's requests and `Admin` are not capped. `MaxListItems` caps
  each list of LogEvents, Responses, Readings and subscriptions by deleting
  its oldest items, but nothing deletes ReadingSets, MeterReadings, mirrors
  or the answers to flow reservation requests: a device that goes on adding
  those reaches the cap. `MaxDeviceResources: -1` (or a larger value)
  restores v0.6.0, where a device's resources were not counted; a negative
  `MaxListItems` without a `MaxDeviceResources` does too. The memory store
  counts the resources of each device; with another `Store` the server
  counts them by reading the store for each resource a client creates,
  unless the store implements `server.OwnerCounter`.
- **agent, server, client**: code of the application that does not return
  normally is stopped where the library calls it, logged at Error level as
  `<callback> did not return normally: <value>` with the stack, and the
  library goes on:
  - **agent**: a handler of events, `OnAssignments`, `OnFile`,
    `OnDefaultDERControl` and `Readings` are treated as if they had
    returned an error: the Response of the event is still posted, the poll
    fails and `Run` tries it again, `Start` returns an error that names the
    function. A `Metrics` method is treated as if it had returned.
  - **server**: after a `Metrics`, `NotificationMetrics` or `EventMetrics`
    method the request is answered, the notification counted as delivered
    or not, and the status of the event written, as if the method had
    returned.
  - **client**: after a `Metrics` or `AttemptMetrics` method the call goes
    on.
  - **loggers**: an entry whose `Logger` method does not return normally is
    lost.

  In v0.6.0 the value reached the goroutine that made the call: the
  application's own for `Start`, `Run`'s polls and the client, one of the
  library's for the handlers of events, `Readings`, the notifier and the
  events of the server. Nothing restores that; a callback that needs the
  value keeps it itself. A `Store`, `Hooks`, a `FlowPolicy`, a
  `RetryPolicy`, a `Clock` and a `PacketTransport` are called as before.

### Added

- **schedule**: `Options.MaxEvents`, `Options.QueueSize`,
  `DefaultMaxEvents`, `Stats` and `Scheduler.Stats`.
- **schedule**: `Scheduler.UpsertAll` takes the events of a poll and
  resolves them once, and `Scheduler.RemoveAll` forgets several events and
  resolves the others once. `Upsert` and `Remove` resolve after each event.
- **schedule**: `Options.NoConflicts` for events that never supersede each
  other: they are resolved without comparing them and without calling
  `Conflicts`.
- **agent**: `Config.MaxEvents` and `Agent.EventStats`.
- **server**: `Config.MaxDeviceResources`, `Server.Stats`, `Stats`, and the
  optional `OwnerCounter` of a `Store`.

### Changed

- **schedule**: resolving the events compares an event only with the
  planned windows that can overlap it, found by their start: n events that
  do not overlap take n log n steps where v0.6.0 took n². The result is
  the same; `FuzzResolve` compares it with a Scheduler that compares every
  pair.
- **schedule**: `Get`, `Events`, `Window`, `Active` and `Timeline` resolve
  the events again only when a change is due, not on every call. With a
  `Clock` that never goes back the answers are those of v0.6.0. A `Clock`
  that goes back no longer moves an event back to an earlier state before
  the next change is due.
- **schedule**: the interval of an event is kept in wall-clock time. The
  monotonic reading of a `Start` made with `time.Now` is not used, so the
  order of the planned windows does not depend on how the times were made.
  Events decoded from the wire never carried one.
- **server**: the server's scheduler uses `NoConflicts`, and forgets the
  events of a deleted resource, and those past `EventRetention`, in one
  step each. It keeps every event of the store, as before.
- **server**: the memory store finds the nodes created in a node, and the
  lists a node is in, by index. `Delete` looks at the nodes it removes, not
  at every node and list of the store.
- **agent**: the context that `OnAssignments`, `OnFile`,
  `OnDefaultDERControl` and `Readings` get from `Run` also ends when the
  agent is closed.
- `make fuzz` finds the fuzz targets with `go test -list`; `make
  fuzz-targets` lists them. `FUZZ_TARGETS` is no longer a list kept by
  hand, and selects targets when set.

### Fixed

- **server**: list paging computes the page in 64 bits and converts to
  `int` once the bounds are within the list, so `s` and `l` take every
  value of their range on 32-bit platforms as on 64-bit ones. The count of
  a list a hook computes is clamped to `int` in the same way.
- **agent**: `Close` ends a `Run` in progress, which returns an error that
  matches `ErrClosed`, as its documentation said. In v0.6.0 `Run` went on
  polling until its context ended.
- **agent**: `Close` called from a handler of events, or from a `Metrics`
  method called for an event or a Response, returns. It does not wait for
  the handlers, which end as they return; a `Close` on another goroutine
  waits for them as before. In v0.6.0 such a call did not return.
- **server**: `Close` called from a `NotificationMetrics` or `EventMetrics`
  method, or from a hook that reads a resource for a notification, returns
  in the same way. In v0.6.0 such a call did not return.
- **server**: a DERProgram posted to the AssociatedDERProgramList of a DER
  is stored as a `DERProgram`, without lists of its own, and a GET of it
  answers 200. In v0.6.0 it was stored under a resource the server does not
  have, and its GET answered 500.
- **discovery**: each `Service` that `Browse` delivers has a TXT map and
  slices of its own. In v0.6.0 they were shared with the browser, so a
  receiver that changed its `Service` changed what the browser compared
  the next records with.
- **schedule**: `Close` called while another `Close` is in progress waits
  for the subscriptions to end, as the first does.

### Documentation

- SECURITY.md: one table of the limits with their defaults. The client
  does not check what a server sends against the schema (`Validate`); the
  server checks every PUT and POST. A nil pool of roots is not
  `ErrConfiguration` from the TLS configurations of `security`: every
  handshake fails with `ErrCertificate`.
- README.md: `ExponentialBackoff` draws its delay between half the backoff
  and the whole, not with full jitter.
- OBSERVABILITY.md: for each callback, the goroutine it is called on, what
  waits for it, and whether it may call `Close`. TESTING.md: the lifecycle
  contract matrix (L1 to L16) with the tests of each row.
  INTEROPERABILITY.md: the decisions and the deviation this release adds.

### Tests

- Lifecycle tests for the agent, the server and the scheduler: `Close`
  twice and from several goroutines, during a request, a wait and a retry,
  and from handlers and `Metrics` methods.
- Limits: events and queued transitions at zero, one, the limit and one
  beyond; resources of a device at and around the cap; paging at 0, the
  length of the list, 2^31 and 2^32-1; allocation budgets for request,
  response and notification bodies of up to 2^62 declared bytes.
- `internal/leakcheck` compares goroutines by their stacks, without a
  tolerance in numbers, after the tests of each package and around the
  end-to-end leak tests. Waits for a state use events in place of sleeps
  in the tests of `schedule`, `discovery` (`TestBrowseCancelWhileDelivering`)
  and `server` (`TestNotificationRefused`).
- Benchmarks keep their results and use `b.Loop`; new ones for the
  scheduler and for a list GET of the server.
- The tests of every package build and pass as linux/386, run by hand for
  this release; the test of `internal/clamp` compiled only where `int` has
  64 bits.

---

## v0.6.0

**Date:** 2026-11-04
**Previous release:** v0.5.4

### Summary

A SAST review (gosec, opengrep) and hostile-peer tests. Go 1.26 is now the
minimum Go version. Several limits are new or stricter; see Changed.

### Security

- server: notifications no longer follow redirects. A listener's 307 or 308 sent the POST, with the server's certificate, to a URL `NotificationURIAllowed` never checked. A 3xx now fails the notification.
- server: the notificationURI is checked again before each notification, not only when the subscription is posted or put. Subscriptions a persistent store kept from an earlier configuration are held to the current one.
- server: `DefaultNotificationURIAllowed` also refuses zoned IPv6 literals (`[fe80::1%25en0]`) and hosts whose last label is a number (`127.1`, `2130706433`, `0x7f000001`, `0`), which some system resolvers read as loopback or unspecified addresses.
- security: `ServerTLSConfig` checks the client chain in `VerifyConnection`. crypto/tls skips `VerifyPeerCertificate` on resumed sessions, so a client could get back in on a session ticket after its certificate stopped being accepted.
- discovery: the browser's cache is bounded: 1024 instances and 1024 hosts, 16 addresses per host. SRV and TXT records are cached only for instances of the service type. Before this, a peer on the link could grow the cache without limit, and reconciling 20,000 instances took seconds per packet.

### Changed

- Go 1.26 or later; CI runs Go 1.26 and 1.27. `go fix` applied. tlsccm's copy of crypto/tls is left unchanged, so that it stays identical to upstream.
- client: `FindEndDevice` stops with `ErrProtocol` after `Config.MaxListItems` devices. A server claiming `all` = 2^32-1 had it page without end, and its offset could wrap.
- client: `Walk` visits at most `WalkOptions.MaxResources` resources (new field, 4096 when zero) and fails with `ErrProtocol` beyond. A server whose documents keep linking to new resources made it run without end.
- client: `Iterate` and `Walk` check `MaxListItems` before handing a page to the callback, so a server that sends more items than asked for no longer gets them past the limit.
- client: a response body that ends when the context's deadline passes, or after a cancellation, fails with `ErrTimeout` or `ErrCanceled`, not with `ErrProtocol` for the truncated document.
- csipserver: `Envelope` clamps the duration to the wire's range. A negative duration used to wrap to about 136 years.
- Counts sent as UInt32 or UInt16 saturate at their range instead of wrapping.
- The generator writes new files 0600 and directories 0750.
- Interop runs against ieee20305-interop v0.3.1 (same adapters and container contract as v0.2.0). Shared workflows are v3.3.1.

### Tests

- Hostile peers: `client/hostile_test.go`, `server/hostile_test.go`, `discovery/hostile_test.go`, `internal/dnsmsg/boundary_test.go`, notification redirect and recheck tests, and TLS resumption tests for TLS 1.2 and 1.3.
- New fuzz targets: `client:FuzzWalk`, `client:FuzzNotificationHandler`, `discovery:FuzzBrowse`.

---

## v0.5.4

**Date:** 2026-10-31
**Previous release:** v0.5.3

### Fixed

- The client now refuses links and redirects that carry userinfo, match the server's host only through Unicode case folding, or differ in the case of an IPv6 zone. Ordinary ASCII case variants of the server's host are still accepted.

---

## v0.5.3

**Date:** 2026-10-31
**Previous release:** v0.5.2

### Changed

- Policy 1.2: build output in `bin/` and `release/`, a per-package coverage floor, and more tests and CI. No change in behaviour.

---

## v0.5.2

**Date:** 2026-10-23  
**Previous release:** v0.5.1

### Summary

Five fixes found by raising the test coverage of agent, server, security
and internal to 95-100% (the module 95.7%), and tlsccm v0.3.0, which
depends on no fork: its CCM_8 is a copy of Go's `crypto/tls` in the module,
checked against Go's security releases.

### Fixed

- **agent** — a DERProgram without a DERControlList ranked as primacy 0, so
  its DefaultDERControl won over that of the program of highest precedence.
- **server** — bootstrap ignored store errors other than ErrNoNode, and
  started without `/tm` when the store failed.
- **server** — `Admin.NewList` with a link field pointing to a scalar
  panicked instead of returning `ErrInvalid`.
- **server** — a response the server could not encode answered 400; it is
  the server's failure, 500.
- **generator** — a type derived from `xs:hexBinary` with enumerations
  generated code that did not compile (no schema of ours has one).

### tlsccm v0.3.0

Released with this version as `tlsccm/v0.3.0`:

- `internal/gotls` (Go 1.22.0's `crypto/tls` with the CCM_8 cipher suite)
  and `internal/ccm` (Pion's AES-CCM) are part of the module, which requires
  only `golang.org/x/crypto` and `golang.org/x/sys` now. The listener that
  completes handshakes is tlsccm's own, and logs through `Options.Logger`.
- The ALPN error quotes the client's protocols (GO-2025-4008, backported).
  Every other `crypto/tls` vulnerability published since Go 1.22.0 is
  reviewed in `tlsccm/internal/gotls/SECURITY.md`: none reaches tlsccm's
  TLS 1.2 connections without session resumption.
- `go run ./internal/upstream` (or `make tlsccm-upstream`) checks the copy
  against `crypto/tls` of Go 1.22.0, and lists `crypto/tls` vulnerabilities
  not yet reviewed; a weekly workflow opens an issue for either.
- **Upgrade notes:** `ClientConfig` and `ServerConfig` are no longer
  exported (nothing used them); a negative `HandshakeTimeout` is
  `ErrConfiguration`. A binary distribution must reproduce the notices of
  `tlsccm/THIRD_PARTY_NOTICES.md`.

### Tested

Coverage: agent 99.3%, server 99.6%, security 97.3%, internal 95.9-100%;
the module 95.7%. TLS handshake tests run over loopback TCP (they could hang
over `net.Pipe` on Go 1.23). The interop suite passes with tlsccm's own
CCM_8 against the GridAPPS-D and EPRI images, which offer nothing else.

---

## v0.5.1

**Date:** 2026-10-23  
**Previous release:** v0.5.0

### Summary

A fix of the server, found by ieee20305ctl: a device that read a
ResponseList it had answered got 500.

### Fixed

- **Lists of derived items** — the generated `SetListItems` of a list takes
  the types derived from its item type, by the base they embed: a
  ResponseList holds the DERControlResponses, DrResponses, PriceResponses
  and TextResponses devices post (as Responses), and a DERCurveList its
  DERCurveControlTypes. The server answered every GET of such a list with
  500. Fixed in the generator; `e2e` reads a ResponseList after a Response.

---

## v0.5.0

**Date:** 2026-10-23  
**Previous release:** v0.4.0

### Summary

The Go API of the client, server and agent in the form of the other
otfabric libraries: one taxonomy of errors, pluggable logging, retry
policies and metrics hooks. A review of the code fixed races, unbounded
growth and unsafe defaults. The agent subscribes. The interop suite runs
every operation of ieee20305-interop v0.2.0 (contract 0.3) in both
directions, in a workflow of its own, and
[docs/FEATURES.md](docs/FEATURES.md) states, feature by feature, what is
tested and how far each other implementation goes.

**Upgrade notes**

Before v1.0.0 a minor release may change the API; this one does:

- `Logger` in `server.Config` and `agent.Config` is an `ieee20305.Logger`,
  not a `*slog.Logger`: pass `ieee20305.NewSlogLogger(handler)`.
- `agent.Config.Backoff` (an `ieee20305.ExponentialBackoff`) replaces
  `RetryDelay` and `MaxRetryDelay`. The agent now stops on errors that
  waiting does not fix (4xx, certificates, configuration), and drops a
  Response a server refuses with a 4xx.
- `server.Config.NotificationRetry` (an `ieee20305.RetryPolicy`) and
  `NotificationCancelAfter` (24 h) replace `NotificationAttempts` and
  `NotificationRetryDelay`. A 4xx cancels a subscription at once.
- `server.Config.NotificationURIAllowed` guards the notificationURIs devices
  choose. Its default, `DefaultNotificationURIAllowed`, refuses loopback,
  link-local, multicast and unspecified addresses: set it to reach
  listeners on such addresses (in tests, say).
- `client.NewNotificationHandler(handle, client.NotificationConfig{...})`
  builds a `NotificationHandler`; its fields are no longer set directly.
- `ieee20305.ErrSchedule` is gone (the scheduler returns `ErrInvalid`).
  `discovery.ErrNoDcap` matches `ErrProtocol`; `server.ErrNoNode` matches
  `ErrNotFound`.
- `security.ClientTLSConfig`, `ServerTLSConfig` and `Verify` fail with
  `ErrConfiguration` on a nil pool of roots, instead of falling back to the
  system's roots.
- The server answers a first PUT of a resource it linked (a DERSettings,
  say) with 204, as any other PUT, not 201.
- `server.Admin.Create` refuses, with `ErrInvalid`, an item its list cannot
  hold.
- Lists that clients post to are capped by `server.Config.MaxListItems`
  (1000; the oldest go first), and events in a final state are pruned after
  `server.Config.EventRetention` (24 h). `client.Iterate` stops after
  `client.Config.MaxListItems` items (100000).
- The tlsccm module changes too (`NewListener` returns an error;
  `Options.Logger` replaces `ErrorLog`), in tlsccm/v0.2.0, released apart.

### Added

- **Errors** ([ERRORS.md](ERRORS.md)) — `ErrServer`, `ErrConflict`,
  `ErrUnavailable` and `ErrCanceled`; `StatusError.RetryAfter`;
  `ieee20305.Retryable` and `ieee20305.RetryAfter`. Transport failures of
  the client are classified (timeouts, refused and reset connections,
  certificates), and the server answers the sentinels of its hooks with
  their statuses. `agent.ErrNotStarted`; `ErrClosed` after `Close`
  everywhere.
- **Logging** — `ieee20305.Logger` (`Debugf`, `Infof`, `Warnf`, `Errorf`),
  `FieldLogger`, `NopLogger`, `NewSlogLogger` and `NewStdLogger`, in the
  configuration of the server, client, agent, discovery and tlsccm, with a
  `component` field. Silent by default.
- **Retries** — `ieee20305.RetryPolicy`, `NoRetry` and
  `ExponentialBackoff` (full jitter, `Retry-After`); `client.Config.RetryPolicy`
  and `RetryPOST`.
- **Metrics** ([OBSERVABILITY.md](OBSERVABILITY.md)) — `client.Metrics`,
  `server.Metrics` and `agent.Metrics`, with the optional
  `client.AttemptMetrics`, `server.NotificationMetrics` and
  `server.EventMetrics`, and a `NopMetrics` to embed in each.
- **Agent subscriptions** — `agent.Config.NotificationURI` and
  `SubscribedPollRate`, and `Agent.NotificationHandler`: the agent
  subscribes to its FunctionSetAssignments, programs and controls, and polls
  less while subscribed.
- **Notifications** — `server.NewNotificationClient` and
  `security.NotificationTLSConfig`, which verify listeners served with
  device certificates.
- `server.Admin.Now`; `ieee20305.MediaType`.
- **Documentation** — [API.md](API.md), [ARCHITECTURE.md](ARCHITECTURE.md),
  [INTEROPERABILITY.md](INTEROPERABILITY.md) and
  [docs/FEATURES.md](docs/FEATURES.md); a README with client and server
  quickstarts, a comparison with Envoy, GridAPPS-D, py20305 and EPRI, the
  interop qualification and the limitations; a fuller SECURITY.md; and
  runnable [examples](examples/README.md) (quickstart, server, client,
  csipaus, observability) with `Example` functions, which CI runs.

### Fixed

- The locks of Responses and mirrors were shared by every Server; the
  notifier panicked when it reloaded subscriptions without a client; a PUT
  of an event lost the EventStatus the scheduler had just written.
- `server.New` leaked its goroutines on an error; `Agent.Close` could wait on
  posts without end; `Agent.State` shared its maps.
- A TimeTariffInterval has its ConsumptionTariffIntervalList.
- `client.Walk` fetched its first page twice.
- The package documentation of `security` claimed CCM_8, which is in
  `tlsccm`, and described the SFDI's check digit wrongly.

### Tested

- `e2e` for every function set in both editions, discovery to client,
  SelfDevice, aggregators, curves, prepayment, the agent with and without
  subscriptions, and the logging, metrics and retries under injected faults.
- `interop`, now against ieee20305-interop v0.2.0, and in the Interop
  workflow: every fixture (baseline, csip, csip-aus) and every operation of
  each image, both ways: register, discover, poll-controls, poll-pricing,
  report, respond, log-event, put-der, flow-reservation and subscribe, with
  our notifier delivering to py20305 and GridAPPS-D notifying our
  NotificationHandler. Known upstream bugs skip while they reproduce.
- `make features` checks [docs/FEATURES.md](docs/FEATURES.md) against the
  tests. Statement coverage 92.8%.

---

## v0.4.0

**Date:** 2026-10-22  
**Previous release:** v0.3.0

### Summary

A full IEEE 2030.5 client and server, for every resource of the WADL and
both editions (2018 and 2023): a device agent for every function set, a
server with provisioning, registration, event lifecycle, subscriptions and
metering, CSIP-AUS helpers, event scheduling, certificate verification for
HardwareModuleName certificates and DNS-SD discovery. Tested end to end,
under injected faults, with 500 devices at once, and against the Envoy,
GridAPPS-D, py20305 and EPRI implementations.

**Upgrade notes**

- `server`, `schedule` and `discovery` were placeholders; they are new APIs.
- `client.Codec` is now an alias of the new `ieee20305.Codec`, and
  `ieee20305.StandardCodec` the codec of the root package.
- `security.ClientTLSConfig` and `ServerTLSConfig` verify chains with
  `security.Verify`, which accepts the critical HardwareModuleName
  subjectAltName of IEEE 2030.5 certificates.
- The cipher suite TLS_ECDHE_ECDSA_WITH_AES_128_CCM_8 is in the new module
  `github.com/otfabric/go-ieee20305/tlsccm` (Go 1.26.8), released apart; the
  library keeps no dependencies.

### Added

- **Editions** — `ieee20305.Edition`, `MarshalEdition` and `InEdition`: the
  types follow IEEE 2030.5-2023, and documents for 2018 peers are written
  without what 2018 does not define (generated `Strip2018`).
- **Generated helpers** — `Clone`, `Links` (every link of a document with its
  WADL resource), list items and counts, `Derives` and `TypeBase`, and tests of
  every generated type.
- **`client`** — `Head`, `FetchList`, `Iterate`, `Walk` (the resource tree,
  breadth first, same server only), `Time` (offset of the server's clock),
  `Subscribe`/`Unsubscribe`, `NotificationHandler` (deduplicates
  repeated notifications), `Codec`.
- **`agent`** — a device on a client: registration and PIN check, polling at
  the server's pollRate with backoff; the events of DER, DRLC, messaging,
  pricing, prepayment and flow reservation, scheduled with randomization,
  primacy and the conflicts of each function set, with the Responses they ask
  for (sent again after a failure); the DefaultDERControl, metering mirrors,
  files, flow reservation requests, LogEvents and device status.
- **`server`** — an `http.Handler` for every resource of the WADL, with the
  conformance of each method, paging and the ordering rules of lists, and
  documents in the edition of each client. `Admin` provisions devices (role:
  device, aggregator, operator; edition; PIN) and seeds resources, which come
  with their parts (an EndDevice with its lists, a DERProgram with its
  controls and default). In-band registration; aggregators act for the
  devices they manage. The EventStatus of events follows a scheduler, Active
  lists and the CurrentDERProgram are computed, Responses are stored once,
  subscriptions are notified of changes (coalesced, retried, cancelled when
  undeliverable), MirrorUsagePoints mirror to UsagePoints with their
  readings, and FlowReservationRequests are answered by a `FlowPolicy`.
  Every GET response carries its href and the `all` of its ListLinks.
- **`schedule`** — the scheduler of events: primacy, supersession within
  conflicting events, randomization, cancellation, timelines and the
  ResponseRequired rules.
- **`security`** — `Verify`, `VerifyPeerCertificate`, `HardwareModuleName` and
  test certificates with HardwareModuleNames.
- **`discovery`** — DNS-SD browsing and advertising of `_smartenergy._tcp`.
- **`csipaus`** — `Limits` (site limits); `csipaus/csipserver` (the CSIP-AUS
  profile of a server, with the ConnectionPoint of each EndDevice, envelopes
  and default limits) and `csipaus/csipclient` (the ConnectionPoint of a
  device).

### Tested

- `e2e`: agents against the server over mutual TLS for every function set
  and both editions; chaos (lost, replayed and truncated requests, 503s,
  aborted responses, connection resets during the TLS handshake, clock skew,
  corrupted responses, malformed requests); 500 agents at once; a storm of
  200 subscriptions; no goroutine leaks.
- `interop` (a module of its own): the client against the Envoy (2018, CCM_8
  and GCM) and GridAPPS-D (2018, 2023, CCM_8) servers; the GridAPPS-D,
  py20305 and EPRI clients against the server, for every operation they
  declare.
- Fuzz targets for the codecs, the server handler, HardwareModuleNames,
  scheduling, DNS messages and hrefs, nightly; statement coverage at least
  90%.

---

## v0.3.0

**Date:** 2026-10-22  
**Previous release:** v0.2.0

### Summary

Device registration: a device finds or creates its EndDevice on a server
and checks the PIN of its Registration.

**Upgrade notes:** none.

### Added

- **`client.Register`** — makes sure the server's EndDeviceList has an
  EndDevice for the device: finds it by the SFDI of the device certificate,
  or posts one with its SFDI and LFDI and reads back what the server created.
- **`client.FindEndDevice`** — selects the device with the `sFDI` query
  parameter, and pages through the list and matches itself in case the server
  ignores it. An EndDevice with the device's SFDI but another LFDI is not the
  device.
- **`client.Registration`** and **`client.CheckPIN`** — the Registration of an
  EndDevice (`ErrNotRegistered` without a RegistrationLink) and the check of
  its PIN against the one given out of band (`ErrPINMismatch`).
- **`client.IdentityOf`** — the LFDI and SFDI of a device certificate.
- **`client.ListOptions.SFDI`** — the `sFDI` query parameter.

---

## v0.2.0

**Date:** 2026-10-22  
**Previous release:** v0.1.0

### Summary

A first IEEE 2030.5 client: it reads and writes the resources of a server
over HTTPS with mutual TLS.

**Upgrade notes**

- `StatusError` has a new field, `Document`. Code that builds it with unkeyed
  fields has to be adjusted.

### Added

- **`client`** — `New(Config)` for one server; `DeviceCapability`, `Get`,
  `GetList` (the `s` and `l` query parameters), `Fetch`, `Post` (returning the
  `Location` of the created resource), `Put` and `Delete`, with the media type
  `application/sep+xml`. Hrefs are resolved against the server, and links or
  redirects to another server are refused, so the device certificate is only
  ever presented to that server. A response body is limited in size (1 MiB by
  default), EXI and other media types are refused, and failures match
  `ErrProtocol`, `ErrTimeout` or the status sentinels. `NewHTTPClient` builds
  the HTTP client with the device certificate.
- **`security.ClientTLSConfig` and `security.ServerTLSConfig`** — TLS 1.2 or
  later with mutual TLS. The cipher suite IEEE 2030.5 requires,
  TLS_ECDHE_ECDSA_WITH_AES_128_CCM_8, is not implemented by `crypto/tls`.
- **`csipaus.Codec`** — the CSIP-AUS codec for a client.
- **`StatusError.Document`** — the Error document of a failed response, with
  its reason code in the error text.

---

## v0.1.0

**Date:** 2026-10-22  
**Previous release:** none

### Summary

The IEEE 2030.5 resource model, generated from the official specifications:
every type of the IEEE 2030.5-2023 schema, the CSIP-AUS v1.3 profile, and the
resource table of the IEEE 2030.5 WADL, with XML encoding, schema validation
and certificate identities. The protocol packages (client, server, schedule,
discovery) are placeholders.

**Upgrade notes:** first release.

### Added

- **Resource model** (package `ieee20305`) — generated from the IEEE
  2030.5-2023 `sep.xsd` (schema 2.2): a Go type for each of its 364 complex
  and 29 simple types. Structs embed their base type and carry XML tags that
  keep namespaces, element order, optionality and cardinality; scalar types
  such as `UInt32`, `String32` and the hexadecimal `HexBinary160` are named
  types. Elements the schema admits without declaring them (`xs:any`) are kept
  as `ExtensionElement`s, and `Notification.Resource` carries any resource type
  through `xsi:type` (`AnyResource`).
- **Validation and defaults** — `Validate` on every type checks the facets and
  cardinalities of the schema and reports a `*ValidationError` with the path of
  the field; `Get` methods return the schema default of an absent value, such
  as `DeviceCapability.GetPollRate`.
- **Documents** — `Marshal`, `Unmarshal` and `Decode` for the 129 document
  types, with the namespace declared once and `schemaVer` written.
- **WADL** — `Resources` and `LookupResource`: the 135 resources of the IEEE
  2030.5 WADL with sample paths, methods, conformance levels, representations,
  query parameters and status codes.
- **CSIP-AUS v1.3** (package `csipaus`) — generated from the official CSIP-AUS
  schemas, which redefine IEEE 2030.5 types: the redefined types, the types
  that contain them (such as `DERControl` and `DERControlList`), and the types
  of the CSIP-AUS namespace; everything else is the base package's. Its codec
  does not write `schemaVer`, since CSIP-AUS v1.3 profiles IEEE 2030.5-2018.
- **Certificates** (package `security`) — LFDI and SFDI derivation from a
  device certificate, and ECDSA P-256 test PKI generation (CA, server with DNS
  and IP names, devices).
- **Code generation** — the generator in `internal/gen` and the upstream
  sources it reads, pinned by URL and SHA-256 in `schemas/manifest.json` and
  downloaded by `make download` (they are not redistributed). `make generate`
  regenerates; explicit, documented overrides correct two upstream defects.
- **CI** — regenerates from upstream on every push and fails on drift, then
  round-trips the 80 official IEEE examples and validates the encoded documents
  with `xmllint` against the official IEEE 2030.5 and CSIP-AUS schemas. A weekly
  workflow opens an issue when upstream content changes or a release appears.

### Verification

- All 80 examples of the IEEE 2030.5-2023 supplemental material decode,
  re-encode to equal values and, where the example itself is valid, validate
  against `sep.xsd`.
- CSIP-AUS documents (DERControl with operating envelope limits, EndDevice with
  connection point, ConnectionPoint, DERSettings, DERCapability) validate
  against the official CSIP-AUS v1.3 schemas.
- The SFDI matches the worked example of IEEE 2030.5 (`167261211391`).

---
