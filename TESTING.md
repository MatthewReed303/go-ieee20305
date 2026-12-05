# Testing

How to run each test tier of go-ieee20305. What each feature is tested by is
in [docs/FEATURES.md](docs/FEATURES.md); the results against other
implementations are in [INTEROPERABILITY.md](INTEROPERABILITY.md).

## Tiers

| Tier | Command | Needs | In CI |
|---|---|---|---|
| Unit | `make test` | Go | every pull request |
| End-to-end | `make e2e` | Go | through `make test`, as `e2e` is one of the library test packages |
| Shuffled, twice | `make stress` | Go | every pull request (job Race and shuffle) |
| Coverage | `make coverage-gate` | Go | every pull request (job Coverage gate) |
| Fuzz | `make fuzz` | Go | 10 s per target in CI; 5 min per target nightly (Fuzz workflow) |
| Benchmarks | `make bench` (codecs, the scheduler, a list GET of the server) | Go | not run |
| Cross-compilation | `make cross` | Go | not run by this repository's workflows |
| Schema tests | `make download`, then `make test` | network for the download, `xmllint` | job Generated code |
| Generated code | `make generate-verify`, `make generate-check` | network for `generate-check` | job Generated code |
| Feature matrix | `make features` | Go | job Generated code |
| tlsccm | `make test-tlsccm` | Go 1.26.8, staticcheck, golangci-lint, govulncheck | job tlsccm |
| Interop | `make interop` | Docker, staticcheck, golangci-lint | every pull request (Interop workflow) |

`make check` is the local gate: format, `nodeps`, `features`,
`generate-verify`, lint, vet, govulncheck, tests, the coverage gate and tlsccm.

## End-to-end

`e2e/` runs the client and agent of this module against the server of this
module, over HTTPS with mutual TLS on loopback. `e2e/chaos_test.go` injects
latency, unavailability, aborts, connection resets, corruption and truncation
through `internal/chaos`, with fixed seeds. This shows that the two sides agree
with each other, not that they agree with anyone else.

## Hostile peers

`client/hostile_test.go` runs the client against a server that lies about
its lists (`all` of 0 or 2^32-1, pages that ignore `s`), fans out links
without end, loops redirects or leaves the server, sends bodies that never
end or stall, and documents that are no XML or nest deeply.
`server/hostile_test.go` sends the server query parameters at and beyond
their limits, oversized, malformed and nested bodies, subscription floods,
notification URIs that spell loopback and link-local addresses, receivers
that redirect, stall or never end their answer. `discovery/hostile_test.go`
floods the browser's cache and feeds it malformed packets, and
`internal/dnsmsg/boundary_test.go` checks the limits of names, labels,
pointers, sections and record data.

`server/hostile_test.go` also has one device post into the lists of the
resources it creates until the server refuses, and checks the number of
resources it owns. `server/managed_budget_internal_test.go` has an
aggregator register EndDevices for LFDIs it makes up until the server
refuses, by number and by resources, and has the devices of an aggregator
share one budget while a device of its own keeps its own.
`server/managed_restart_internal_test.go` restarts a server on its store
and checks that both bounds hold, and `server/managed_record_internal_test.go`
that a device without a record creates nothing until provisioned, that a
record without an EndDevice is removed at start, and the store's faults.
`agent/limits_test.go` has a server list more events
than an agent keeps, and `schedule/limits_test.go` bounds the events, the
comparisons a resolution makes and the transitions that wait for a
subscriber.

### Allocation budgets

A limit on a length is tested with the bytes the code allocates, not only
with the error it returns: `server/budget_internal_test.go` and
`client/budget_test.go` send bodies of up to 2^62 declared bytes, and
bodies without end, at a limit of 64 KiB, and lists that claim 2^32-1
items, and compare what `runtime.MemStats` counts with a budget derived
from the limit. `internal/dnsmsg/boundary_test.go` does the same for DNS
section counts.

The paths that serve every request are pinned with `testing.AllocsPerRun`
when no optional callback is set, so that a fact or a decision point
costs nothing unless it is configured: `server`
`TestServeHTTP_AllocationBudgetUnset` (a GET of `/tm` and of `/dcap`) and
`client` `TestNotificationHandler_AllocationBudgetUnset`. The budgets were
measured with go1.26 and go1.27, and the tests skip other versions and the
race detector.

## Decision points and facts

| What | Covered by |
|---|---|
| A refusal of every request has no effect | `server` `TestAuthorizer_RefuseAllSweep`: each method of each resource of both editions, with and without hooks; the store, the hooks, the `FlowPolicy` and `OnResponse` are unchanged |
| The refusal answers as the error says | `TestAuthorizer_Refusals` |
| The Authorizer cannot widen | `TestAuthorizer_Supplemental` |
| A panic or `runtime.Goexit` refuses | `TestAuthorizer_PanicAndGoexit`; `client` `TestNotificationAuthorizeFailures`; `TestNotificationURIAllowedFails` |
| A decision after `Close` or after its request ended refuses | `TestAuthorizer_LateDecision`; `client` `TestNotificationAuthorizeFailures` |
| Notifications are decided too | `TestAuthorizer_Notifications` |
| Facts name their stage, and a fact that panics changes nothing | `TestRequestReports`, `TestStatusOfAbnormalHandling`, `TestOnResponsePanics`; `client` `TestNotificationReports`; `e2e` `TestAgentOnNotification` |
| Optional interfaces of `Metrics` are found | `TestServerMetricsExtensions`, `client` `TestClientMetricsExtensions` |
| A failed event handler says nothing it did not do | `e2e` `TestDERHandlerFailureResponses` (error, panic, `ResponseError`), `TestDERHandlerGoexit`; `server` `TestEventMetricsGoexit` |

## Lifecycle contract

The rows are those of the organisation's contract matrix for types that
own goroutines: the Agent, the Server (with its notifier and its event
scheduling), the Scheduler and the advertisement and browser of
`discovery`. Lifecycle tests wait for events (a channel, a request the
other side has received, a goroutine seen blocked at the wait a test means
to interrupt), not for time.

| Row | Covered by | Notes |
|---|---|---|
| L1 Close twice | `agent` `TestCloseTwice`; `server` `TestServerCloseTwice`; `schedule` `TestCloseTwice`; `discovery` `TestBrowseAdvertise` (second `Close` of an advertisement) | Each `Close` returns; the server's returns nil |
| L2 Concurrent Close | the same tests, from 8 goroutines | |
| L3 Close during a blocked read | `agent` `TestCloseEndsRun` (a request the server does not answer); `server` `TestHostileReceiverAtClose` (a receiver that does not answer a notification) | |
| L4 Close during a write | n/a | `net/http` owns the streams |
| L5 Close during a handshake | n/a in this module | `net/http` and `crypto/tls` own it; `tlsccm` tests its listener (`TestListenerClose`; with a Logger that blocks, `TestListenerPendingHandshakeBound`) |
| L6 Cancel a pending request | `client` `ErrCanceled` tests (`errors_test.go`); `agent` `TestRunEndsWithContext` | |
| L7 Late response | n/a | one request per HTTP exchange, no correlation of the library's own |
| L8 Response after reconnect | n/a | no session state |
| L9 Callback calls a public method | `agent` `TestHandlerCallsAgent`; `server` `TestHooksAndConfig` | |
| L10 Callback calls Close | `agent` `TestCloseFromHandler` (a handler, a `Metrics` method, two handlers at once), `TestCloseFromAHandlerDoesNotWaitForIt`; `server` `TestServerCloseFromMetrics` (an event, a notification, both at once), `TestCloseFromApplicationCodeOfTheServer` | `TestCloseDoesNotWaitForHandler` and `TestServerCloseDoesNotWaitForMetrics`: a `Close` on another goroutine returns too, and counts the code it left (`AbandonedCallbacks`) |
| L11 Slow callback | `agent` `TestSlowHandler`; `server` `TestHostileReceiverAtClose` and the notification retry tests | A handler that does not return holds back its function set only |
| L12 Queue at capacity | `schedule` `TestQueueBound`, `TestQueueCompaction`, `TestQueueKeepsUp`; `agent` `TestSlowHandler`, `TestRespond` (Responses kept to send again); `server` `TestNotificationShareOfOwner`, `TestNotificationShareOfAnAggregator`, `TestNotificationEightOwnersFillTheWorkers`, `TestNotificationWorkersPerOwner`, `TestNotificationSlotWaitBounded`, `TestNotificationShareWaitEndsWithClose`, `TestNotificationShareReleased` (the notification slots: one owner's share, an aggregator's share with its devices, the bounded wait, `testing/synctest`); `tlsccm` `TestListenerPendingHandshakeBound` (connections over the bound), `TestListenerOneAddressLeavesPlacesForOthers`, `TestListenerOneSourceCappedAtItsShare`, `TestListenerSixteenSourcesFillThePlaces`, `TestListenerShareOfASource`, `TestListenerBoundBeforeShare`, `TestListenerShareOption` (the share of one source: an IPv4 address, an IPv6 /64), `TestListenerShareReleasedAtHandshakeTimeout`, `TestLogLaneDrops` | |
| L13 Concurrent sessions | `server` `TestAccess`, `TestConcurrentRegistration`; `e2e` with several devices | |
| L14 Failure during startup | `server` `TestBootstrapGetError`, the store fault sweeps of `faults_internal_test.go`; `discovery` `TestBrowseErrors`, `TestAdvertiseErrors` | Each package's `TestMain` then finds a goroutine a failed start left |
| L15 Shutdown(ctx) | n/a | no `Shutdown` method |
| L16 Close racing a retry | `agent` `TestCloseEndsRun` (`Run` waiting to start again, and waiting for its next poll) | |

Code of the application that does not return normally (a handler, a
`Metrics` method, a `Logger`) is covered by `TestHandlerDoesNotReturnNormally`,
`TestMetricsDoNotReturnNormally`, `TestPollCallbacksDoNotReturnNormally`,
`TestReadingsDoNotReturnNormally` and `TestLoggerDoesNotReturnNormally` in
`agent`, and `TestServerMetricsDoNotReturnNormally` and
`TestServerLoggerDoesNotReturnNormally` in `server`. On the server's own
goroutines (C10), `TestNotifierContainsApplicationPanics` covers a `Get`
hook, the `Store`, the `Profile`'s codec, `NotificationRetry` and the
`NotificationClient`'s `Transport` on a notifier worker,
`TestNotifierGoexitDuringChange` a Goexit there with a change during the
attempt, and `TestEventWriterContainsApplicationPanics` the `Store` on the writer of
event states, and `TestEventObserverContainsApplicationCode`
`EventMetrics` and the `Profile` on the goroutine that tells it.

### Callback isolation (C1 to C12)

Rows C1 to C12 of otfabric/engineering `standards/concurrency.md`
(policy 1.8, CONC-R01 and CONC-R02) for the code of the application in
[ARCHITECTURE.md](ARCHITECTURE.md#application-code). The `testing/synctest`
tests hold the code on a gate, in a bubble that requires every goroutine
to have ended when the test ends; those whose failure would block on a
mutex run on real time, with bounded waits for the failure only.

| Row | `server` | `agent` | `client` (`NotificationHandler`) |
|---|---|---|---|
| C1 A callback blocks | `TestCloseAbandonsHeldApplicationCode` (each of `NotificationClient`, `NotificationURIAllowed(Context)`, `NotificationRetry`, `NotificationMetrics`, a `Get` hook, the `Authorizer`, the `Store` and the `Logger` on a worker, the `Store` on the writer, `EventMetrics`); `TestABlockedEventMetricsHoldsNoStatusWrite`; `TestAuthorizer_BlockingHoldsItsRequest`; `TestNotificationShareOfOwner`; `TestAHeldStoreHoldsOneDevice` (a `Store` that holds one device's registration holds no other device); `TestAHeldPostHoldsNoOtherDevice` and `TestALongMirrorPostHoldsNoOtherDevice` (one device's post of a mirror or a Response holds no other device's); `TestAHeldStatusWriteHoldsOnlyItsEvent`; `TestEventTimerRunsNoApplicationClock` (a `Clock` or `EventClock` that blocks is not on the timer of the events: the events go on), `TestEventTimeFollowsTheClock` | `TestCloseAbandonsAHeldHandler` (a handler, `Metrics.OnEvent`), `TestRunDoesNotWaitForHeldReadings`, `TestSlowHandler`, `TestC01HeldPollCallbackDoesNotStopPolling` (each of `OnAssignments`, `OnFile`, `OnDefaultDERControl`, `Metrics.OnPoll`, the `Logger`: the polls go on), `TestPollsGoOnWhileOnResponseBlocks` (`Metrics.OnResponse` of a Response sent again), `TestPollsGoOnWhileTheClockBlocks` (`Config.Clock`) | `TestC01BusySubscriptionAnswers503AtOnce` |
| C2 Same-API reentrancy | `TestApplicationCodeMayCallTheServer` (a hook on a request and on a worker, `NotificationMetrics`, `EventMetrics` read and change the store through `Admin`); `TestAStoreThatCallsAdminWithItsContext` (a `Store` that calls `Admin` for its own device or resource: `ErrConflict` at once) | `TestHandlerCallsAgent` | `TestHandleMayPostToItsOwnHandler` |
| C3 Cross-API reentrancy | `TestApplicationCodeMayCallTheServer` (`Stats`, `AbandonedCallbacks`); `TestAStoreThatCallsAdminWithItsContext` (a domain before its own: `ErrConflict`; one after it: done), `TestReservationOrder` | `TestCloseFromHandler` | n/a: the handler has no other API |
| C4 Close from a callback | `TestCloseFromApplicationCodeOfTheServer` (each callback of C1, directly and from a goroutine it waits for), `TestServerCloseFromMetrics` | `TestCloseFromAHandlerDoesNotWaitForIt`, `TestCloseFromHandler` | n/a: no Close |
| C5 Every reservation occupied | `TestNotificationShareOfOwner`, `TestNotificationEightOwnersFillTheWorkers`, `TestNotificationSlotWaitBounded`; `TestEveryChangeWaitsWithinItsContext` (each domain held: its changes fail at the end of their context, 503); `TestAReservationWaitIsBounded` (30 s at most, whatever the context); `TestRegistrationsInProgressCount`; `TestAMirrorPostCountsResourcesOnce`, `TestAMirrorPostIsBounded`, `TestMatchingAChangeReadsNoStore` (the work under a device's reservation is bounded); `TestAnUnrecordedDeviceWaitsForNoOne`, `TestNoNotificationsToADeviceWithNoRecord` (no notification is attempted for a device with no record: counted, and the others go out at once) | `TestSlowHandler` (a function set's bounded queue) | n/a: no reservation; each notification is its own request |
| C6 Repeated timeouts | `TestNotificationSlotWaitBounded`; `TestAHeldStatusWriteHoldsOnlyItsEvent` (a held status write is counted after 30 s), `TestStatusWritesInTheStoreStayWithinTheirSlots` (a write keeps its slot until the `Store` returns: at most 16 in the `Store`, whatever it does with its context), `TestAStoreThatCancelsTheEventItWrites`; `TestConflictingChangesWaitWithinTheirContexts` (three rounds of 30: no goroutine or waiter left) | `TestSlowHandler` | n/a: no executor |
| C7 A late result | `TestAuthorizer_LateDecision`, `TestFlowPolicyAnswerAfterTheRequestEnded`, `TestAcquireAfterClose`, `TestCloseAbandonsHeldApplicationCode` (no change after `Close`) | `TestCloseAbandonsAHeldHandler` (no Response after `Close`), `TestLateErrorIsLoggedAndClosedDelivers` (a poll callback's error after its wait is logged), `TestQueuedFileNoLongerListed` | `TestNotificationAuthorizeFailures` |
| C8 An observer blocks or fails | `TestABlockedEventMetricsHoldsNoStatusWrite`, `TestOnResponsePanics`, `TestServerMetricsDoNotReturnNormally` | `TestMetricsDoNotReturnNormally`, `TestC08BlockedLoggerDropsAndCounts` | `TestNotificationReports` |
| C9 Uncertain persistence | `TestARegistrationThatDidNotFinish` (committed, then failed and not undone: uncertain, 503 while reading back fails, then the one `EndDevice` is kept), `TestARegistrationThatFailedIsUndone`, `TestReconcilingADevice`, `TestDeletionOfAnEndDeviceWhoseDeviceWent`; lists and event statuses are read before each change of them; `TestEventsOfTheStoreAreScheduledAtStart`, `TestNewFailsWhenTheEventsCannotBeLoaded` (a new server takes over the events of its store) | n/a: no store | n/a: no store |
| C10 Panic or Goexit | `TestNotifierContainsApplicationPanics`, `TestNotifierGoexitDuringChange`, `TestEventWriterContainsApplicationPanics`, `TestEventWriterGoexit`, `TestEventObserverContainsApplicationCode`, `TestEventMetricsGoexit`, `TestEventMetricsFailureLogHoldsNoTransition` (the failure is logged after the replacement starts, through a queue: a `Logger` that blocks holds no transition), `TestNotificationURIAllowedFails`, `TestAuthorizer_PanicAndGoexit`, `TestAStoreThatDoesNotReturnNormally` (a registration's `Store` panics or calls `runtime.Goexit` after it committed) | `TestHandlerDoesNotReturnNormally`, `TestRunLoopHandlerGoexit`, `TestReadingsDoNotReturnNormally`, `TestPollCallbackGoexit`, `TestLoggerGoexitIsReported` | `TestNotificationReports` |
| C11 Shutdown while abandoned | `TestCloseAbandonsHeldApplicationCode` (`AbandonedCallbacks` 1, then 0), `TestServerCloseDoesNotWaitForMetrics`, `TestEventMetricsIsQueuedOutsideApplicationCode`, `TestHostileReceiverAtClose`, `TestNotificationSlotWaitBounded`, `TestAcquireAfterClose`, `TestCloseWithSlowReceiversHeld`, `TestCloseWhileAStoreHoldsARegistration`; `TestCloseDrainsStatusWritesAndEventMetrics` (`Close` lets them finish for one second), `TestCloseCountsTheEventTransitionsItDiscards`, `TestCloseCountsTheStatusWritesItDiscards`, `TestCloseCountsTheNotificationsItCutsShort` (then discards and counts the rest) | `TestCloseAbandonsAHeldHandler`, `TestRunDoesNotWaitForHeldReadings`, `TestRunEndsTheMeteringWhileItSleeps`, `TestCloseDoesNotWaitForHandler`, `TestC11CloseWithAHeldClock`; `TestCloseDrainsTheQueuedTransitions` (`Close` lets the handlers take the transitions queued for one second), `TestCloseCountsTheTransitionsItDiscards` (then discards and counts the rest, and the log records after it) | n/a: no Close |
| C12 Nothing configured | `TestServeHTTP_AllocationBudgetUnset` | `TestC12NothingConfigured` (no handler, `Metrics`, `Logger` or `Clock`) | `TestNotificationHandler_AllocationBudgetUnset` |

`discovery` (the `PacketTransport` of an advertisement and of browsing,
and the `Logger` of each): C1 `TestAHeldWriteHoldsNoQuery`,
`TestBrowseWithAHeldTransport`, C4 `TestCloseFromWritePacket`, C8
`TestC08BlockedLoggerHoldsNoAnswer` (a `Logger` that blocks holds no
answer; records beyond 16 are dropped and counted), C1, C8 and C11
`TestBrowseLoggerThatBlocksHoldsNoBrowsing` (a `Logger` of `Browse` that
blocks holds no response, records beyond 16 are dropped and counted, and
the end of the context closes the channel), C10
`TestAFailingWritePacket`, `TestATransportCloseThatFails`,
`TestLoggerGoexitIsReported`, C11 `TestCloseWithAHeldWriteIsBounded`,
`TestCloseWithAHeldTransport` (`ReadPacket`, `Close`),
`TestBrowseWithAHeldTransport` (`ReadPacket`, `WritePacket`); C2, C3, C5
to C7, C9 and C12 are n/a: the transport has no API of the advertisement
to call but `Close`, no reservation, no late result, no store, and
nothing optional.

`client.Client` (its `Metrics`, `Logger` and `RetryPolicy`): C1 and C8
`TestCallsGoOnWhileMetricsAndLoggerBlock` (the calls go on; records and
calls beyond 64 are dropped and counted), and in `agent`
`TestPollsGoOnWhileTheClientMetricsBlock` (an agent's polls go on); C1
and C6 `TestARetryPolicyThatDoesNotAnswerIsAbandoned` (a `RetryPolicy`
of the application is waited for 1 s at most, then abandoned and
counted, and the request is not sent again),
`TestARetryPolicyIsWaitedForWithinTheContext`,
`TestARetryPolicyThatAnswersIsFollowed`; C10
`TestMetricsDoNotReturnNormally`, `TestLoggerDoesNotReturnNormally` (one
that panics or ends its goroutine is stopped there, and the call goes
on), `TestMetricsThatEndTheirGoroutineAreReported`,
`TestARetryPolicyThatFailsIsLogged`; C12 `TestDeviceCapabilityAndLinks`
(none of them set); C2 to C5, C7, C9 and C11 are n/a: the client has no
other API to call back into, no reservation, no late result that changes
an outcome (an abandoned `RetryPolicy` answers to no one), no store and
no `Close` (its observation goroutine runs only while calls or records
wait for it: `TestTransient` of `internal/lane`).

`schedule` (a `Scheduler`'s `Clock` and `Options.Conflicts`): C1
`TestC01BlockingClockHoldsOnlyItsCall` (a `Now` or `AfterFunc` that blocks
holds no other call), `TestConflictsRunsWithNoLockHeld/Blocks` (a
`Conflicts` that blocks holds only its `Upsert`), C2
`TestC02ReentrantClock` (`Now`, `AfterFunc` and `Stop` that call the
`Scheduler`), `TestConflictsRunsWithNoLockHeld/Reenters`,
`TestConflictsAskedAgainAfterAConcurrentChange` (a `Conflicts` that
upserts), C4 `TestConflictsThenClosed`, C7
`TestConflictsAskedAgainAfterAConcurrentChange` (an answer about an event
that changed meanwhile is not used), C11 `TestC11CloseWithABlockedClock`
(`Close` calls no method of the clock), `TestCloseCountsTheTransitionsItDiscards`,
`TestDrainHandsOverWhatIsQueued`, `TestDrainEndsWithItsContext`, C10
`TestConflictsThatPanicsEndsOnlyItsUpsert`, C12 `TestScenarios` (no
`Conflicts`: all events conflict), and `TestNowOrdersRacingReads`; the
other rows are n/a: a clock and `Conflicts` have no reservation, no
other API and no store, and a clock is always configured.

The C11 tests of `server`, `agent`, `discovery` and `tlsccm` also
compare the goroutines with those before the test (`internal/leakcheck`):
after
`Close` (or `Run`, or the end of `Browse`) returns, only the goroutines in
the held code are left, none of the library waits for them, and none is
left once it returns.

`tlsccm` (C1, C5, C6 for its handshakes, the methods of its inner
listener's connections and its `Logger`):
`TestListenerPendingHandshakeBound`, `TestLogLaneDrops` and the share
tests of L12, `TestStalledPeersAndTheirTimers`,
`TestAddressesAreTakenOnTheirConnections` and
`TestAHeldCloseHoldsNoOtherConnection` (a connection's `RemoteAddr` or
`Close` that holds holds no other connection),
`TestConnectionsWaitingForTheirAddress`,
`TestRefusedConnectionsWithAHeldClose`; C10 `TestAnInnerCloseThatFails`,
`TestAConnectionThatFailsInItsHandshake`, `TestConnectionMethodsThatFail`
(a panic and `runtime.Goexit` in a connection's `RemoteAddr` and
`Close`); C11 `TestCloseWithHeldApplicationCode` (the inner `Accept` and
`Close`, a handshake's `Read`, its `Close` by the timer and by `Close`,
the `Logger`), `TestRefusedConnectionsWithAHeldClose`,
`TestConnectionsAcceptedAsCloseBegins`, `TestConnectionsAsCloseBegins`;
the handshake against its timer, in both orders,
`TestAHandshakeAndItsTimer`.

### Goroutine leaks

`internal/leakcheck` compares the goroutines of two stack dumps by their
identifiers: one that was started since the first dump and still exists is
reported with its stack. There is no tolerance in numbers. The `TestMain`
of `agent`, `client`, `csipaus/csipserver`, `discovery`, `e2e`, `schedule`,
`security` and `server` runs the package's tests and then fails the run
if a goroutine they started is left; `leakcheck.Check(t)` does the same
around one test.

## Interop

`interop/` is a module of its own, because it depends on `tlsccm`. It runs the
container images of
[ieee20305-interop](https://github.com/otfabric/ieee20305-interop), pinned by
digest in `interop/images.go`; `TestWorkflowPins` checks that the Interop
workflow pins the same images. `make interop INTEROP_TESTFLAGS=-v` prints every
test. Each image can be overridden with its environment variable, such as
`IEEE20305_INTEROP_ENVOY_IMAGE`. `IEEE20305_INTEROP_TRACE`, when set, turns on
the trace output of the server tests.

Known bugs of other implementations are listed in `interop/known_test.go`. Such
a test is skipped while the bug reproduces (`KNOWN_BUG`) and fails once it no
longer does. An operation or cipher suite an image does not declare is skipped
as `SKIP_UNSUPPORTED`.

## Prerequisites and skips

A missing prerequisite skips, unless the switch of the test is set: then it
fails.

| Test | Skipped without | Fails instead with |
|---|---|---|
| The interop suite (build tag `interop`) | Docker | `IEEE20305_REQUIRE_INTEROP=1`, which `make interop` sets |
| `TestOfficialExamples`, the schema tests of `csipaus` | `schemas/upstream` (`make download`) | `IEEE20305_REQUIRE_SCHEMAS=1` |
| `TestEditionsValidate`, schema validation in `csipaus` | `xmllint` and `schemas/upstream` | `IEEE20305_REQUIRE_SCHEMAS=1` |
| Multicast tests of `discovery` | a host that delivers multicast; also skipped with `-short` | `IEEE20305_REQUIRE_MULTICAST=1` |
| Tests in `internal/gen/emit` that build a module | the `go` tool; also skipped with `-short` | |

CI's job Generated code installs `xmllint`, downloads the schemas and sets
`IEEE20305_REQUIRE_SCHEMAS`; its Coverage gate job sets
`IEEE20305_REQUIRE_MULTICAST`.

## Coverage

`make coverage-gate` requires `COVER_MIN` percent (90) of statements with the
race detector, over `COVER_PKGS` in the [Makefile](Makefile), and
`make coverage-pkg-check` requires `COVER_PKG_MIN` (90) of each of its packages. The shared `go-ci`
workflow is a separate gate, with its own `coverage-min` in
[ci.yml](.github/workflows/ci.yml). `COVER_PKGS` leaves out:

| Excluded | Why |
|---|---|
| `/examples` | example programs, built by `make build` and partly run in CI |
| `internal/gen` | the command of the code generator, run by `make generate`; its subpackages are counted |
| `e2e` | holds tests only |
| `tlsccm`, `interop` | nested modules, not part of `./...` |

## Fuzzing

`make fuzz` runs every `Fuzz` function of the library packages: it finds
them with `go test -list`, so a new target needs no registration.
`make fuzz-targets` lists them as `<package>:<target>`, and
`make fuzz FUZZ_TARGETS=<package>:<target>` runs only those given.
`make fuzz FUZZTIME=5m` sets the time per target.

A failing input lands in the target's `testdata/fuzz/<target>/` directory. The
Fuzz workflow keeps such inputs as the artifact `fuzz-failures`. To make one a
regression test, fix the bug and commit the input in that directory: `go test`
then runs it on every pass.

## When CI runs

| Event | Workflow | What runs |
|---|---|---|
| Pull request | `pr.yml` | `docs.yml` (docsync, otfabric-policy) always; `ci.yml`, `interop.yml` unless every changed file is documentation; then `OT Fabric Required Checks` |
| Push to a branch | none | nothing; dispatch `ci.yml`, `interop.yml` to test a branch without a pull request |
| Push to `main` | `docs.yml` | the light checks; the merged commit was tested as the pull request's merge commit |
| Schedule | `fuzz.yml`, `schema-updates.yml` | the scheduled runs, on `main` |
| Release | `release.yml` | the release workflow tests the release commit again |

Documentation means an added or modified `*.md` file outside `.github/`, `testdata/` and `vendor/`, other than `AGENTS.md` and `CLAUDE.md`. A deleted or renamed document, or any other file, runs everything. `OT Fabric Required Checks` fails unless every job that applies succeeded; its summary lists them.
