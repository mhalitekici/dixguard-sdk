## 0.9.0.dev1 · unpublished

- Add init, doctor and demo commands and a four-node LangGraph example.
- Negotiate bounded single-attempt approval windows, retaining legacy defaults.

# Changelog

## 0.8.1 (Phase 8.1 release)

- Make the verified Phase 8.1 SDK available through the normal PyPI install
  command. Runtime behavior is identical to 0.8.1.dev1.
- Retain the documented alpha maturity and operational limitations.

## 0.8.1.dev1 (published Phase 8.1 candidate)

- Expose opt-in local queue diagnostics for peak occupancy, admissions,
  and capacity drops by fixed telemetry kind.

## 0.8.0.dev2 (unpublished Phase 8 evaluation candidate)

- Preserve caller cancellation when an async recovery response or callback
  completion arrives on the same event-loop turn. Keep the existing timeout
  budgets and async cancellation outcome handling.

## 0.8.0.dev1 (unpublished Phase 8 evaluation candidate)

- Pin the SDK artifact used for the final comparative evaluation and local
  demonstration. Runtime recovery and telemetry behavior match Phase 7.1.
- Verify that a caller's shutdown timeout can expire during a transient
  delivery failure, with the same SDK instance still able to finish draining.

## 0.7.1.dev1 (unpublished Phase 7.1 candidate)

- Give background telemetry four attempts by default with bounded equal-jitter waits.
- Expose local confirmed failures, unconfirmed outcomes, acknowledgements
  after retry, and queue overflow through `telemetry_delivery_stats`.

## 0.7.0.dev1 (unpublished Phase 7 candidate)

- Retry one missing live approval response and one unacknowledged outcome
  report within the original monotonic budget. A claim is still single-use
  and the SDK never retries a claim with an uncertain response.
- Send cumulative drop and delivery-failure counters plus outstanding
  queue depth to a compatible platform with runtime heartbeats.

## 0.6.0.dev2 (unpublished Phase 6 candidate)

- Require exact platform handoff authorization for the agent, contract version,
  source, target, and repair method before starting a semantic repair.
- Require matching application-owned workflow and revision provenance for
  checkpoint restoration. Keep that provenance in the application.
- Apply the same monotonic claim deadline to synchronous and asynchronous
  repairs, including result validation.

## 0.6.0.dev1 (unpublished Phase 6 candidate)

- Observe application-owned contracts and declared quality evidence without transmitting values.
- Authorize one local handoff repair through the existing live invocation and approval flow.

## 0.5.0.dev2 (unpublished Phase 5 hardening candidate)

- Validate recovery operation IDs independently of telemetry label cleanup.

## 0.5.0.dev1 (unpublished Phase 5 candidate)

- Wait for a scoped operator decision within the original monotonic recovery budget.
- Instrument supported LangChain Core, LangGraph and OpenAI Python v1 call paths through optional adapters.
- Preserve native exceptions and intentional LangGraph interrupts and forward only bounded metadata.

## 0.4.0.dev2 (unpublished Phase 4 hardening candidate)

- Cap each recovery lease and attempt budget with local monotonic deadlines.
- Skip recovery handshakes when an operation registers no recovery strategy.

## 0.4.0.dev1 (unpublished Phase 4 candidate)

- Run policy-authorized retry, provider fallback, and context recovery in the local SDK.
- Add separately scoped recovery credentials, bounded attempts, and outcome reporting.
- Keep recovery opt-in and retain passive support for legacy platforms.

## 0.3.0.dev1 (unpublished Phase 3 candidate)

- Negotiate bounded diagnostic span fields with Phase 3 platforms.
- Report optional HTTP status, failure origin, validation and retry hints, and actual retry counts.
- Preserve existing telemetry payloads when optional diagnostics are unavailable.
- Give Phase 3 candidates a distinct development version and record the Git commit and
  SHA-256 digests of the wheel and source distribution.

## 0.2.0

- Negotiate protocol 2 capabilities while preserving registration and execution reporting.
- Track runtime identities, heartbeat acknowledgements, and confirmed graceful stops.
- Record context-local workflow and agent spans and explicit LLM and tool calls.
- Propagate traces between cooperating processes using version 00 traceparent.
- Account for unsupported explicit spans and split batches rejected by size limits.
- Add a runnable company integration example with simulated provider metadata.
- Keep injected HTTP transports open until telemetry and heartbeat shutdown finish.
- Confirm runtime stop only after the backend returns the heartbeat acknowledgement.

## 0.1.1

- Prepared the first public release with MIT licensing and author metadata.
- Restricted release archive contents and verified wheel installation in a
  standard Linux virtual environment.
- Documented the platform roadmap and current SDK limitations.

## 0.1.0

- Added the typed `Supervisor` API for authentication and explicit agent registration.
- Added synchronous and asynchronous execution instrumentation, workflow IDs,
  and exception and cancellation reporting.
- Added bounded background delivery, batching, retries, and loss counters.
- Added a test-only API backend, example integrations, and Windows and Linux CI.
