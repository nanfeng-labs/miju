# Changelog

## [Unreleased]

## [0.4.2](https://github.com/nanfeng-labs/miju/releases/tag/v0.4.2)

- bump: to v0.4.2 ([#224](https://github.com/nanfeng-labs/miju/pull/224))

### Fixes

- **Core, pipes, and persistence:** isolate stalling leftover flush errors in `Turn` and `Pipe`; retry failed lifecycle hooks without double-closing backends; harden `BackoffStrategy` timers and jitter; add opt-in `TaskEvent::Reschedule` support on `TaskPersistLayer` and wake sibling streams on `Persisted` close; enable `LongRunningConfig` timeouts without the `sleep` feature; stop paused workers on monitor shutdown; preserve `TaskId` and status details on core helpers. ([#223](https://github.com/nanfeng-labs/miju/pull/223))
- **Middleware (`miju`):** walk error source chains in `RetryPolicy`, `SentryLayer`, and lifecycle classification; remove unsafe drop in `CatchPanicLayer`; fix minimal `sentry-core` mode scoping and router/config edge cases. ([#223](https://github.com/nanfeng-labs/miju/pull/223))
- **Codecs and file storage:** add `MsgPackNamedCodec` and bounded `BincodeCodec` decode limits; preserve typed `TaskId`s and CSV idempotency keys across reopen; harden `Shared` metadata propagation and legacy keyed CSV compatibility. ([#223](https://github.com/nanfeng-labs/miju/pull/223))
- **Workflows:** fix `RepeatUntil`, `FilterMap`, `Fold`, `Graph`, and `StoreResults` edge cases, and implement `Vacuum` on `InMemoryWorkflow`. ([#223](https://github.com/nanfeng-labs/miju/pull/223))

## [0.4.1](https://github.com/nanfeng-labs/miju/releases/tag/v0.4.1)

- bump: to v0.4.1 ([#222](https://github.com/nanfeng-labs/miju/pull/222))

### Fixes

- **Shared backends and memory sinks:** wait for sibling `poll_sink` locks on permitted `MemorySink` `start_send` instead of dropping tasks with a busy error; preserve stored and in-doubt idempotency keys on readiness and flush errors; expire failed-flush ownership once a later flush succeeds; reset thread-local error context before flush and close and guard `PollHolderGuard` thread ID cleanup; prevent producer starvation on multi-step readiness sinks under contention without clobbering concurrent backend or timer wakeups; keep nested `Shared` double-flush failures from mixing batches; report flush and close failures of tasks buffered before wrapping in `Shared` or `MemorySink`. ([#220](https://github.com/nanfeng-labs/miju/pull/220)) ([#221](https://github.com/nanfeng-labs/miju/pull/221))
- **Pipes:** stop idle nested `Pipe`s from spinning on multi-step readiness destinations; preserve `Sink::poll_close` wakeups beside an idle worker; release reserved destination readiness on source errors and `Backend::poll_close` without stealing producer batches or errors; prevent `Shared<Pipe>` worker close starvation across fast, slow, and cancelled flushes; preserve retry backoff and error isolation when an idle worker polls beside a producer-failed full destination. ([#220](https://github.com/nanfeng-labs/miju/pull/220)) ([#221](https://github.com/nanfeng-labs/miju/pull/221))
- **Destructor panic containment:** contain panics raised while dropping inner futures, `Monitor` state, and workflow broadcast panic payloads. ([#220](https://github.com/nanfeng-labs/miju/pull/220))
- **Workflows:** propagate completable predecessors when assigning graph join task IDs and filter uncompletable joins during fan-out so mid-graph starts fail fast instead of stalling. ([#221](https://github.com/nanfeng-labs/miju/pull/221))
- **File storage:** reject invalid UTF-8 CSV first lines instead of treating them as empty headers; report poisoned locks in `Backend::poll_ready` and update `FileStorageError::PoisonedLock` documentation; skip dropped-handle staged cleanup when `flush` fails; use a trie for dotted key insertion to avoid overflow and excessive allocation on large numeric keys. ([#221](https://github.com/nanfeng-labs/miju/pull/221))

## [0.4.0](https://github.com/nanfeng-labs/miju/releases/tag/v0.4.0)

- bump: to v0.4.0 ([#219](https://github.com/nanfeng-labs/miju/pull/219))

### Upgrading to v0.4.0

This release changes the graph workflow join protocol, file storage result records, and several sink, pipe, `Shared`, circuit breaker, and `Monitor` contracts. Check the following before upgrading.

#### Stored formats and wire protocols

- **Graph workflow join protocol.** Graph tasks queued by `miju-workflow` 0.3 follow a different join protocol. Let queued graph tasks finish before upgrading, do not run both versions on one queue, and ensure backends drop tasks whose idempotency key they have already accepted. ([#184](https://github.com/nanfeng-labs/miju/pull/184))
- **CSV file storage attempt counts.** `result_v1` cells now store the attempt count as a second array element. Version 0.3.0 refuses to open files that contain an attempt count and leaves them unchanged. Upgrade every reader and writer of a file before a 0.4.0 worker stores results in it. ([#199](https://github.com/nanfeng-labs/miju/pull/199))
- **JSON file storage null results and attempt counts.** Entries now store `attempt` and, when a stored result is `null`, `null_result`. Version 0.3.0 ignores these fields and treats reopened `null` results as pending. ([#198](https://github.com/nanfeng-labs/miju/pull/198)) ([#199](https://github.com/nanfeng-labs/miju/pull/199))

#### Behaviour and dependency changes

- **Feed without flush.** Every handle of a `Shared` backend, and every clone of a `MemorySink`, now gets the result of its own tasks. A shared sink holds the unflushed tasks of one handle at a time, which changes what happens to a task that was fed but not flushed:
  - Another handle's flush no longer writes it, and a stopping worker of a `MemoryStorage` no longer flushes it. Flush the handle that fed it.
  - A `Shared` handle may keep it in its own buffer. A worker sees it only after that handle flushes, and dropping the handle loses it. One task that feeds two handles must flush the second before it waits for those tasks.
  - `MemorySink::start_send` without a successful `poll_ready` is refused while another clone has unflushed tasks.

  Handles write one after the other. With many producers, one flush for several tasks, as in `send_all` or `push_bulk`, is faster than one flush for each. ([#209](https://github.com/nanfeng-labs/miju/pull/209))
- **A pipe holds up its source.** At most 1,024 of the tasks that a `Pipe` moved now wait in memory. The others stay in the source, so a bounded channel in front of a pipe holds up its senders. `Pipe::max_waiting` changes the limit. Check these cases:
  - **A job must not wait for room in the channel in front of its own pipe**, for example to send follow-up work. When all running jobs wait, the pipe stops for good. Send such tasks to the destination instead. A higher limit also helps, unless others fill the channel.
  - One write to a database holds at most 1,024 tasks. Raise the limit for a pipe that loads many tasks into a slow database.
  - If the destination keeps more than 1,024 scheduled tasks in memory, urgent ones still in the source can wait behind them. A higher limit avoids that. ([#210](https://github.com/nanfeng-labs/miju/pull/210))
- **Producers beside a pipe.** The worker of a `Pipe` and the producers that send through the same pipe now each get the result of their own tasks. Check these cases:
  - A producer that feeds a task and never flushes no longer stops the worker if the write fails. It gets the error the next time it uses its handle, so flush after the last task.
  - Waiting for readiness can return the error of tasks sent before, not only a flush.
  - `start_send` without a successful `poll_ready` can be refused, for example while the sink holds tasks of the source. ([#210](https://github.com/nanfeng-labs/miju/pull/210))
- **Operations of a `Shared` backend take turns.** Operations such as `fetch_by_id`, `update` and `check_status` now go in the order in which they came, and let one that came too late go first. Check these cases:
  - An operation can be pending for up to 4 ms although nobody uses the backend. `now_or_never` can then return `None`, so await the operation instead.
  - Many very short operations at the same time finish less work in all, as each of them gets its turn. ([#216](https://github.com/nanfeng-labs/miju/pull/216))
- **A handle that waits for room flushes the sink.** A handle of a `Shared` backend or a `MemorySink` that gets no room for 100 ms now flushes the sink and asks again. Check these cases:
  - Waiting for readiness can write tasks, and return the error of tasks that the handle sent before. Until now, only a flush or the turn of another handle did.
  - If the sink has no room for a whole batch, or needs longer than 100 ms to get ready, the batch is written in several parts. If a part fails and the producer sends the whole batch again, tasks can be stored twice. ([#217](https://github.com/nanfeng-labs/miju/pull/217))
- **Idempotency keys after a failed send.** When a sink below a `MemorySink` reports an error from `start_send`, keys of tasks whose write definitely failed are released so retries work instead of returning a false `Ok`. With a custom sink that does not report which earlier tasks were affected, or when a layer in between buffers, drops or clones tasks, affected unflushed keys stay in doubt: resending them returns an error until a flush of those tasks fails. ([#218](https://github.com/nanfeng-labs/miju/pull/218))
- **Circuit breaker.** The circuit breaker now opens only after consecutive failures, ignores rejected duplicate task IDs, and pauses workers while open. ([#187](https://github.com/nanfeng-labs/miju/pull/187)) ([#188](https://github.com/nanfeng-labs/miju/pull/188)) ([#189](https://github.com/nanfeng-labs/miju/pull/189))
- **`Monitor`.** The terminator now applies to `run()` and `MonitorContext::shutdown()` in addition to signal-driven shutdowns, and repeated `on_event` calls keep every handler rather than replacing earlier ones. ([#182](https://github.com/nanfeng-labs/miju/pull/182)) ([#191](https://github.com/nanfeng-labs/miju/pull/191))
- **Worker start rejection and destructor panics.** A worker stream whose `start()` was rejected now ends after yielding the error, and destructor panics of futures dropped together in workers and `Monitor` are contained. ([#203](https://github.com/nanfeng-labs/miju/pull/203)) ([#208](https://github.com/nanfeng-labs/miju/pull/208))
- **Shared `Persisted` driver identity.** A shared `Persisted` driver now uses a single worker name across all calls. ([#205](https://github.com/nanfeng-labs/miju/pull/205))
- **`metrics` 0.25.** `miju`'s `prometheus` feature now uses `metrics` 0.25; applications using `metrics-exporter-prometheus` should update to 0.19. ([#163](https://github.com/nanfeng-labs/miju/pull/163))

### Features

- **`miju-workflow`:** add `miju_workflow::broadcast` with per-worker decisions. ([#148](https://github.com/nanfeng-labs/miju/pull/148))
- **`miju-core` / `miju`:** add `SharedCapacity` and `WorkerBuilder::share_capacity` to share worker capacity without holding slots while idle. ([#160](https://github.com/nanfeng-labs/miju/pull/160))

### Fixes

- **Workers and lifecycle:** preserve a stop that races with start, pause or resume; deliver events emitted through any context clone; keep every `Monitor` event handler; apply the `Monitor` terminator to every shutdown; end a worker stream whose start was rejected; cancel running tasks on kill without `task-context`; contain destructor panics of futures dropped together. ([#180](https://github.com/nanfeng-labs/miju/pull/180)) ([#182](https://github.com/nanfeng-labs/miju/pull/182)) ([#191](https://github.com/nanfeng-labs/miju/pull/191)) ([#197](https://github.com/nanfeng-labs/miju/pull/197)) ([#203](https://github.com/nanfeng-labs/miju/pull/203)) ([#204](https://github.com/nanfeng-labs/miju/pull/204)) ([#208](https://github.com/nanfeng-labs/miju/pull/208))
- **Circuit breaker and backoff:** use the maximum delay when a backoff overflows; open the circuit only after consecutive failures; pause workers that use a circuit breaker; ignore rejected duplicates in the circuit breaker. ([#186](https://github.com/nanfeng-labs/miju/pull/186)) ([#187](https://github.com/nanfeng-labs/miju/pull/187)) ([#188](https://github.com/nanfeng-labs/miju/pull/188)) ([#189](https://github.com/nanfeng-labs/miju/pull/189))
- **Shared backends, pipes and sinks:** leave `CustomBackend`'s sink to producers on worker shutdown; flush a pipe's own sends before closing its destination; end every `Shared` handle when its backend ends; run tasks while a pipe source is always ready; accept a send after `Shared` reported capacity; do not lose a wakeup between `Shared` handles; give each handle of a shared sink its own write result; limit the tasks a pipe moves and keep its results apart; keep a busy task from starving others on a `Shared` backend; let operations of a `Shared` backend take turns; flush a full sink when a handle waits for room; track per-task send ids so failed sends release only lost keys. ([#161](https://github.com/nanfeng-labs/miju/pull/161)) ([#167](https://github.com/nanfeng-labs/miju/pull/167)) ([#181](https://github.com/nanfeng-labs/miju/pull/181)) ([#190](https://github.com/nanfeng-labs/miju/pull/190)) ([#193](https://github.com/nanfeng-labs/miju/pull/193)) ([#194](https://github.com/nanfeng-labs/miju/pull/194)) ([#209](https://github.com/nanfeng-labs/miju/pull/209)) ([#210](https://github.com/nanfeng-labs/miju/pull/210)) ([#211](https://github.com/nanfeng-labs/miju/pull/211)) ([#216](https://github.com/nanfeng-labs/miju/pull/216)) ([#217](https://github.com/nanfeng-labs/miju/pull/217)) ([#218](https://github.com/nanfeng-labs/miju/pull/218))
- **Poll strategies and persistence:** keep draining persisted events after dispatch ends on an error; keep stream and future poll strategies waking after each event; park an idle `Persisted` worker after an empty asynchronous fetch; fetch again when a notification arrives during a fetch; cap the event channel of a persistence layer; let the next worker register after an early close; use one worker name for all calls of a `Persisted` driver; drive every strategy of a combined poll strategy; wake every clone of a combined poll strategy. ([#170](https://github.com/nanfeng-labs/miju/pull/170)) ([#171](https://github.com/nanfeng-labs/miju/pull/171)) ([#172](https://github.com/nanfeng-labs/miju/pull/172)) ([#179](https://github.com/nanfeng-labs/miju/pull/179)) ([#195](https://github.com/nanfeng-labs/miju/pull/195)) ([#196](https://github.com/nanfeng-labs/miju/pull/196)) ([#205](https://github.com/nanfeng-labs/miju/pull/205)) ([#206](https://github.com/nanfeng-labs/miju/pull/206)) ([#207](https://github.com/nanfeng-labs/miju/pull/207))
- **File storage:** report each handle's own staged changes; wait for clones in worker reads and acknowledgements; remember null results after reopening a file; report the attempt count of stored results; keep a task's own queue in shared stores. ([#159](https://github.com/nanfeng-labs/miju/pull/159)) ([#168](https://github.com/nanfeng-labs/miju/pull/168)) ([#198](https://github.com/nanfeng-labs/miju/pull/198)) ([#199](https://github.com/nanfeng-labs/miju/pull/199)) ([#200](https://github.com/nanfeng-labs/miju/pull/200))
- **Workflows:** record a fan-out node's task for every branch it starts; keep `filter_map` values that serialize to null; run each graph join once, after its dependencies; report delays that are too long to schedule. ([#169](https://github.com/nanfeng-labs/miju/pull/169)) ([#183](https://github.com/nanfeng-labs/miju/pull/183)) ([#184](https://github.com/nanfeng-labs/miju/pull/184)) ([#201](https://github.com/nanfeng-labs/miju/pull/201))
- **Middleware and Sentry:** contain panics raised while dropping a panic payload; report a finished task to the hub it started on. ([#192](https://github.com/nanfeng-labs/miju/pull/192)) ([#202](https://github.com/nanfeng-labs/miju/pull/202))

### Dependencies and maintenance

- **Security and yank fixes:** update `url` to 2.5.9 for RUSTSEC-2026-0592; update `serde_json` to 1.0.157 for RUSTSEC-2026-0649 and RUSTSEC-2026-0650; replace yanked `serde` 1.0.229 with 1.0.230; bump `metrics` to 0.25.1 and `metrics-exporter-prometheus` to 0.19.0. ([#157](https://github.com/nanfeng-labs/miju/pull/157)) ([#163](https://github.com/nanfeng-labs/miju/pull/163)) ([#164](https://github.com/nanfeng-labs/miju/pull/164)) ([#165](https://github.com/nanfeng-labs/miju/pull/165))
- **Dependency updates:** bump `uuid` (1.29.0 → 1.30.0), `sentry-tower`, `sentry`, `sentry-tracing` (0.49.5 → 0.49.6), `email_address` (0.2.9 → 0.3.1), `rand` (0.10.3 → 0.10.5), `pin-project` (1.1.13 → 1.2.0), `pin-project-lite` (0.2.19), `tracing-subscriber` (0.3.23 → 0.3.24), `tracing-core` (0.1.36 → 0.1.37), `tracing` (0.1.44 → 0.1.45), `tokio` (1.54.1 → 1.55.0), and `thiserror` (2.0.21 → 2.0.24). ([#147](https://github.com/nanfeng-labs/miju/pull/147)) ([#149](https://github.com/nanfeng-labs/miju/pull/149)) ([#150](https://github.com/nanfeng-labs/miju/pull/150)) ([#151](https://github.com/nanfeng-labs/miju/pull/151)) ([#152](https://github.com/nanfeng-labs/miju/pull/152)) ([#153](https://github.com/nanfeng-labs/miju/pull/153)) ([#154](https://github.com/nanfeng-labs/miju/pull/154)) ([#155](https://github.com/nanfeng-labs/miju/pull/155)) ([#158](https://github.com/nanfeng-labs/miju/pull/158)) ([#166](https://github.com/nanfeng-labs/miju/pull/166)) ([#173](https://github.com/nanfeng-labs/miju/pull/173)) ([#174](https://github.com/nanfeng-labs/miju/pull/174)) ([#175](https://github.com/nanfeng-labs/miju/pull/175)) ([#176](https://github.com/nanfeng-labs/miju/pull/176)) ([#177](https://github.com/nanfeng-labs/miju/pull/177)) ([#212](https://github.com/nanfeng-labs/miju/pull/212)) ([#213](https://github.com/nanfeng-labs/miju/pull/213)) ([#214](https://github.com/nanfeng-labs/miju/pull/214)) ([#215](https://github.com/nanfeng-labs/miju/pull/215))
- **CI and tests:** handle Dependabot updates in PR checks; pin test futures on the stack for Clippy 1.101. ([#178](https://github.com/nanfeng-labs/miju/pull/178)) ([#185](https://github.com/nanfeng-labs/miju/pull/185))

## [0.3.0](https://github.com/nanfeng-labs/miju/releases/tag/v0.3.0)

- bump: to v0.3.0 ([#146](https://github.com/nanfeng-labs/miju/pull/146))

### Upgrading to v0.3.0

This release changes stored data formats and several error and readiness contracts. Check the following before upgrading.

#### Stored formats that older versions cannot read

- **Workflow metadata.** Graph dependencies and root IDs, filter collectors and repeater predecessors now store task IDs as tagged JSON with an encoding marker, so ID variants and commas round-trip. New readers still read marker-free legacy metadata, with its existing ambiguity. Older `miju-workflow` versions cannot read the new metadata. Drain or separate queues before mixing versions, and do not roll back across this boundary. ([#110](https://github.com/nanfeng-labs/miju/pull/110))
- **CSV file storage task IDs.** New and empty CSV files store task IDs in a `task_id_v1` column that preserves integer, string and typed variants. Older versions accept such files, ignore the column and assign random IDs, and a write from an older version drops it. Upgrade every reader and writer of a file before any of them creates a new-format file. Existing files keep their legacy format and limits; they are not migrated. ([#143](https://github.com/nanfeng-labs/miju/pull/143))

#### Error and behaviour changes

- **Task registration.** A duplicate or missing task ID now returns a typed `TaskLifecycleError` before the handler runs instead of panicking, and a rejected duplicate is not acknowledged or persisted. `LifecycleService`'s associated `Future` type is now an `Either`. ([#113](https://github.com/nanfeng-labs/miju/pull/113))
- **`FileStorage::wait_for`.** Transient lock contention no longer yields `WouldBlockLock`; the query waits and retries. A poisoned lock yields the new `FileStorageError::PoisonedLock` once and ends the query. Other operations keep their lock classification. ([#142](https://github.com/nanfeng-labs/miju/pull/142))
- **`MemorySink` readiness.** A successful `poll_ready` reserves the next send for that handle across its clones until it sends, flushes, closes or drops. Code that polls one clone ready and then sends through another must release the first handle first. ([#135](https://github.com/nanfeng-labs/miju/pull/135))
- **TaskPersist.** A task without an ID now fails with `MissingTaskId` instead of panicking. ([#132](https://github.com/nanfeng-labs/miju/pull/132))
- **Extraction.** Missing task extraction data returns an error instead of panicking. ([#108](https://github.com/nanfeng-labs/miju/pull/108))
- **Memory queues.** A worker's close flushes instead of closing the shared sender, so pushes after the only worker stops succeed and stay queued instead of failing. ([#118](https://github.com/nanfeng-labs/miju/pull/118))
- **Shared backends.** Closing one handle no longer ends the backend or signals end of input to workers; stop workers explicitly. Building middleware waits for the backend lock instead of panicking under contention. ([#120](https://github.com/nanfeng-labs/miju/pull/120)) ([#124](https://github.com/nanfeng-labs/miju/pull/124))
- **Memory idempotency keys.** Keys of failed sends are released, so a retry can reuse them. A sink that stores a task and still reports an error stores the retry again unless it deduplicates. ([#122](https://github.com/nanfeng-labs/miju/pull/122))
- **File storage locks and reopening.** Under contention, `flush` and pushes may wait briefly for a clone's write instead of returning `WouldBlockLock`. Reopening a file resumes only unfinished tasks; records with a stored result, successful or failed, are not delivered again. ([#123](https://github.com/nanfeng-labs/miju/pull/123)) ([#126](https://github.com/nanfeng-labs/miju/pull/126))
- **`prometheus` feature.** It no longer pulls in `metrics-exporter-prometheus`; applications that use the exporter declare it themselves, as the module docs already describe. ([#136](https://github.com/nanfeng-labs/miju/pull/136))

### Features

- `miju` gains a `sleep` feature that forwards to `miju-core/sleep`, enabling shutdown timeouts, interval and backoff polling, and persistence through the facade. It is included in `full`. ([#127](https://github.com/nanfeng-labs/miju/pull/127))

### Fixes

- **Workers and lifecycle:** keep worker errors during forced shutdown, make `stop` and `kill` repeatable, notify every shutdown waiter and worker, finalize worker state after execution teardown, and track running tasks by `TaskId` rather than its text. ([#107](https://github.com/nanfeng-labs/miju/pull/107)) ([#114](https://github.com/nanfeng-labs/miju/pull/114)) ([#115](https://github.com/nanfeng-labs/miju/pull/115)) ([#116](https://github.com/nanfeng-labs/miju/pull/116)) ([#130](https://github.com/nanfeng-labs/miju/pull/130))
- **Circuit breaker:** keep readiness until dispatch, and run calls admitted before the circuit opened. ([#111](https://github.com/nanfeng-labs/miju/pull/111)) ([#129](https://github.com/nanfeng-labs/miju/pull/129))
- **Shared backends:** relay backend notifications to every handle, keep shared backends open when one handle closes, wait for the shared lock when building middleware, wake handles after management operations, and keep one waiter per polling operation. ([#112](https://github.com/nanfeng-labs/miju/pull/112)) ([#120](https://github.com/nanfeng-labs/miju/pull/120)) ([#124](https://github.com/nanfeng-labs/miju/pull/124)) ([#131](https://github.com/nanfeng-labs/miju/pull/131)) ([#134](https://github.com/nanfeng-labs/miju/pull/134))
- **Memory backend:** keep queues open after worker shutdown, return errors for repeated failed sends and release their idempotency keys. ([#118](https://github.com/nanfeng-labs/miju/pull/118)) ([#119](https://github.com/nanfeng-labs/miju/pull/119)) ([#122](https://github.com/nanfeng-labs/miju/pull/122))
- **Persistence:** maintain persistence while buffered tasks drain. ([#117](https://github.com/nanfeng-labs/miju/pull/117))
- **Adapters:** remember exhausted adapter inputs. ([#109](https://github.com/nanfeng-labs/miju/pull/109))
- **File storage:** return errors for repeated shared-store send failures, wait for clone locks when flushing, and skip finished records when delivering tasks. ([#121](https://github.com/nanfeng-labs/miju/pull/121)) ([#123](https://github.com/nanfeng-labs/miju/pull/123)) ([#126](https://github.com/nanfeng-labs/miju/pull/126))
- **Workflows:** run graph joins in the deepest predecessor's task. ([#125](https://github.com/nanfeng-labs/miju/pull/125))

### Documentation

- Explain how an idle `Persisted` driver fetches again. ([#128](https://github.com/nanfeng-labs/miju/pull/128))
- Align the graph context and catch-panic guides with current behaviour. ([#137](https://github.com/nanfeng-labs/miju/pull/137))
- Document `CustomBackend` fetcher, `Interleave` and `WakeOnPush` contracts, and executor ownership with `parallelize`, `timeout` and `retry`. ([#140](https://github.com/nanfeng-labs/miju/pull/140)) ([#141](https://github.com/nanfeng-labs/miju/pull/141))
- Document `Filter` page 0, acknowledgement error precedence and MsgPack trailing bytes. ([#144](https://github.com/nanfeng-labs/miju/pull/144))

### CI and tooling

- Append full changelog links to releases, check each feature and the declared rust-version (1.85, and 1.89 for typed IDs and Sentry), and limit the crates.io token to the publish steps. ([#133](https://github.com/nanfeng-labs/miju/pull/133)) ([#138](https://github.com/nanfeng-labs/miju/pull/138)) ([#139](https://github.com/nanfeng-labs/miju/pull/139))
- Stay warning-free on Rust 1.100. ([#136](https://github.com/nanfeng-labs/miju/pull/136)) ([#145](https://github.com/nanfeng-labs/miju/pull/145))

### Dependencies

- Update the workspace lockfile to sentry, sentry-tower and sentry-tracing 0.49.5. ([#104](https://github.com/nanfeng-labs/miju/pull/104)) ([#105](https://github.com/nanfeng-labs/miju/pull/105)) ([#106](https://github.com/nanfeng-labs/miju/pull/106))

#### PR breakdown

- fix: clear the remaining docsrs and rustdoc warnings ([#145](https://github.com/nanfeng-labs/miju/pull/145))
- docs: document Filter page 0, ack error precedence and MsgPack trailing bytes ([#144](https://github.com/nanfeng-labs/miju/pull/144))
- fix(file-storage): keep CSV task ID variants across reopening ([#143](https://github.com/nanfeng-labs/miju/pull/143))
- fix(file-storage): wait through lock contention in wait\_for ([#142](https://github.com/nanfeng-labs/miju/pull/142))
- docs: explain executor ownership with parallelize, timeout and retry ([#141](https://github.com/nanfeng-labs/miju/pull/141))
- docs(core): document backend wrapper and custom fetcher contracts ([#140](https://github.com/nanfeng-labs/miju/pull/140))
- ci: limit the registry token to publish steps ([#139](https://github.com/nanfeng-labs/miju/pull/139))
- ci: check each feature and the declared rust-version ([#138](https://github.com/nanfeng-labs/miju/pull/138))
- docs: align graph context and catch-panic guides ([#137](https://github.com/nanfeng-labs/miju/pull/137))
- fix(core): reserve memory sink readiness across clones ([#135](https://github.com/nanfeng-labs/miju/pull/135))
- fix(core): keep shared waiters per polling operation ([#134](https://github.com/nanfeng-labs/miju/pull/134))
- fix(core): return typed errors for missing persistence task IDs ([#132](https://github.com/nanfeng-labs/miju/pull/132))
- fix: keep the workspace warning-free on Rust 1.100 ([#136](https://github.com/nanfeng-labs/miju/pull/136))
- ci: append full changelog links to releases ([#133](https://github.com/nanfeng-labs/miju/pull/133))
- fix(core): wake shared handles after management operations ([#131](https://github.com/nanfeng-labs/miju/pull/131))
- fix(core): track running tasks by ID instead of ID text ([#130](https://github.com/nanfeng-labs/miju/pull/130))
- fix(core): run calls admitted before the circuit opened ([#129](https://github.com/nanfeng-labs/miju/pull/129))
- fix(core)!: return atomic task registration errors ([#113](https://github.com/nanfeng-labs/miju/pull/113))
- fix(workflow)!: preserve task ID identity in metadata ([#110](https://github.com/nanfeng-labs/miju/pull/110))
- fix(core): maintain persistence while buffered tasks drain ([#117](https://github.com/nanfeng-labs/miju/pull/117))
- fix(core): finalize worker state after execution teardown ([#116](https://github.com/nanfeng-labs/miju/pull/116))
- fix(core): notify every shutdown waiter and worker ([#115](https://github.com/nanfeng-labs/miju/pull/115))
- fix(core): make worker stop and kill repeatable ([#114](https://github.com/nanfeng-labs/miju/pull/114))
- fix(core): relay backend notifications to shared handles ([#112](https://github.com/nanfeng-labs/miju/pull/112))
- fix(core): preserve circuit readiness until dispatch ([#111](https://github.com/nanfeng-labs/miju/pull/111))
- fix(core): remember exhausted adapter inputs ([#109](https://github.com/nanfeng-labs/miju/pull/109))
- fix(core): return errors for missing task extraction data ([#108](https://github.com/nanfeng-labs/miju/pull/108))
- fix(core): retain worker errors during forced shutdown ([#107](https://github.com/nanfeng-labs/miju/pull/107))
- docs(core): explain how an idle Persisted driver fetches again ([#128](https://github.com/nanfeng-labs/miju/pull/128))
- feat(miju): expose the core sleep feature ([#127](https://github.com/nanfeng-labs/miju/pull/127))
- fix(file-storage): skip finished records when delivering tasks ([#126](https://github.com/nanfeng-labs/miju/pull/126))
- fix(workflow): run joins in the deepest predecessor's task ([#125](https://github.com/nanfeng-labs/miju/pull/125))
- fix(core): wait for the shared backend lock when building middleware ([#124](https://github.com/nanfeng-labs/miju/pull/124))
- fix(file-storage): wait for clone locks when flushing ([#123](https://github.com/nanfeng-labs/miju/pull/123))
- fix(core): release idempotency keys of failed memory sends ([#122](https://github.com/nanfeng-labs/miju/pull/122))
- fix(file-storage): return errors for repeated shared store send failures ([#121](https://github.com/nanfeng-labs/miju/pull/121))
- fix(core): keep shared backends open when one handle closes ([#120](https://github.com/nanfeng-labs/miju/pull/120))
- fix(core): return errors for repeated failed memory sends ([#119](https://github.com/nanfeng-labs/miju/pull/119))
- fix(core): keep memory queues open after worker shutdown ([#118](https://github.com/nanfeng-labs/miju/pull/118))
- deps(deps): bump sentry-tracing from 0.49.3 to 0.49.5 ([#106](https://github.com/nanfeng-labs/miju/pull/106))
- deps(deps): bump sentry-tower from 0.49.3 to 0.49.5 ([#105](https://github.com/nanfeng-labs/miju/pull/105))
- deps(deps): bump sentry from 0.49.3 to 0.49.5 ([#104](https://github.com/nanfeng-labs/miju/pull/104))

## [0.2.1](https://github.com/nanfeng-labs/miju/releases/tag/v0.2.1)

- bump: to v0.2.1 ([#103](https://github.com/nanfeng-labs/miju/pull/103))

### Fixes

- Preserve observed shutdown signal errors when workers finish before the shutdown timeout, and report them ahead of worker errors. ([#100](https://github.com/nanfeng-labs/miju/pull/100))
- Yield between monitored worker restarts so other tasks, workers, and shutdown signals can make progress during immediate failures. ([#102](https://github.com/nanfeng-labs/miju/pull/102))

### Upgrading to v0.2.1

`Monitor::run_with_signal` can now return `ShutdownSignal` on paths that previously returned success or a worker error after the signal had failed. Graceful shutdown still waits for workers or the configured terminator. Worker restarts yield execution without adding a timed backoff; `should_restart` continues to control the restart budget.

### Dependencies

- Update the workspace lockfile to sentry-core and sentry-types 0.49.5. ([#97](https://github.com/nanfeng-labs/miju/pull/97))
- Update the workspace lockfile to uuid 1.29.0. ([#98](https://github.com/nanfeng-labs/miju/pull/98))

## [0.2.0](https://github.com/nanfeng-labs/miju/releases/tag/v0.2.0)

- bump: to v0.2.0 ([#96](https://github.com/nanfeng-labs/miju/pull/96))

### Upgrading to v0.2.0

When upgrading from 0.1.x, check code that uses tuple inputs in graph workflows.

#### Workflow codecs

For tuples with two to twelve elements, `GraphCodec::encode` and `decode` now use `GraphFlowError` as their associated error type. ([#91](https://github.com/nanfeng-labs/miju/pull/91))

- Update error annotations and handling that expect the underlying codec error type.
- Ensure custom codec errors implement `Into<BoxDynError>`.
- Follow the error source chain when downcasting to an underlying codec error.

One-element tuples retain their existing error type. Invalid tuple input counts return `GraphFlowError::InputCountMismatch` before individual elements are decoded or the node handler is called.

#### PR breakdown

- fix(file-storage): avoid shared receiver panics during writes ([#94](https://github.com/nanfeng-labs/miju/pull/94))
- docs: fix README links and improve reading flow ([#93](https://github.com/nanfeng-labs/miju/pull/93))
- fix(core): return errors on memory sink lock contention ([#92](https://github.com/nanfeng-labs/miju/pull/92))
- fix(workflow)!: return errors for invalid tuple input counts ([#91](https://github.com/nanfeng-labs/miju/pull/91))
- fix(core): renew exhausted circuit probe budgets after cooldown ([#90](https://github.com/nanfeng-labs/miju/pull/90))
- fix(core): keep backoff polling wakeups active ([#89](https://github.com/nanfeng-labs/miju/pull/89))
- docs: add bilingual architecture guides ([#88](https://github.com/nanfeng-labs/miju/pull/88))
- fix(workflow): reject unregistered sequential steps ([#87](https://github.com/nanfeng-labs/miju/pull/87))
- fix(workflow): escape DOT node labels ([#86](https://github.com/nanfeng-labs/miju/pull/86))
- fix(workflow): propagate filter collector errors ([#85](https://github.com/nanfeng-labs/miju/pull/85))
- fix(core): preserve selected monitor termination errors ([#84](https://github.com/nanfeng-labs/miju/pull/84))
- fix(sentry): finish transactions when task futures are dropped ([#83](https://github.com/nanfeng-labs/miju/pull/83))
- fix(workflow): reject overflowing graph progress ([#82](https://github.com/nanfeng-labs/miju/pull/82))
- fix(retry): bound failures before task execution ([#81](https://github.com/nanfeng-labs/miju/pull/81))
- fix(core): finish retry readiness during shutdown ([#80](https://github.com/nanfeng-labs/miju/pull/80))
- fix(file-storage): preserve CSV completion results ([#79](https://github.com/nanfeng-labs/miju/pull/79))
- fix(core): preserve shared persistence event channels ([#78](https://github.com/nanfeng-labs/miju/pull/78))
- fix(core): finalize interrupted task executions ([#77](https://github.com/nanfeng-labs/miju/pull/77))
- fix(core): share worker names across restarts ([#76](https://github.com/nanfeng-labs/miju/pull/76))
- fix(workflow): reject invalid graph continuation indices ([#75](https://github.com/nanfeng-labs/miju/pull/75))
- fix(workflow): complete empty folds with their accumulator ([#74](https://github.com/nanfeng-labs/miju/pull/74))
- fix(core): preserve the full pagination offset range ([#73](https://github.com/nanfeng-labs/miju/pull/73))
- fix(core): accept single-extractor handler validation ([#72](https://github.com/nanfeng-labs/miju/pull/72))
- fix(workflow): preserve predecessor IDs in fan-out joins ([#71](https://github.com/nanfeng-labs/miju/pull/71))
- fix(workflow): preserve predecessor IDs for single-edge joins ([#70](https://github.com/nanfeng-labs/miju/pull/70))
- fix(file-storage): preserve CSV metadata keys on reopen ([#69](https://github.com/nanfeng-labs/miju/pull/69))
- fix(file-storage): preserve application line metadata ([#68](https://github.com/nanfeng-labs/miju/pull/68))

### Breaking Changes

- workflow: Tuple `GraphCodec` implementations with two to twelve elements now return `GraphFlowError` and require codec errors convertible to `BoxDynError`. ([#91](https://github.com/nanfeng-labs/miju/pull/91))

## [0.1.1](https://github.com/nanfeng-labs/miju/releases/tag/v0.1.1)

- bump: to v0.1.1 ([#67](https://github.com/nanfeng-labs/miju/pull/67))

### Fixes

- **Backends**: Restore wakeups under contention, keep empty deque consumers waiting, drain accepted tasks before flush and close, respect pipe readiness, and serialize in-memory idempotency checks.
- **Task lifecycle**: Wake execution waiters and canceled tasks, scope cancellation to each execution, release task registrations after handler panics, and finish worker shutdown after source exhaustion.
- **Middleware and scheduling**: Honor circuit breaker thresholds and recovery timers, stop retries for boxed abort errors, preserve readiness errors, and reject overflowing scheduling units.
- **Workflow execution**: Honor step and graph-node readiness, start graphs at their entry node, finish terminal delays, reuse fold accumulators, and validate step indices, repeat counters, and graph flags.
- **Workflow results**: Preserve notifications and fan-out task IDs, finish waits with duplicate IDs, release canceled waiters, and report decoding and serialization errors.
- **Storage and observability**: Preserve completion queries under contention, report failed or undecodable file-storage results accurately, and retain Sentry error chains and full attempt counts.

## [0.1.0](https://github.com/nanfeng-labs/miju/releases/tag/v0.1.0)

- bump: to v0.1.0 ([#18](https://github.com/nanfeng-labs/miju/pull/18))

### Initial release

- **Tasks**: Typed async handlers, worker lifecycle management, and monitor coordination.
- **Middleware**: Retries, timeouts, concurrency and rate limits, and panic handling.
- **Workflows**: Sequential steps and dependency graph execution.
- **Data and storage**: JSON, MessagePack, and Bincode codecs, with JSON and CSV file backends.
- **Observability**: Tracing, Prometheus, OpenTelemetry, and Sentry integrations.

---

> This **CHANGELOG** is a distilled view of the many commits shown in the log. If you need more granular details (e.g., every single merge or patch commit), you can expand each section to list additional commits or consult the full Git history.
