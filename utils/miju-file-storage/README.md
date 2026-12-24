<p align="center">
  <img src="https://raw.githubusercontent.com/nanfeng-labs/miju/main/assets/miju-file-storage-header.svg" alt="miju-file-storage" width="480" />
</p>

<h1 align="center">miju-file-storage</h1>

<p align="center">
  <a href="https://github.com/nanfeng-labs/miju/blob/main/utils/miju-file-storage/README.zh-CN.md">简体中文</a>
</p>

File-backed task storage implementing the backend contracts in `miju-core`.

`JsonStorage<Args>` stores JSON records, while `CsvStorage<Args>` uses a flattened
CSV representation. Both use the JSON codec for task arguments.

## Usage

```rust,no_run
use miju_core::{backend::TaskSink, worker::builder::WorkerBuilder};
use miju_file_storage::JsonStorage;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut storage = JsonStorage::<u32>::new_temp()?;
    storage.push(42).await?;
    let worker = WorkerBuilder::new("file-worker")
        .backend(storage)
        .build(|value: u32| async move { value + 1 });
    worker.run().await?;
    Ok(())
}
```

Workers remain active while waiting for more tasks. Use the worker context or a
controller to stop them when appropriate.

## Storage and Completion

`FileStorage<Args, A>` accepts a record `Adapter`. `JsonAdapter` and `CsvAdapter`
provide the built-in formats. Tasks can be pushed through `TaskSink`; the backend
adds a line identifier to execution metadata and acknowledgement stores the
handler result. `WaitForCompletion` exposes result polling and status queries.

### Task execution and result visibility

This diagram describes a directly configured `FileStorage` backend. Task arguments
use the JSON codec; the record adapter determines the outer JSON or CSV file format.

```mermaid
flowchart LR
    submit["TaskSink submission<br/>Task arguments encoded as JSON"] --> state["Shared in-memory entries<br/>Task data · stored results"]
    state -->|Read using each handle's cursor| worker["Worker service pipeline<br/>Decode arguments → handler"]
    worker -->|Outcome and execution context| ack["AcknowledgeLayer<br/>Configured by the backend<br/>Encode result as JSON<br/>update by internal line ID"]
    ack -->|Update result| state
    state -.->|Query in-memory records by TaskId| query["WaitForCompletion<br/>wait_for: poll for results<br/>check_status: query status"]
    state -->|Stage append or result rewrite| pending["Shared pending changes<br/>Default Instant policy triggers flush"]
    pending -->|File operation succeeds| file[("JSON / CSV file")]
    classDef source fill:#eff6ff,stroke:#3b82f6,color:#172554
    classDef action fill:#ecfdf5,stroke:#10b981,color:#064e3b
    classDef support fill:#f5f3ff,stroke:#8b5cf6,color:#2e1065
    class submit,state,file source
    class worker,ack,pending action
    class query support
```

Clones share `entries`, `pending`, and the active file handle, but each handle
has its own read cursor and its own staged changes, described under file
flushing below. They do not claim tasks exclusively. The backend's
acknowledgement layer converts the handler outcome to JSON, representing errors
as strings, and stores it like `set_result` using the internal line identifier.

`WaitForCompletion` reads shared in-memory records rather than reopening the file:

- `wait_for` polls at 100 ms intervals and can keep waiting for an unknown ID.
  While a clone holds the records' lock, it keeps waiting and retries on the
  next interval instead of yielding `WouldBlockLock`. If a panic poisoned that
  lock, it yields `PoisonedLock` once and ends. A stored result that cannot be
  decoded as the requested type yields a `Json` error for that record, and the
  query continues with the other IDs.
- `check_status` omits unknown IDs, reports records without results as `Pending`,
  and classifies stored successful or failed results as `Done` or `Failed`.
  These states do not track the worker's live `Running` state.
- Both report the attempt count that the worker's acknowledgement stored with the
  result. It is 0 for a pending task, for a result attached with `set_result`
  alone or stored by an older version, and after reopening a CSV file without a
  `result_v1` column.

Memory updates precede flushing. A result can remain visible even if its file
write fails, so finding a result does not establish successful file persistence.

### Opening and reopening files

`new` and `try_new` load existing records and results without truncating the
file. Invalid records return an error without changing its contents. Each new
instance starts reading at the first record. Workers skip records that already
have a result, successful or failed, so reopening a file resumes only unfinished
tasks.
`new_temp` retains the temporary file's restrictive permissions and removes it
when the last storage clone is dropped.

### CSV result format and compatibility

New CSV files store each result in a fixed `result_v1` column: hexadecimal UTF-8
JSON containing an empty array for a pending task, or an array with the stored
result followed by its attempt count if that is known. This preserves result
types and keeps successful, failed and pending records distinct across rewrites
and reopening. Invalid encoded cells return an error. Older versions of this
crate cannot read these result cells. Version 0.3.0 reads cells without an
attempt count, but fails to open a file that has one and leaves the file
unchanged. Upgrade every reader and writer of a file before a worker of a newer
version stores results in it.
Existing CSV files without this column retain their legacy read/write format;
they are not upgraded, and their known result-recovery limitations remain.

### CSV task ID format and compatibility

New CSV files, including empty files, store task IDs in a `task_id_v1` column:
hexadecimal UTF-8 JSON that records whether the ID is an integer, a string or a
typed ID. An integer ID `42` and a string ID `"42"` therefore stay distinct after
reopening, and string IDs are never parsed as another type. Reading a typed ID
requires the matching miju-core feature (`uuid` or `ulid`). An unknown
`task_id_v*` column, mixed or duplicate ID columns, or a missing or malformed
cell returns an `InvalidData` adapter error without rewriting the file. The ID
and result columns are versioned independently.

Files with a legacy `task_id` column, including header-only files, keep that
format when tasks are appended or results rewritten. Their existing limits
remain: IDs are restored from text, so an integer and a string with the same
text collide, and an empty or missing ID becomes a new random ID on each load.
Records whose ID variant was already lost cannot be recovered automatically.

Older versions of this crate cannot safely use new files. They accept the file,
ignore `task_id_v1` and assign random IDs, and a write from an older version
drops the column. Upgrade every reader and writer of a file before any of them
creates a new-format file, and do not roll back by pointing an older version at
such a file.

### File flushing and retries

```mermaid
flowchart LR
    pending["Pending changes<br/>Append / RewriteLine"] --> flush["flush()<br/>Acquire shared-state and file locks"]
    flush -->|Appends only| append["Append records<br/>Record the initial write offset<br/>Retry at the original offset"]
    flush -->|Includes a result rewrite| rewrite["Rewrite the full snapshot<br/>Temporary file in the same directory<br/>preserve permissions<br/>Replace the target file<br/>Update the shared file handle"]
    append -->|Success| done["Write or replacement succeeds<br/>Clear pending · return Ok"]
    rewrite -->|Success| done
    append -.->|Failure| retry["Return error · keep pending<br/>In-memory changes are not rolled back<br/>Resolve the error and retry flush"]
    rewrite -.->|Failure| retry
    retry -.->|Keep storage alive and retry| flush
    classDef source fill:#eff6ff,stroke:#3b82f6,color:#172554
    classDef action fill:#ecfdf5,stroke:#10b981,color:#064e3b
    classDef support fill:#f5f3ff,stroke:#8b5cf6,color:#2e1065
    class pending,done source
    class flush,append,rewrite action
    class retry support
```

With appends only, the writer records the initial offset and retries at that
offset. If any result rewrite is pending, flushing writes the complete snapshot
to a securely created temporary file in the same directory, preserves permissions, replaces the
target, and updates the shared file handle.

Each handle, clones included, stages its own changes, and its `flush`, sink
flush and sink close report the outcome of those changes only. A flush with
nothing of its own staged returns `Ok` without reporting other handles' writes.
Because the file is one ordered record, writing a handle's changes can also
write changes that other handles staged: appends reach the file in the order
they were staged, and a rewrite writes the whole snapshot. Those changes then
count as written, and their handles' next flush returns `Ok`. Every flush also
writes changes left by dropped clones, after its own, and discards their
outcome. A task submitted with the idempotency key of a task that is still
staged is not staged again: the submitting handle's flush writes that staged
task and reports its outcome, so `Ok` means a record with the key is in the
file.

A worker's shutdown does not flush. Its acknowledgement handle writes each
result when it stores it, whatever the sync policy, and reports a failed write
to the acknowledgement.

Only a successful write removes changes from `pending`. Failure retains them
for their handle's next flush and does not roll back in-memory updates; it also
does not guarantee that the file was left unchanged. Keep the storage alive,
resolve the error, and retry `flush` on the handle that staged the change.
File operations are synchronous. Flushing does not sync the file or directory
to durable media, and dropping the last handle does not flush pending changes.

Appending a task wakes waiting readers.

### Shared JSON storage

`SharedJsonStore` creates typed `MemoryStorage` handles backed by one temporary
JSON store. It separates streams by task type metadata. These handles use the
memory backend's execution contract; they do not provide the file backend's
completion acknowledgement middleware.

## Current Limitations

This backend is intended for development, testing, and low-volume workloads.
File operations are synchronous, including those invoked through async traits.

- Use a private, trusted storage directory. External changes to the file or its
  directory are not coordinated with the in-memory state.
- New instances use immediate flushing. `SyncPolicy` also describes periodic
  and manual policies, but the public API currently has no policy setter.
- Clones have independent read cursors and do not implement exclusive task
  claiming. Independently opening the same path does not share in-memory state
  or file-handle replacement; use one storage and its clones per file.
- Concurrent operations on clones can return `WouldBlockLock`. A push or
  `set_result` returns it before staging its change, so retrying it is safe.
  Flushing, a worker reading its next task and a worker's acknowledgement wait
  for clones instead: the wait blocks the polling thread and has no fixed time
  limit. An I/O failure can occur after a mutation is staged in memory; retry
  `flush` on the same handle to persist it.
- Flushing does not sync the file or directory to durable media. Cross-process
  coordination, crash or power-loss recovery, and exactly-once execution are
  not provided. Dropping the last handle does not flush pending changes.
- The CSV adapter splits on commas without quoting or escaping. Its flattened
  arguments and metadata do not preserve all JSON types, keys, or changing schemas.
  Prefer JSON for structured data. CSV is not a general-purpose interchange
  format in this implementation.
- Some completion and shared-store error paths can panic or terminate a stream.
  Inputs and stored result types must match the expected task types.

These limitations are retained in this implementation and require separate
changes before use as a durable production queue.
