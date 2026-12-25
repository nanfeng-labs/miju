<p align="center">
  <img src="https://raw.githubusercontent.com/nanfeng-labs/miju/main/assets/miju-file-storage-header.svg" alt="miju-file-storage" width="480" />
</p>

<h1 align="center">miju-file-storage</h1>

<p align="center">
  <a href="https://github.com/nanfeng-labs/miju/blob/main/utils/miju-file-storage/README.md">English</a>
</p>

基于文件的任务存储，实现 `miju-core` 的后端契约。

`JsonStorage<Args>` 存储 JSON 记录，`CsvStorage<Args>` 则使用扁平化的 CSV 表示。
两者均使用 JSON 编解码器处理任务参数。

## 使用方式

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

Worker 在等待更多任务时会保持运行。请在适当时机通过 worker 上下文或控制器停止它们。

## 存储与完成确认

`FileStorage<Args, A>` 接受一个记录 `Adapter`，内置格式由 `JsonAdapter` 和
`CsvAdapter` 提供。任务可通过 `TaskSink` 提交；后端会向执行元数据添加行标识符，
并在完成确认时存储处理器的结果。`WaitForCompletion` 提供结果轮询与状态查询。

### 任务执行与结果可见性

下图描述直接配置 `FileStorage` 后端的路径。任务参数使用 JSON 编解码器；记录适配器决定外层文件采用 JSON 还是 CSV 格式。

```mermaid
flowchart LR
    submit["TaskSink 提交<br/>任务参数经 JSON 编码"] --> state["共享内存记录 entries<br/>任务数据 · 已存结果"]
    state -->|按句柄各自的游标读取| worker["Worker 执行链<br/>解码参数 → Handler"]
    worker -->|处理结果与执行上下文| ack["AcknowledgeLayer<br/>后端默认配置<br/>结果转 JSON · 按行标识更新"]
    ack -->|更新结果| state
    state -.->|按 TaskId 查询内存记录| query["WaitForCompletion<br/>wait_for：轮询已有结果<br/>check_status：查询状态"]
    state -->|暂存追加或结果改写| pending["共享待写入变更 pending<br/>默认 Instant 策略触发 flush"]
    pending -->|文件操作成功| file[("JSON / CSV 文件")]
    classDef source fill:#eff6ff,stroke:#3b82f6,color:#172554
    classDef action fill:#ecfdf5,stroke:#10b981,color:#064e3b
    classDef support fill:#f5f3ff,stroke:#8b5cf6,color:#2e1065
    class submit,state,file source
    class worker,ack,pending action
    class query support
```

克隆共享 `entries`、`pending` 和当前文件句柄，但各自维护读取游标和自己暂存的变更（见下文文件刷新部分），不提供独占任务领取。
后端的确认层将处理器结果转为 JSON，其中错误表示为字符串，再按内部行标识以 `set_result` 的方式保存结果。

`WaitForCompletion` 查询共享内存记录，不会重新打开文件：

- `wait_for` 每 100 ms 轮询一次，对于未知 ID 可能持续等待。
- `check_status` 省略未知 ID，将无结果记录报告为 `Pending`，
  并按已存结果的成功或失败分类为 `Done` 或 `Failed`。
  这些状态不跟踪 Worker 实时的 `Running` 状态。
- 两者都会报告 Worker 确认时随结果保存的执行次数。对于待处理任务、
  仅用 `set_result` 写入或由旧版本保存的结果，以及重新打开不含 `result_v1` 列的 CSV 文件后，该值为 0。

内存更新发生在刷新之前。即使文件写入失败，结果仍可能可见，因此查询到结果不代表已经成功写入文件。

### 打开与重新读取文件

`new` 和 `try_new` 加载现有记录及结果，不会截断文件。
遇到无效记录时会返回错误，不改变文件内容。每个新实例都会从第一条记录开始读取。
Worker 会跳过已有结果（无论成功或失败）的记录，因此重新打开文件只会继续未完成的任务。
`new_temp` 保留临时文件的严格访问权限，
并在最后一个存储克隆被释放时删除该文件。

### CSV 结果格式与兼容性

新建 CSV 文件将每个结果存入固定的 `result_v1` 列：将 UTF-8 JSON 转为十六进制表示，
其中空数组表示待处理任务；否则数组包含已存储的结果，已知执行次数时再加上执行次数。
这种表示保留结果类型，并在重写和重新打开文件后仍能区分成功、失败与待处理记录。
无效的编码单元格会返回错误。此 crate 的旧版本无法读取这些结果单元格。
0.3.0 可以读取不含执行次数的单元格，但无法打开含有执行次数的文件，且不会改动该文件。
在较新版本的 Worker 向文件写入结果之前，请先升级该文件的所有读取方和写入方。
不含此列的现有 CSV 文件继续使用旧版读写格式，不会自动升级，
其已知的结果恢复限制也仍然存在。

### 文件刷新与重试

```mermaid
flowchart LR
    pending["待写入变更<br/>Append / RewriteLine"] --> flush["flush()<br/>获取共享状态与文件锁"]
    flush -->|仅包含追加| append["追加写入<br/>首次记录写入偏移<br/>重试时从原偏移重写"]
    flush -->|包含结果改写| rewrite["完整快照重写<br/>同目录临时文件 · 保留权限<br/>替换目标文件<br/>更新共享文件句柄"]
    append -->|成功| done["写入或替换成功<br/>清空 pending · 返回 Ok"]
    rewrite -->|成功| done
    append -.->|失败| retry["返回错误 · 保留 pending<br/>已修改的内存状态不回滚<br/>处理错误后重试 flush"]
    rewrite -.->|失败| retry
    retry -.->|保持实例存活并重试| flush
    classDef source fill:#eff6ff,stroke:#3b82f6,color:#172554
    classDef action fill:#ecfdf5,stroke:#10b981,color:#064e3b
    classDef support fill:#f5f3ff,stroke:#8b5cf6,color:#2e1065
    class pending,done source
    class flush,append,rewrite action
    class retry support
```

仅有追加时，写入器记录初始偏移，重试时从该偏移重写。只要存在结果改写，刷新就会将完整快照写入同目录安全创建的临时文件，保留权限，替换目标文件并更新共享文件句柄。

每个句柄（包括克隆）暂存自己的变更，其 `flush`、sink 的 flush 与 close 只报告这些变更的结果。
没有自己暂存变更的句柄刷新时返回 `Ok`，不会报告其他句柄的写入结果。
由于文件是一份有序记录，写入某个句柄的变更时也可能写入其他句柄暂存的变更：追加按暂存顺序写入文件，
改写则写入完整快照。这些变更随之视为已写入，其所属句柄下次刷新时返回 `Ok`。
每次刷新还会在写完自己的变更后写入已释放克隆留下的变更，并丢弃其结果。
提交的任务若与仍处于暂存状态的任务使用相同的幂等键，不会再次暂存：提交方句柄刷新时会写入那个暂存的任务并报告其结果，
因此返回 `Ok` 意味着文件中已有带该键的记录。

Worker 关闭时不刷新。它的确认句柄在保存每个结果时立即写入，不受同步策略影响，写入失败会报告给该次确认。

只有写入成功才会从 `pending` 中移除变更。失败时变更保留，留待其所属句柄下次刷新，不回滚内存更新，
也不保证文件内容完全未变。应保持存储实例存活，处理错误后在暂存该变更的句柄上重试 `flush`。
文件操作同步执行；刷新不会将文件或目录同步到持久介质，释放最后一个句柄也不会刷新待写入变更。

追加任务会唤醒等待中的读取者。

### 共享 JSON 存储

`SharedJsonStore` 基于一个临时 JSON 存储创建类型化的 `MemoryStorage` 句柄，
通过任务类型元数据区分不同的流。这些句柄采用内存后端的执行契约，
不提供文件后端的完成确认中间件。

## 当前限制

此后端面向开发、测试和低负载场景。文件操作是同步的，包括通过异步 trait 调用的文件操作。

- 应使用私有且可信的存储目录。外部对文件或其目录的修改不会与内存状态协调。
- 新实例采用立即刷新策略。`SyncPolicy` 也描述了定期与手动策略，
  但公共 API 当前不提供设置策略的方法。
- 克隆各自维护独立的读取游标，不实现独占任务领取。独立打开同一路径的实例之间
  不共享内存状态，也不会协调文件句柄替换；每个文件应使用一个存储实例及其克隆。
- 克隆上的并发操作可能返回 `WouldBlockLock`。推送或 `set_result` 会在暂存变更
  之前返回该错误，因此可以安全地重试。刷新、Worker 读取下一个任务以及 Worker 的
  确认则会等待克隆释放锁：等待期间会阻塞轮询线程，且没有固定时间上限。变更暂存
  到内存后仍可能发生 I/O 错误；应在同一句柄上重试 `flush` 将其写入存储。
- 刷新不会将文件或目录同步到持久介质。不提供跨进程协调、崩溃或断电恢复，
  也不保证任务恰好执行一次。释放最后一个句柄不会刷新待写入变更。
- CSV 适配器按逗号拆分，不支持引号或转义。扁平化后的参数与元数据无法保留
  所有 JSON 类型、键或变化的结构。结构化数据应优先使用 JSON；
  此实现中的 CSV 并不是通用交换格式。
- 部分完成处理和共享存储的错误路径可能 panic 或终止流。
  输入与已存储结果的类型必须符合预期任务类型。

这些限制仍保留在当前实现中；在用作持久化生产队列之前，需要单独改进相关实现。
