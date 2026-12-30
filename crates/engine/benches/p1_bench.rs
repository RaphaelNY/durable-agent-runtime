//! P1 基准：恢复时间随 journal 大小变化、每条 fsync（Durable）与 GroupCommit 的 steps/s 对比。
//!
//! 运行方式：`cargo bench -p engine --bench p1_bench`（release 构建，纯 std 计时，无外部基准框架依赖）。

use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;
use std::time::{Duration, Instant};

use engine::journal::{Durability, GroupCommitConfig, Journal};
use engine::replay::replay;
use engine::runtime::{spawn_run_loop, spawn_run_loop_with_durability};
use schema::{
    Command, Digest, EventEnvelope, EventId, EventKind, RunId, Workflow, WorkflowError,
    canonical_state_hash,
};

const FIXED_TS: u64 = 1_700_000_000_000;

/// 恢复基准工作流：`SignalReceived` 只累加计数、不产生命令，重放不含外部命令补写干扰。
#[derive(Debug, Default)]
struct ZeroCmdWorkflow {
    count: u64,
}

impl Workflow for ZeroCmdWorkflow {
    type State = u64;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        if matches!(event.kind, EventKind::SignalReceived { .. }) {
            self.count += 1;
        }
        Ok(vec![])
    }

    fn state_hash(&self) -> Digest {
        canonical_state_hash(&self.count).unwrap()
    }
}

/// 吞吐基准工作流：每个 `SignalReceived` 产出 1 条 `ScheduleActivity`（每输入对应 2 条持久化事件）。
#[derive(Debug, Default)]
struct OneCmdWorkflow {
    count: u64,
}

impl Workflow for OneCmdWorkflow {
    type State = u64;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        if matches!(event.kind, EventKind::SignalReceived { .. }) {
            self.count += 1;
            return Ok(vec![Command::ScheduleActivity {
                step_id: self.count,
                name: "bench.noop".to_string(),
                params: b"p".to_vec(),
                timeout_ms: 5_000,
                max_attempts: 1,
            }]);
        }
        Ok(vec![])
    }

    fn state_hash(&self) -> Digest {
        canonical_state_hash(&self.count).unwrap()
    }
}

fn fixed_clock() -> u64 {
    FIXED_TS
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    values[values.len() / 2]
}

/// 按目标字节数生成合法单 run 日志：seq 0 为 `RunStarted`，其余为带内联载荷的 `SignalReceived`。
fn build_sized_journal(path: &Path, run_id: RunId, target_bytes: u64) -> (u64, usize) {
    let mut journal = Journal::create(path).unwrap();
    let started = EventEnvelope {
        event_id: EventId::new(),
        run_id,
        seq: 0,
        ts_ms: FIXED_TS,
        schema_version: schema::CURRENT_SCHEMA_VERSION,
        kind: EventKind::RunStarted {
            workflow: "bench.zero".to_string(),
            input_digest: Digest::of_bytes(b""),
            input_inline: Some(Vec::new()),
            input_ref: None,
        },
    };
    journal.append(&started).unwrap();

    let make_events = |start_seq: u64, count: u64| -> Vec<EventEnvelope> {
        (0..count)
            .map(|offset| EventEnvelope {
                event_id: EventId::new(),
                run_id,
                seq: start_seq + offset,
                ts_ms: FIXED_TS + start_seq + offset,
                schema_version: schema::CURRENT_SCHEMA_VERSION,
                kind: EventKind::SignalReceived {
                    name: "bench.tick".to_string(),
                    payload_digest: Digest::of_bytes(&[b'a'; 256]),
                    payload_inline: Some(vec![b'a'; 256]),
                    payload_ref: None,
                },
            })
            .collect()
    };

    // 先写 1 条探针事件测出单条记录平均字节数，再按目标差额精确计算总条数，避免小档位超额写入。
    let after_start = fs::metadata(path).unwrap().len();
    journal.append_batch(&make_events(1, 1)).unwrap();
    let after_probe = fs::metadata(path).unwrap().len();
    let bytes_per_event = after_probe - after_start;
    let current = after_probe;
    let remaining_events = if current >= target_bytes {
        0
    } else {
        (target_bytes - current).div_ceil(bytes_per_event)
    };
    let mut written = 0u64;
    while written < remaining_events {
        let chunk = (remaining_events - written).min(2000);
        journal
            .append_batch(&make_events(2 + written, chunk))
            .unwrap();
        written += chunk;
    }
    let seq = 2 + remaining_events;
    drop(journal);
    (fs::metadata(path).unwrap().len(), seq as usize)
}

fn bench_recovery(root: &Path) {
    println!("\n## 恢复时间 vs journal 大小（每档 5 次，取中位数）");
    println!(
        "| 目标大小 | 实际字节数 | 事件条数 | Journal::open (ms) | read_events (ms) | replay (ms) | 端到端恢复合计 (ms) |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: |");

    for (label, target) in [
        ("10 KiB", 10 * 1024u64),
        ("1 MiB", 1024 * 1024),
        ("100 MiB", 100 * 1024 * 1024),
    ] {
        let dir = root.join(format!("recovery-{target}"));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("journal.jsonl");
        let run_id = RunId::new();
        let (actual_bytes, event_count) = build_sized_journal(&path, run_id, target);

        let mut open_ms = Vec::new();
        let mut read_ms = Vec::new();
        let mut replay_ms = Vec::new();
        let mut total_ms = Vec::new();

        for round in 0..5 {
            // 每轮重开文件并做一轮预热丢弃（首轮兼作页缓存预热），避免首轮冷读偏差混入。
            let t0 = Instant::now();
            let journal = Journal::open(&path).unwrap();
            let t1 = Instant::now();
            let events = journal.read_events().unwrap();
            let t2 = Instant::now();
            let outcome = replay(ZeroCmdWorkflow::default(), &events).unwrap();
            let t3 = Instant::now();
            drop(journal);

            if round == 0 {
                assert_eq!(outcome.workflow.count, event_count as u64 - 1);
                continue;
            }
            open_ms.push(t1.duration_since(t0).as_secs_f64() * 1e3);
            read_ms.push(t2.duration_since(t1).as_secs_f64() * 1e3);
            replay_ms.push(t3.duration_since(t2).as_secs_f64() * 1e3);
            total_ms.push((t3 - t0).as_secs_f64() * 1e3);
        }

        println!(
            "| {label} | {actual_bytes} | {event_count} | {:.2} | {:.2} | {:.2} | {:.2} |",
            median(&mut open_ms),
            median(&mut read_ms),
            median(&mut replay_ms),
            median(&mut total_ms),
        );
        fs::remove_dir_all(&dir).unwrap();
    }
}

fn bench_throughput_sync(
    root: &Path,
    label: &str,
    one_cmd: bool,
    group_commit: Option<GroupCommitConfig>,
) -> f64 {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    let steps = 1_600usize;
    let producers_count = 32usize;
    let per_producer = steps / producers_count;
    let mut rates = Vec::new();

    for round in 0..3 {
        let dir = root.join(format!(
            "tp-{label}-{round}-{}",
            if one_cmd { "onecmd" } else { "zerocmd" }
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("journal.jsonl");
        let run_id = RunId::new();
        let rate = if one_cmd {
            let mut journal = Journal::create(&path).unwrap();
            append_start(&mut journal, run_id, "bench.one");
            rt.block_on(run_throughput::<OneCmdWorkflow>(
                journal,
                OneCmdWorkflow::default(),
                group_commit,
                producers_count,
                per_producer,
            ))
        } else {
            let mut journal = Journal::create(&path).unwrap();
            append_start(&mut journal, run_id, "bench.zero");
            rt.block_on(run_throughput::<ZeroCmdWorkflow>(
                journal,
                ZeroCmdWorkflow::default(),
                group_commit,
                producers_count,
                per_producer,
            ))
        };
        rates.push(rate);
        fs::remove_dir_all(&dir).unwrap();
    }
    median(&mut rates)
}

fn append_start(journal: &mut Journal, run_id: RunId, workflow: &str) {
    let started = EventEnvelope {
        event_id: EventId::new(),
        run_id,
        seq: 0,
        ts_ms: FIXED_TS,
        schema_version: schema::CURRENT_SCHEMA_VERSION,
        kind: EventKind::RunStarted {
            workflow: workflow.to_string(),
            input_digest: Digest::of_bytes(b""),
            input_inline: Some(Vec::new()),
            input_ref: None,
        },
    };
    journal.append(&started).unwrap();
}

async fn run_throughput<W>(
    journal: Journal,
    workflow: W,
    group_commit: Option<GroupCommitConfig>,
    producers_count: usize,
    per_producer: usize,
) -> f64
where
    W: Workflow + Send + 'static,
    W::State: Send,
{
    let (handle, task) = match group_commit {
        Some(cfg) => spawn_run_loop_with_durability(
            journal,
            workflow,
            None,
            Durability::GroupCommit(cfg),
            fixed_clock,
            |_| {},
        )
        .await
        .unwrap(),
        None => spawn_run_loop(journal, workflow, fixed_clock, |_| {})
            .await
            .unwrap(),
    };

    let start = Instant::now();
    let mut joins = Vec::new();
    for _ in 0..producers_count {
        let handle = handle.clone();
        joins.push(tokio::spawn(async move {
            for _ in 0..per_producer {
                handle
                    .send(engine::runtime::RunInput::Signal {
                        name: "bench.work".to_string(),
                        payload: b"x".to_vec(),
                    })
                    .await
                    .expect("step input acked");
            }
        }));
    }
    for j in joins {
        j.await.unwrap();
    }
    let elapsed: Duration = start.elapsed();
    let total_steps = (producers_count * per_producer) as f64;
    let steps_per_sec = total_steps / elapsed.as_secs_f64();

    task.abort();
    let _ = task.await;
    drop(handle);
    steps_per_sec
}

fn main() {
    let root = tempfile::tempdir().unwrap();
    let root_path = root.path().to_path_buf();

    bench_recovery(&root_path);

    let group_cfg = GroupCommitConfig {
        max_batch_size: NonZeroUsize::new(32).unwrap(),
        max_delay: Duration::from_millis(2),
    };

    println!(
        "\n## steps/s：每条 fsync（Durable） vs GroupCommit（32 并发输入，每轮 1600 步，3 轮取中位数）"
    );
    println!("GroupCommit 参数：max_batch_size = 32, max_delay = 2 ms");
    println!("| 场景 | Durable steps/s | GroupCommit steps/s | 加速比 |");
    println!("| --- | ---: | ---: | ---: |");

    let dur_zero = bench_throughput_sync(&root_path, "durable-zero", false, None);
    let gc_zero = bench_throughput_sync(&root_path, "gc-zero", false, Some(group_cfg));
    println!(
        "| 0 命令/输入（1 事件/步） | {:.0} | {:.0} | {:.2}x |",
        dur_zero,
        gc_zero,
        gc_zero / dur_zero
    );

    let dur_one = bench_throughput_sync(&root_path, "durable-one", true, None);
    let gc_one = bench_throughput_sync(&root_path, "gc-one", true, Some(group_cfg));
    println!(
        "| 1 ScheduleActivity/输入（2 事件/步） | {:.0} | {:.0} | {:.2}x |",
        dur_one,
        gc_one,
        gc_one / dur_one
    );
}
