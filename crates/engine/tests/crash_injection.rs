#![cfg(feature = "test-hooks")]

//! P1 第 5 步崩溃注入测试：子进程在写边界命中 `test_hooks::crash_point` 后等待父进程 SIGKILL，
//! 父进程重新打开日志并恢复 run，验证崩溃后的持久状态与恢复结果（ADR-0008、ADR-0010、CONTRACTS §4/§5）。
//!
//! 运行方式：
//! - 默认每个崩溃点执行 1 次：`cargo test -p engine --features test-hooks --test crash_injection`
//! - 循环验收：设置 `DAR_CRASH_ITERATIONS=100` 并加 `--test-threads=1`。

mod common;

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command as ProcessCommand, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{run_a, started};
use engine::activity::{
    Activity, ActivityContext, ActivityError, ActivityExecutor, ActivityRegistry, Idempotency,
    RetryPolicy,
};
use engine::blob::BlobStore;
use engine::journal::Journal;
use engine::runtime::{EngineCommand, spawn_run_loop, spawn_run_loop_with_executor};
use schema::{
    Command, Digest, EventEnvelope, EventKind, IdempotencyKey, TimerId, Workflow, WorkflowError,
};

const FIXED_CLOCK: u64 = 1_700_000_000_000;
const PROBE_NAME: &str = "probe";
const PROBE_PAYLOAD: &[u8] = b"{}";
const BIG_RESULT_LEN: usize = 16 * 1024;
const TIMER_ID: TimerId = 1;

fn fixed_clock() -> u64 {
    FIXED_CLOCK
}

fn big_params() -> Vec<u8> {
    format!("{{\"pad\":\"{}\"}}", "p".repeat(9 * 1024)).into_bytes()
}

fn big_result_bytes() -> Vec<u8> {
    serde_json::to_vec(&"q".repeat(BIG_RESULT_LEN)).unwrap()
}

#[derive(Debug)]
struct OneStepWorkflow {
    name: String,
    params: Vec<u8>,
    timeout_ms: u64,
    max_attempts: u32,
}

impl OneStepWorkflow {
    fn new(name: &str, params: Vec<u8>, timeout_ms: u64, max_attempts: u32) -> Self {
        Self {
            name: name.to_string(),
            params,
            timeout_ms,
            max_attempts,
        }
    }
}

impl Workflow for OneStepWorkflow {
    type State = ();

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            EventKind::RunStarted { .. } => Ok(vec![Command::ScheduleActivity {
                step_id: 1,
                name: self.name.clone(),
                params: self.params.clone(),
                timeout_ms: self.timeout_ms,
                max_attempts: self.max_attempts,
            }]),
            EventKind::ActivityCompleted { step_id: 1, .. } => Ok(vec![Command::CompleteRun {
                result: b"done".to_vec(),
            }]),
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        schema::canonical_state_hash(&()).unwrap()
    }
}

fn param_blob_workflow() -> OneStepWorkflow {
    OneStepWorkflow::new("echo", big_params(), 5_000, 3)
}

fn inline_echo_workflow() -> OneStepWorkflow {
    OneStepWorkflow::new("echo", PROBE_PAYLOAD.to_vec(), 5_000, 3)
}

fn result_blob_workflow() -> OneStepWorkflow {
    OneStepWorkflow::new("big", PROBE_PAYLOAD.to_vec(), 5_000, 3)
}

fn retry_spec(scenario: &str) -> (u64, u32) {
    match scenario {
        "retry_timeout" => (20, 3),
        "retry_exhausted" => (5_000, 1),
        _ => (5_000, 3),
    }
}

fn retry_workflow(scenario: &str) -> OneStepWorkflow {
    let (timeout_ms, max_attempts) = retry_spec(scenario);
    OneStepWorkflow::new(PROBE_NAME, PROBE_PAYLOAD.to_vec(), timeout_ms, max_attempts)
}

#[derive(Debug)]
struct TimerWorkflow {
    completed: bool,
}

impl Workflow for TimerWorkflow {
    type State = bool;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            EventKind::RunStarted { .. } => Ok(vec![Command::SetTimer {
                timer_id: TIMER_ID,
                fire_at_ms: FIXED_CLOCK + 30,
            }]),
            EventKind::TimerFired { timer_id: TIMER_ID } => {
                self.completed = true;
                Ok(vec![Command::CompleteRun {
                    result: b"timer-done".to_vec(),
                }])
            }
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        schema::canonical_state_hash(&self.completed).unwrap()
    }
}

#[derive(Default)]
struct ProbeState {
    calls: AtomicU32,
    keys: Mutex<Vec<String>>,
    attempts: Mutex<Vec<u32>>,
}

struct SuccessActivity {
    idempotency: Idempotency,
    state: Arc<ProbeState>,
}

impl Activity for SuccessActivity {
    type Input = serde_json::Value;
    type Output = String;

    fn idempotency(&self) -> Idempotency {
        self.idempotency
    }

    async fn execute(
        &self,
        ctx: &ActivityContext,
        _: Self::Input,
    ) -> Result<Self::Output, ActivityError> {
        self.state.calls.fetch_add(1, Ordering::SeqCst);
        self.state
            .keys
            .lock()
            .unwrap()
            .push(ctx.idempotency_key.clone());
        self.state.attempts.lock().unwrap().push(ctx.attempt);
        Ok("ok".to_string())
    }
}

struct BigOutputActivity;

impl Activity for BigOutputActivity {
    type Input = serde_json::Value;
    type Output = String;

    fn idempotency(&self) -> Idempotency {
        Idempotency::ReadOnly
    }

    async fn execute(
        &self,
        _: &ActivityContext,
        _: Self::Input,
    ) -> Result<Self::Output, ActivityError> {
        Ok("q".repeat(BIG_RESULT_LEN))
    }
}

struct UnknownOutcomeActivity {
    idempotency: Idempotency,
}

impl Activity for UnknownOutcomeActivity {
    type Input = serde_json::Value;
    type Output = String;

    fn idempotency(&self) -> Idempotency {
        self.idempotency
    }

    async fn execute(
        &self,
        _: &ActivityContext,
        _: Self::Input,
    ) -> Result<Self::Output, ActivityError> {
        Err(ActivityError::UnknownOutcome(
            "simulated unknown outcome".to_string(),
        ))
    }
}

struct SlowActivity {
    idempotency: Idempotency,
}

impl Activity for SlowActivity {
    type Input = serde_json::Value;
    type Output = String;

    fn idempotency(&self) -> Idempotency {
        self.idempotency
    }

    async fn execute(
        &self,
        _: &ActivityContext,
        _: Self::Input,
    ) -> Result<Self::Output, ActivityError> {
        tokio::time::sleep(Duration::from_secs(5)).await;
        Ok("late".to_string())
    }
}

/// 子进程入口：按环境变量选择场景并运行真实事件循环，等待命中崩溃点后被父进程 SIGKILL。
#[tokio::test]
async fn crash_child() {
    let Ok(dir) = std::env::var("DAR_CRASH_DIR") else {
        return;
    };
    let scenario = std::env::var("DAR_CRASH_SCENARIO").expect("DAR_CRASH_SCENARIO must be set");
    let dir = Path::new(&dir);
    let journal_path = dir.join("journal.jsonl");
    let blobs = BlobStore::new(dir.join("blobs")).unwrap();
    let clock = fixed_clock as fn() -> u64;
    let retry_policy = RetryPolicy {
        base_delay_ms: 5,
        max_delay_ms: 10,
    };

    match scenario.as_str() {
        "param_blob" => {
            let mut journal = Journal::create(&journal_path).unwrap();
            journal.append(&started(run_a())).unwrap();
            let mut registry = ActivityRegistry::new();
            registry.register(
                "echo",
                SuccessActivity {
                    idempotency: Idempotency::ReadOnly,
                    state: Arc::new(ProbeState::default()),
                },
            );
            let executor = Arc::new(ActivityExecutor::new(
                Arc::new(registry),
                blobs,
                retry_policy,
                clock,
            ));
            let (_handle, task) = spawn_run_loop_with_executor(
                journal,
                param_blob_workflow(),
                executor,
                clock,
                |_| {},
            )
            .await
            .unwrap();
            let _ = task.await;
        }
        "result_blob" => {
            let mut journal = Journal::create(&journal_path).unwrap();
            journal.append(&started(run_a())).unwrap();
            let mut registry = ActivityRegistry::new();
            registry.register("big", BigOutputActivity);
            let executor = Arc::new(ActivityExecutor::new(
                Arc::new(registry),
                blobs,
                retry_policy,
                clock,
            ));
            let (_handle, task) = spawn_run_loop_with_executor(
                journal,
                result_blob_workflow(),
                executor,
                clock,
                |_| {},
            )
            .await
            .unwrap();
            let _ = task.await;
        }
        "inline_schedule" | "inline_complete" => {
            let mut journal = Journal::create(&journal_path).unwrap();
            journal.append(&started(run_a())).unwrap();
            let mut registry = ActivityRegistry::new();
            registry.register(
                "echo",
                SuccessActivity {
                    idempotency: Idempotency::ReadOnly,
                    state: Arc::new(ProbeState::default()),
                },
            );
            let executor = Arc::new(ActivityExecutor::new(
                Arc::new(registry),
                blobs,
                retry_policy,
                clock,
            ));
            let (_handle, task) = spawn_run_loop_with_executor(
                journal,
                inline_echo_workflow(),
                executor,
                clock,
                |_| {},
            )
            .await
            .unwrap();
            let _ = task.await;
        }
        "timer" => {
            let mut journal = Journal::create(&journal_path).unwrap();
            journal.append(&started(run_a())).unwrap();
            let (_handle, task) =
                spawn_run_loop(journal, TimerWorkflow { completed: false }, clock, |_| {})
                    .await
                    .unwrap();
            let _ = task.await;
        }
        "retry_unknown" | "retry_timeout" | "retry_exhausted" | "non_idempotent" => {
            let workflow = retry_workflow(&scenario);
            let mut journal = Journal::create(&journal_path).unwrap();
            journal.append(&started(run_a())).unwrap();
            let mut registry = ActivityRegistry::new();
            match scenario.as_str() {
                "retry_timeout" => registry.register(
                    PROBE_NAME,
                    SlowActivity {
                        idempotency: Idempotency::KeyedWrite,
                    },
                ),
                "non_idempotent" => registry.register(
                    PROBE_NAME,
                    UnknownOutcomeActivity {
                        idempotency: Idempotency::NonIdempotentWrite,
                    },
                ),
                _ => registry.register(
                    PROBE_NAME,
                    UnknownOutcomeActivity {
                        idempotency: Idempotency::KeyedWrite,
                    },
                ),
            }
            let executor = Arc::new(ActivityExecutor::new(
                Arc::new(registry),
                blobs,
                retry_policy,
                clock,
            ));
            let (_handle, task) =
                spawn_run_loop_with_executor(journal, workflow, executor, clock, |_| {})
                    .await
                    .unwrap();
            let _ = task.await;
        }
        other => panic!("unknown crash scenario: {other}"),
    }
}

fn crash_iterations() -> u32 {
    match std::env::var("DAR_CRASH_ITERATIONS") {
        Ok(raw) => {
            let parsed: u32 = raw
                .parse()
                .expect("DAR_CRASH_ITERATIONS must be a positive integer");
            assert!(parsed > 0, "DAR_CRASH_ITERATIONS must be positive");
            parsed
        }
        Err(_) => 1,
    }
}

fn wait_for_ready(child: &mut Child, point: &str) {
    let stdout = child.stdout.take().unwrap();
    let marker = format!("CRASH_READY {point}");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines() {
            let Ok(line) = line else {
                break;
            };
            if line.trim() == marker {
                let _ = tx.send(());
                break;
            }
        }
    });
    if let Err(err) = rx.recv_timeout(Duration::from_secs(10)) {
        let _ = child.kill();
        let _ = child.wait();
        panic!("child did not reach crash point {point}: {err}");
    }
}

fn crash_at(scenario: &str, point: &str, dir: &Path) {
    let mut child = ProcessCommand::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_child", "--nocapture"])
        .env("DAR_CRASH_DIR", dir)
        .env("DAR_CRASH_SCENARIO", scenario)
        .env("DAR_CRASH_POINT", point)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_ready(&mut child, point);
    child.kill().unwrap();
    let _ = child.wait().unwrap();
}

fn journal_events(dir: &Path) -> Vec<EventEnvelope> {
    Journal::open(dir.join("journal.jsonl"))
        .unwrap()
        .read_events()
        .unwrap()
}

fn blob_store(dir: &Path) -> BlobStore {
    BlobStore::new(dir.join("blobs")).unwrap()
}

fn assert_no_dangling_blob_refs(events: &[EventEnvelope], blobs: &BlobStore) {
    for event in events {
        match &event.kind {
            EventKind::ActivityScheduled {
                params_ref: Some(blob_ref),
                params_digest,
                ..
            } => {
                assert_eq!(blob_ref.digest, *params_digest);
                let bytes = blobs.get(blob_ref).unwrap();
                assert_eq!(Digest::of_bytes(&bytes), *params_digest);
            }
            EventKind::ActivityCompleted {
                result_ref: Some(blob_ref),
                result_digest,
                ..
            } => {
                assert_eq!(blob_ref.digest, *result_digest);
                let bytes = blobs.get(blob_ref).unwrap();
                assert_eq!(Digest::of_bytes(&bytes), *result_digest);
            }
            _ => {}
        }
    }
}

async fn recover_with_activity<A: Activity>(
    dir: &Path,
    workflow: OneStepWorkflow,
    activity_name: &str,
    activity: A,
) {
    let mut registry = ActivityRegistry::new();
    registry.register(activity_name, activity);
    let executor = Arc::new(ActivityExecutor::new(
        Arc::new(registry),
        blob_store(dir),
        RetryPolicy {
            base_delay_ms: 1,
            max_delay_ms: 4,
        },
        fixed_clock as fn() -> u64,
    ));
    let journal = Journal::open(dir.join("journal.jsonl")).unwrap();
    let (_handle, task) = spawn_run_loop_with_executor(
        journal,
        workflow,
        executor,
        fixed_clock as fn() -> u64,
        |_| {},
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("recovery run loop timed out")
        .unwrap()
        .unwrap();
}

async fn blob_param_case(point: &str) {
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path();
    crash_at("param_blob", point, dir_path);

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 1, "point {point}: only RunStarted must exist");
    assert!(matches!(events[0].kind, EventKind::RunStarted { .. }));
    let blobs = blob_store(dir_path);
    let target = blobs.path_for(&Digest::of_bytes(&big_params()));
    let target_expected = !matches!(point, "blob_tmp_written" | "blob_tmp_synced");
    assert_eq!(
        target.is_file(),
        target_expected,
        "point {point}: unexpected blob target presence"
    );

    let probe = Arc::new(ProbeState::default());
    recover_with_activity(
        dir_path,
        param_blob_workflow(),
        "echo",
        SuccessActivity {
            idempotency: Idempotency::ReadOnly,
            state: probe.clone(),
        },
    )
    .await;

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 4);
    match &events[1].kind {
        EventKind::ActivityScheduled {
            params_ref: Some(blob_ref),
            params_digest,
            ..
        } => {
            assert_eq!(blob_ref.digest, *params_digest);
            assert_eq!(blobs.get(blob_ref).unwrap(), big_params());
        }
        other => panic!("expected blob-backed ActivityScheduled, got {other:?}"),
    }
    assert!(matches!(events[3].kind, EventKind::RunCompleted { .. }));
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *probe.keys.lock().unwrap(),
        vec![IdempotencyKey::derive(run_a(), 1).to_string()]
    );
    assert_no_dangling_blob_refs(&events, &blobs);
}

async fn result_blob_case(point: &str) {
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path();
    crash_at("result_blob", point, dir_path);

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 2);
    assert!(matches!(
        events[1].kind,
        EventKind::ActivityScheduled { step_id: 1, .. }
    ));
    let blobs = blob_store(dir_path);
    let expected_result = big_result_bytes();
    let target = blobs.path_for(&Digest::of_bytes(&expected_result));
    assert!(
        target.is_file(),
        "point {point}: result blob must be persisted before the event"
    );

    recover_with_activity(dir_path, result_blob_workflow(), "big", BigOutputActivity).await;

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 4);
    match &events[2].kind {
        EventKind::ActivityCompleted {
            result_ref: Some(blob_ref),
            result_digest,
            ..
        } => {
            assert_eq!(blob_ref.digest, *result_digest);
            assert_eq!(blobs.get(blob_ref).unwrap(), expected_result);
        }
        other => panic!("expected blob-backed ActivityCompleted, got {other:?}"),
    }
    assert!(matches!(events[3].kind, EventKind::RunCompleted { .. }));
    assert_no_dangling_blob_refs(&events, &blobs);
}

async fn inline_complete_case(point: &str) {
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path();
    crash_at("inline_complete", point, dir_path);

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 3);
    assert!(matches!(
        events[1].kind,
        EventKind::ActivityScheduled { step_id: 1, .. }
    ));
    assert!(matches!(
        events[2].kind,
        EventKind::ActivityCompleted { step_id: 1, .. }
    ));
    assert!(
        !events
            .iter()
            .any(|e| matches!(e.kind, EventKind::RunCompleted { .. }))
    );

    let probe = Arc::new(ProbeState::default());
    recover_with_activity(
        dir_path,
        inline_echo_workflow(),
        "echo",
        SuccessActivity {
            idempotency: Idempotency::ReadOnly,
            state: probe.clone(),
        },
    )
    .await;

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 4);
    assert!(matches!(events[3].kind, EventKind::RunCompleted { .. }));
    assert_eq!(
        probe.calls.load(Ordering::SeqCst),
        0,
        "point {point}: completed activity must not execute again"
    );
    assert_no_dangling_blob_refs(&events, &blob_store(dir_path));
}

async fn retry_case(scenario: &str, point: &str) {
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path();
    crash_at(scenario, point, dir_path);

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 2);
    assert!(matches!(
        events[1].kind,
        EventKind::ActivityScheduled { step_id: 1, .. }
    ));

    let probe = Arc::new(ProbeState::default());
    recover_with_activity(
        dir_path,
        retry_workflow(scenario),
        PROBE_NAME,
        SuccessActivity {
            idempotency: Idempotency::KeyedWrite,
            state: probe.clone(),
        },
    )
    .await;

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 4);
    assert!(matches!(events[3].kind, EventKind::RunCompleted { .. }));
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *probe.keys.lock().unwrap(),
        vec![IdempotencyKey::derive(run_a(), 1).to_string()]
    );
    assert_eq!(*probe.attempts.lock().unwrap(), vec![1]);
    assert_no_dangling_blob_refs(&events, &blob_store(dir_path));
}

async fn non_idempotent_case(point: &str) {
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path();
    crash_at("non_idempotent", point, dir_path);

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 2);
    assert!(matches!(
        events[1].kind,
        EventKind::ActivityScheduled { step_id: 1, .. }
    ));

    let probe = Arc::new(ProbeState::default());
    let mut registry = ActivityRegistry::new();
    registry.register(
        PROBE_NAME,
        SuccessActivity {
            idempotency: Idempotency::NonIdempotentWrite,
            state: probe.clone(),
        },
    );
    let executor = Arc::new(ActivityExecutor::new(
        Arc::new(registry),
        blob_store(dir_path),
        RetryPolicy {
            base_delay_ms: 1,
            max_delay_ms: 4,
        },
        fixed_clock as fn() -> u64,
    ));
    let dispatched = Arc::new(Mutex::new(Vec::new()));
    let sink = dispatched.clone();
    let journal = Journal::open(dir_path.join("journal.jsonl")).unwrap();
    let (_handle, task) = spawn_run_loop_with_executor(
        journal,
        retry_workflow("non_idempotent"),
        executor,
        fixed_clock as fn() -> u64,
        move |cmd| sink.lock().unwrap().push(cmd),
    )
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(100)).await;
    let dispatched = dispatched.lock().unwrap();
    assert_eq!(dispatched.len(), 1);
    assert!(matches!(
        dispatched[0],
        EngineCommand::ActivitySuspended {
            step_id: 1,
            attempt: 1,
            ..
        }
    ));
    drop(dispatched);
    assert_eq!(probe.calls.load(Ordering::SeqCst), 0);
    let events = journal_events(dir_path);
    assert_eq!(events.len(), 2, "point {point}: suspension writes no event");
    assert!(
        !events
            .iter()
            .any(|e| matches!(e.kind, EventKind::ActivityFailed { .. }))
    );
    task.abort();
}

async fn timer_case(point: &str) {
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path();
    crash_at("timer", point, dir_path);

    let events = journal_events(dir_path);
    match point {
        "timer_set_after_append_before_arm" | "timer_due_before_fired_event_append" => {
            assert_eq!(events.len(), 2);
            assert!(matches!(
                events[1].kind,
                EventKind::TimerSet {
                    timer_id: TIMER_ID,
                    ..
                }
            ));
        }
        "timer_fired_event_after_append" => {
            assert_eq!(events.len(), 3);
            assert!(matches!(
                events[2].kind,
                EventKind::TimerFired { timer_id: TIMER_ID }
            ));
        }
        other => panic!("unexpected timer crash point: {other}"),
    }
    assert!(
        !events
            .iter()
            .any(|e| matches!(e.kind, EventKind::RunCompleted { .. }))
    );

    let (_handle, task) = spawn_run_loop(
        Journal::open(dir_path.join("journal.jsonl")).unwrap(),
        TimerWorkflow { completed: false },
        fixed_clock as fn() -> u64,
        |_| {},
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("timer recovery timed out")
        .unwrap()
        .unwrap();

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 4);
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e.kind, EventKind::TimerFired { timer_id: TIMER_ID }))
            .count(),
        1,
        "point {point}: TimerFired must be written exactly once"
    );
    assert!(matches!(events[3].kind, EventKind::RunCompleted { .. }));
}

async fn schedule_case(point: &str) {
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path();
    crash_at("inline_schedule", point, dir_path);

    let events = journal_events(dir_path);
    let expected_len = match point {
        "schedule_event_before_append" => 1,
        "schedule_event_after_append_before_dispatch" => 2,
        other => panic!("unexpected schedule crash point: {other}"),
    };
    assert_eq!(events.len(), expected_len);
    if expected_len == 2 {
        assert!(matches!(
            events[1].kind,
            EventKind::ActivityScheduled { step_id: 1, .. }
        ));
    }

    let probe = Arc::new(ProbeState::default());
    recover_with_activity(
        dir_path,
        inline_echo_workflow(),
        "echo",
        SuccessActivity {
            idempotency: Idempotency::ReadOnly,
            state: probe.clone(),
        },
    )
    .await;

    let events = journal_events(dir_path);
    assert_eq!(events.len(), 4);
    assert!(matches!(events[3].kind, EventKind::RunCompleted { .. }));
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *probe.keys.lock().unwrap(),
        vec![IdempotencyKey::derive(run_a(), 1).to_string()]
    );
    assert_no_dangling_blob_refs(&events, &blob_store(dir_path));
}

#[tokio::test]
async fn cp_blob_tmp_written() {
    for _ in 0..crash_iterations() {
        blob_param_case("blob_tmp_written").await;
    }
}

#[tokio::test]
async fn cp_blob_tmp_synced() {
    for _ in 0..crash_iterations() {
        blob_param_case("blob_tmp_synced").await;
    }
}

#[tokio::test]
async fn cp_blob_renamed() {
    for _ in 0..crash_iterations() {
        blob_param_case("blob_renamed").await;
    }
}

#[tokio::test]
async fn cp_blob_synced() {
    for _ in 0..crash_iterations() {
        blob_param_case("blob_synced").await;
    }
}

#[tokio::test]
async fn cp_params_blob_before_schedule_event_append() {
    for _ in 0..crash_iterations() {
        blob_param_case("params_blob_before_schedule_event_append").await;
    }
}

#[tokio::test]
async fn cp_result_blob_before_return() {
    for _ in 0..crash_iterations() {
        result_blob_case("result_blob_before_return").await;
    }
}

#[tokio::test]
async fn cp_activity_completed_blob_before_event_append() {
    for _ in 0..crash_iterations() {
        result_blob_case("activity_completed_blob_before_event_append").await;
    }
}

#[tokio::test]
async fn cp_activity_completed_event_after_append() {
    for _ in 0..crash_iterations() {
        inline_complete_case("activity_completed_event_after_append").await;
    }
}

#[tokio::test]
async fn cp_activity_attempt_before_execute() {
    for _ in 0..crash_iterations() {
        retry_case("retry_unknown", "activity_attempt_before_execute").await;
    }
}

#[tokio::test]
async fn cp_activity_timeout_before_retry() {
    for _ in 0..crash_iterations() {
        retry_case("retry_timeout", "activity_timeout_before_retry").await;
    }
}

#[tokio::test]
async fn cp_activity_retry_backoff_before_sleep() {
    for _ in 0..crash_iterations() {
        retry_case("retry_unknown", "activity_retry_backoff_before_sleep").await;
    }
}

#[tokio::test]
async fn cp_activity_retry_backoff_after_sleep() {
    for _ in 0..crash_iterations() {
        retry_case("retry_unknown", "activity_retry_backoff_after_sleep").await;
    }
}

#[tokio::test]
async fn cp_activity_exhausted_before_failed_result() {
    for _ in 0..crash_iterations() {
        retry_case("retry_exhausted", "activity_exhausted_before_failed_result").await;
    }
}

#[tokio::test]
async fn cp_activity_suspended_before_return() {
    for _ in 0..crash_iterations() {
        non_idempotent_case("activity_suspended_before_return").await;
    }
}

#[tokio::test]
async fn cp_timer_set_after_append_before_arm() {
    for _ in 0..crash_iterations() {
        timer_case("timer_set_after_append_before_arm").await;
    }
}

#[tokio::test]
async fn cp_timer_due_before_fired_event_append() {
    for _ in 0..crash_iterations() {
        timer_case("timer_due_before_fired_event_append").await;
    }
}

#[tokio::test]
async fn cp_timer_fired_event_after_append() {
    for _ in 0..crash_iterations() {
        timer_case("timer_fired_event_after_append").await;
    }
}

#[tokio::test]
async fn cp_schedule_event_before_append() {
    for _ in 0..crash_iterations() {
        schedule_case("schedule_event_before_append").await;
    }
}

#[tokio::test]
async fn cp_schedule_event_after_append_before_dispatch() {
    for _ in 0..crash_iterations() {
        schedule_case("schedule_event_after_append_before_dispatch").await;
    }
}

#[tokio::test]
async fn cp_completion_event_before_append() {
    for _ in 0..crash_iterations() {
        inline_complete_case("completion_event_before_append").await;
    }
}
