//! 定时器测试：验证到期触发驱动工作流、恢复时已到期立即触发、未到期重新武装，
//! 以及重放对未完成定时器的追踪（CONTRACTS §4）。

mod common;

use std::time::Duration;

use common::{event, run_a, started};
use engine::journal::Journal;
use engine::replay::{PendingTimer, replay};
use engine::runtime::{EngineCommand, spawn_run_loop};
use schema::{Command, Digest, EventEnvelope, EventKind, TimerId, Workflow, WorkflowError};
use tokio::sync::mpsc;

fn fixed_clock() -> u64 {
    1_700_000_000_000
}

fn timer_set(seq: u64, timer_id: TimerId, fire_at_ms: u64) -> EventEnvelope {
    event(
        run_a(),
        seq,
        EventKind::TimerSet {
            timer_id,
            fire_at_ms,
        },
    )
}

fn timer_fired(seq: u64, timer_id: TimerId) -> EventEnvelope {
    event(run_a(), seq, EventKind::TimerFired { timer_id })
}

#[derive(Debug)]
struct TimeoutWorkflow {
    completed: bool,
    fire_at_ms: u64,
}

impl TimeoutWorkflow {
    fn firing_at(fire_at_ms: u64) -> Self {
        Self {
            completed: false,
            fire_at_ms,
        }
    }
}

impl Workflow for TimeoutWorkflow {
    type State = bool;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            EventKind::RunStarted { .. } => Ok(vec![Command::SetTimer {
                timer_id: 1,
                fire_at_ms: self.fire_at_ms,
            }]),
            EventKind::TimerFired { timer_id: 1 } => {
                self.completed = true;
                Ok(vec![Command::CompleteRun {
                    result: b"timeout-handled".to_vec(),
                }])
            }
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        schema::canonical_state_hash(&self.completed).unwrap()
    }
}

#[derive(Debug)]
struct TwoTimersWorkflow;

impl Workflow for TwoTimersWorkflow {
    type State = ();

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            EventKind::RunStarted { .. } => Ok(vec![
                Command::SetTimer {
                    timer_id: 1,
                    fire_at_ms: fixed_clock() + 30,
                },
                Command::SetTimer {
                    timer_id: 2,
                    fire_at_ms: fixed_clock() + 60,
                },
            ]),
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        schema::canonical_state_hash(&()).unwrap()
    }
}

#[test]
fn replay_tracks_pending_timers_and_removes_fired_ones() {
    let outcome = replay(
        TwoTimersWorkflow,
        &[
            started(run_a()),
            timer_set(1, 1, fixed_clock() + 30),
            timer_set(2, 2, fixed_clock() + 60),
        ],
    )
    .unwrap();
    assert_eq!(
        outcome.pending_timers,
        vec![
            PendingTimer {
                timer_id: 1,
                fire_at_ms: fixed_clock() + 30,
            },
            PendingTimer {
                timer_id: 2,
                fire_at_ms: fixed_clock() + 60,
            },
        ]
    );

    let fired = replay(
        TwoTimersWorkflow,
        &[
            started(run_a()),
            timer_set(1, 1, fixed_clock() + 30),
            timer_set(2, 2, fixed_clock() + 60),
            timer_fired(3, 1),
        ],
    )
    .unwrap();
    let pending: Vec<_> = fired.pending_timers.iter().map(|t| t.timer_id).collect();
    assert_eq!(pending, vec![2]);
}

#[tokio::test]
async fn timer_fires_and_drives_workflow_to_completion() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&journal_path).unwrap();
    journal.append(&started(run_a())).unwrap();

    let (tx, mut rx) = mpsc::unbounded_channel();
    let (_handle, task) = spawn_run_loop(
        journal,
        TimeoutWorkflow::firing_at(fixed_clock() + 30),
        fixed_clock as fn() -> u64,
        move |cmd| {
            tx.send(cmd).unwrap();
        },
    )
    .await
    .unwrap();

    assert!(matches!(
        rx.recv().await.unwrap(),
        EngineCommand::SetTimer { timer_id: 1, .. }
    ));

    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("run loop did not finish within 5s")
        .unwrap()
        .unwrap();

    let journal = Journal::open(&journal_path).unwrap();
    let events = journal.read_events().unwrap();
    let kinds: Vec<_> = events.iter().map(|e| &e.kind).collect();
    assert_eq!(kinds.len(), 4);
    assert!(matches!(kinds[0], EventKind::RunStarted { .. }));
    assert!(matches!(kinds[1], EventKind::TimerSet { timer_id: 1, .. }));
    assert!(matches!(kinds[2], EventKind::TimerFired { timer_id: 1 }));
    assert!(matches!(kinds[3], EventKind::RunCompleted { .. }));
}

#[tokio::test]
async fn recovered_past_due_timer_fires_immediately() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&journal_path).unwrap();
    journal.append(&started(run_a())).unwrap();
    journal.append(&timer_set(1, 1, fixed_clock() - 1)).unwrap();

    let (_handle, task) = spawn_run_loop(
        journal,
        TimeoutWorkflow::firing_at(fixed_clock() - 1),
        fixed_clock as fn() -> u64,
        |_| {},
    )
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("run loop did not finish within 5s")
        .unwrap()
        .unwrap();

    let journal = Journal::open(&journal_path).unwrap();
    let events = journal.read_events().unwrap();
    assert!(
        events
            .iter()
            .any(|e| matches!(e.kind, EventKind::TimerFired { timer_id: 1 }))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e.kind, EventKind::RunCompleted { .. }))
    );
}

#[tokio::test]
async fn recovered_future_timer_is_rearmed_and_fires() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&journal_path).unwrap();
    journal.append(&started(run_a())).unwrap();
    journal
        .append(&timer_set(1, 1, fixed_clock() + 30))
        .unwrap();

    let (_handle, task) = spawn_run_loop(
        journal,
        TimeoutWorkflow::firing_at(fixed_clock() + 30),
        fixed_clock as fn() -> u64,
        |_| {},
    )
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("run loop did not finish within 5s")
        .unwrap()
        .unwrap();

    let journal = Journal::open(&journal_path).unwrap();
    let events = journal.read_events().unwrap();
    assert!(
        events
            .iter()
            .any(|e| matches!(e.kind, EventKind::TimerFired { timer_id: 1 }))
    );
}

#[derive(Debug)]
struct ReSetTimerWorkflow {
    completed: bool,
}

impl Workflow for ReSetTimerWorkflow {
    type State = bool;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            EventKind::RunStarted { .. } => Ok(vec![
                Command::SetTimer {
                    timer_id: 1,
                    fire_at_ms: fixed_clock() + 10,
                },
                Command::SetTimer {
                    timer_id: 1,
                    fire_at_ms: fixed_clock() + 60,
                },
            ]),
            EventKind::TimerFired { timer_id: 1 } => {
                self.completed = true;
                Ok(vec![Command::CompleteRun {
                    result: b"reset-done".to_vec(),
                }])
            }
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        schema::canonical_state_hash(&self.completed).unwrap()
    }
}

#[tokio::test]
async fn re_setting_same_timer_id_replaces_old_wait_and_fires_once() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&journal_path).unwrap();
    journal.append(&started(run_a())).unwrap();

    let (_handle, task) = spawn_run_loop(
        journal,
        ReSetTimerWorkflow { completed: false },
        fixed_clock as fn() -> u64,
        |_| {},
    )
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("run loop did not finish within 5s")
        .unwrap()
        .unwrap();

    let journal = Journal::open(&journal_path).unwrap();
    let events = journal.read_events().unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e.kind, EventKind::TimerFired { .. }))
            .count(),
        1
    );
    assert!(matches!(
        events.last().map(|e| &e.kind),
        Some(EventKind::RunCompleted { .. })
    ));
}
