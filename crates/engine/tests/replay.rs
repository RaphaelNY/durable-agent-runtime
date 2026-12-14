//! 确定性重放测试：验证命令与历史匹配、代码漂移检测（`NonDeterministic`）、
//! 崩溃后未完成活动识别，以及同一日志多次重放状态哈希一致（ADR-0006 §8、CONTRACTS §4）。

use engine::replay::{ReplayError, replay};
use schema::{
    Command, Digest, ErrorClass, EventEnvelope, EventId, EventKind, IdempotencyKey, RunId,
    Workflow, WorkflowError, canonical_state_hash,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct HotelState {
    step: u8,
    decision: Option<Vec<u8>>,
    booking: Option<Vec<u8>>,
}

#[derive(Debug, Default)]
struct BookHotel {
    state: HotelState,
}

impl BookHotel {
    fn with_params(params: &'static [u8]) -> Self {
        let _ = params;
        Self::default()
    }
}

impl Workflow for BookHotel {
    type State = HotelState;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            EventKind::RunStarted { .. } => {
                self.state.step = 1;
                Ok(vec![Command::ScheduleActivity {
                    step_id: 1,
                    name: "llm.decide".to_string(),
                    params: b"decide".to_vec(),
                    timeout_ms: 5_000,
                    max_attempts: 3,
                }])
            }
            EventKind::ActivityCompleted {
                step_id: 1,
                result_inline: Some(bytes),
                ..
            } => {
                self.state.step = 2;
                self.state.decision = Some(bytes.clone());
                Ok(vec![Command::ScheduleActivity {
                    step_id: 2,
                    name: "hotel.book".to_string(),
                    params: b"book".to_vec(),
                    timeout_ms: 5_000,
                    max_attempts: 3,
                }])
            }
            EventKind::ActivityCompleted {
                step_id: 2,
                result_inline: Some(bytes),
                ..
            } => {
                self.state.booking = Some(bytes.clone());
                Ok(vec![Command::CompleteRun {
                    result: bytes.clone(),
                }])
            }
            EventKind::RunCompleted { .. } | EventKind::RunFailed { .. } => Ok(vec![]),
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        canonical_state_hash(&self.state).unwrap()
    }
}

fn run_id() -> RunId {
    RunId::from_ulid("01BX5ZZKBKACTAV9WEVGEMMVRZ").unwrap()
}

fn event(seq: u64, kind: EventKind) -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::new(),
        run_id: run_id(),
        seq,
        ts_ms: 1_700_000_000_000 + seq,
        schema_version: 1,
        kind,
    }
}

fn scheduled(step_id: u64, name: &str, params: &[u8]) -> EventEnvelope {
    event(
        0,
        EventKind::ActivityScheduled {
            step_id,
            name: name.to_string(),
            params_digest: Digest::of_bytes(params),
            idempotency_key: IdempotencyKey::derive(run_id(), step_id).to_string(),
            timeout_ms: 5_000,
            max_attempts: 3,
        },
    )
}

fn completed(step_id: u64, bytes: &[u8]) -> EventEnvelope {
    event(
        0,
        EventKind::ActivityCompleted {
            step_id,
            attempt: 1,
            result_digest: Digest::of_bytes(bytes),
            result_inline: Some(bytes.to_vec()),
            result_ref: None,
        },
    )
}

fn full_history() -> Vec<EventEnvelope> {
    vec![
        event(
            0,
            EventKind::RunStarted {
                workflow: "book_hotel".to_string(),
                input_digest: Digest::of_bytes(b"input"),
            },
        ),
        with_seq(scheduled(1, "llm.decide", b"decide"), 1),
        with_seq(completed(1, b"hotel-42"), 2),
        with_seq(scheduled(2, "hotel.book", b"book"), 3),
        with_seq(completed(2, b"booking-99"), 4),
        event(
            5,
            EventKind::RunCompleted {
                result_digest: Digest::of_bytes(b"booking-99"),
            },
        ),
    ]
}

fn with_seq(mut event: EventEnvelope, seq: u64) -> EventEnvelope {
    event.seq = seq;
    event
}

#[test]
fn cp1_head_without_command_emits_initial_command_as_pending() {
    let outcome = replay(BookHotel::default(), &full_history()[..1]).unwrap();
    assert_eq!(
        outcome.pending_commands,
        vec![Command::ScheduleActivity {
            step_id: 1,
            name: "llm.decide".to_string(),
            params: b"decide".to_vec(),
            timeout_ms: 5_000,
            max_attempts: 3,
        }]
    );
    assert!(outcome.pending_activities.is_empty());
}

#[test]
fn full_history_restores_terminal_state() {
    let outcome = replay(BookHotel::default(), &full_history()).unwrap();
    assert_eq!(outcome.workflow.state.step, 2);
    assert_eq!(outcome.workflow.state.booking, Some(b"booking-99".to_vec()));
    assert_eq!(outcome.last_seq, 5);
    assert!(outcome.pending_commands.is_empty());
    assert!(outcome.pending_activities.is_empty());
}

#[test]
fn repeated_replay_produces_identical_state_hash() {
    let history = full_history();
    let mut expected = None;
    for _ in 0..100 {
        let outcome = replay(BookHotel::default(), &history).unwrap();
        let hash = outcome.workflow.state_hash();
        if let Some(prev) = expected {
            assert_eq!(hash, prev);
        } else {
            expected = Some(hash);
        }
    }
}

#[test]
fn changed_params_are_detected_as_non_deterministic() {
    #[derive(Debug)]
    struct Drifted(BookHotel);
    impl Workflow for Drifted {
        type State = HotelState;
        fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
            let mut cmds = self.0.on_event(event)?;
            for cmd in &mut cmds {
                if let Command::ScheduleActivity { params, .. } = cmd {
                    *params = b"decide-v2".to_vec();
                }
            }
            Ok(cmds)
        }
        fn state_hash(&self) -> Digest {
            self.0.state_hash()
        }
    }

    let history = vec![
        full_history().remove(0),
        with_seq(scheduled(1, "llm.decide", b"decide"), 1),
    ];
    let err = replay(Drifted(BookHotel::default()), &history).unwrap_err();
    assert!(matches!(err, ReplayError::NonDeterministic { seq: 1, .. }));
}

#[test]
fn removed_historical_command_is_detected() {
    #[derive(Debug)]
    struct Noop;
    impl Workflow for Noop {
        type State = HotelState;
        fn on_event(&mut self, _: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
            Ok(vec![])
        }
        fn state_hash(&self) -> Digest {
            canonical_state_hash(&HotelState::default()).unwrap()
        }
    }

    let history = vec![
        full_history().remove(0),
        with_seq(scheduled(1, "llm.decide", b"decide"), 1),
    ];
    let err = replay(Noop, &history).unwrap_err();
    assert!(matches!(err, ReplayError::NonDeterministic { seq: 1, .. }));
}

#[test]
fn extra_command_at_head_becomes_pending() {
    struct ExtraTimer(BookHotel);
    impl Workflow for ExtraTimer {
        type State = HotelState;
        fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
            let mut cmds = self.0.on_event(event)?;
            if matches!(event.kind, EventKind::RunStarted { .. }) {
                cmds.push(Command::SetTimer {
                    timer_id: 9,
                    fire_at_ms: 1_700_000_060_000,
                });
            }
            Ok(cmds)
        }
        fn state_hash(&self) -> Digest {
            self.0.state_hash()
        }
    }

    let history = vec![
        full_history().remove(0),
        with_seq(scheduled(1, "llm.decide", b"decide"), 1),
    ];
    let outcome = replay(ExtraTimer(BookHotel::default()), &history).unwrap();
    assert_eq!(
        outcome.pending_commands,
        vec![Command::SetTimer {
            timer_id: 9,
            fire_at_ms: 1_700_000_060_000,
        }]
    );
}

#[test]
fn cp4_pending_activity_is_scheduled_for_redispatch() {
    let history = vec![
        full_history().remove(0),
        with_seq(scheduled(1, "llm.decide", b"decide"), 1),
        with_seq(completed(1, b"hotel-42"), 2),
        with_seq(scheduled(2, "hotel.book", b"book"), 3),
    ];
    let outcome = replay(BookHotel::with_params(b"decide"), &history).unwrap();
    assert!(outcome.pending_commands.is_empty());
    assert_eq!(outcome.pending_activities.len(), 1);
    let pending = &outcome.pending_activities[0];
    assert_eq!(pending.step_id, 2);
    assert_eq!(pending.attempt, 1);
    assert_eq!(
        pending.idempotency_key,
        IdempotencyKey::derive(run_id(), 2).to_string()
    );
}

#[test]
fn terminal_failure_removes_pending_activity() {
    let mut history = vec![
        full_history().remove(0),
        with_seq(scheduled(1, "llm.decide", b"decide"), 1),
    ];
    history.push(event(
        2,
        EventKind::ActivityFailed {
            step_id: 1,
            attempt: 1,
            error_class: ErrorClass::Permanent,
            retry_at_ms: None,
        },
    ));
    let outcome = replay(BookHotel::default(), &history).unwrap();
    assert!(outcome.pending_activities.is_empty());
}
