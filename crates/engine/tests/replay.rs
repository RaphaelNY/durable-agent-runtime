//! 确定性重放测试：验证命令与历史匹配、代码漂移检测（`NonDeterministic`）、
//! 崩溃后未完成活动识别，以及同一日志多次重放状态哈希一致（ADR-0006 §8、CONTRACTS §4）。

mod common;

use common::{
    BookHotel, HotelState, completed, event, full_hotel_history, run_a, scheduled, started,
};
use engine::replay::{ReplayError, replay};
use schema::{
    Command, Digest, ErrorClass, EventEnvelope, EventKind, IdempotencyKey, Workflow, WorkflowError,
    canonical_state_hash,
};

#[test]
fn cp1_head_without_command_emits_initial_command_as_pending() {
    let outcome = replay(BookHotel::default(), &full_hotel_history()[..1]).unwrap();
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
    let outcome = replay(BookHotel::default(), &full_hotel_history()).unwrap();
    assert_eq!(outcome.workflow.state.step, 2);
    assert_eq!(outcome.workflow.state.booking, Some(b"booking-99".to_vec()));
    assert_eq!(outcome.last_seq, 5);
    assert!(outcome.pending_commands.is_empty());
    assert!(outcome.pending_activities.is_empty());
}

#[test]
fn repeated_replay_produces_identical_state_hash() {
    let history = full_hotel_history();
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
    let history = vec![
        started(run_a()),
        scheduled(run_a(), 1, 1, "llm.decide", b"decide"),
    ];
    let drifted = BookHotel {
        drift: true,
        ..BookHotel::default()
    };
    let err = replay(drifted, &history).unwrap_err();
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
        started(run_a()),
        scheduled(run_a(), 1, 1, "llm.decide", b"decide"),
    ];
    let err = replay(Noop, &history).unwrap_err();
    assert!(matches!(err, ReplayError::NonDeterministic { seq: 1, .. }));
}

#[test]
fn extra_command_at_head_becomes_pending() {
    #[derive(Debug)]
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
        started(run_a()),
        scheduled(run_a(), 1, 1, "llm.decide", b"decide"),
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
    let id = run_a();
    let history = vec![
        started(id),
        scheduled(id, 1, 1, "llm.decide", b"decide"),
        completed(id, 2, 1, b"hotel-42"),
        scheduled(id, 3, 2, "hotel.book", b"book"),
    ];
    let outcome = replay(BookHotel::default(), &history).unwrap();
    assert!(outcome.pending_commands.is_empty());
    assert_eq!(outcome.pending_activities.len(), 1);
    let pending = &outcome.pending_activities[0];
    assert_eq!(pending.step_id, 2);
    assert_eq!(pending.attempt, 1);
    assert_eq!(
        pending.idempotency_key,
        IdempotencyKey::derive(id, 2).to_string()
    );
}

#[test]
fn terminal_failure_removes_pending_activity() {
    let id = run_a();
    let mut history = vec![started(id), scheduled(id, 1, 1, "llm.decide", b"decide")];
    history.push(event(
        id,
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
