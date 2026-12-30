//! `engine` 集成测试共享辅助模块：固定标识符、事件构造函数与订酒店示例工作流。

#![allow(dead_code)]

use schema::{
    Command, Digest, EventEnvelope, EventId, EventKind, IdempotencyKey, RunId, StepId, Workflow,
    WorkflowError, canonical_state_hash,
};
use serde::{Deserialize, Serialize};

/// 测试用 run A 标识符。
pub fn run_a() -> RunId {
    RunId::from_ulid("01BX5ZZKBKACTAV9WEVGEMMVRZ").unwrap()
}

/// 测试用 run B 标识符。
pub fn run_b() -> RunId {
    RunId::from_ulid("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap()
}

/// 构造指定 run 与 `seq` 的事件信封。
pub fn event(run_id: RunId, seq: u64, kind: EventKind) -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::new(),
        run_id,
        seq,
        ts_ms: 1_700_000_000_000 + seq,
        schema_version: schema::CURRENT_SCHEMA_VERSION,
        kind,
    }
}

/// 构造 seq 0 的 `RunStarted` 事件。
pub fn started(run_id: RunId) -> EventEnvelope {
    event(
        run_id,
        0,
        EventKind::RunStarted {
            workflow: "book_hotel".to_string(),
            input_digest: Digest::of_bytes(b"input"),
            input_inline: Some(b"input".to_vec()),
            input_ref: None,
        },
    )
}

/// 构造 `ActivityScheduled` 事件。
pub fn scheduled(
    run_id: RunId,
    seq: u64,
    step_id: StepId,
    name: &str,
    params: &[u8],
) -> EventEnvelope {
    event(
        run_id,
        seq,
        EventKind::ActivityScheduled {
            step_id,
            name: name.to_string(),
            params_digest: Digest::of_bytes(params),
            params_inline: Some(params.to_vec()),
            params_ref: None,
            idempotency_key: IdempotencyKey::derive(run_id, step_id).to_string(),
            timeout_ms: 5_000,
            max_attempts: 3,
        },
    )
}

/// 构造带内联结果的 `ActivityCompleted` 事件。
pub fn completed(run_id: RunId, seq: u64, step_id: StepId, bytes: &[u8]) -> EventEnvelope {
    event(
        run_id,
        seq,
        EventKind::ActivityCompleted {
            step_id,
            attempt: 1,
            result_digest: Digest::of_bytes(bytes),
            result_inline: Some(bytes.to_vec()),
            result_ref: None,
        },
    )
}

/// Journal 测试通用的调度事件：`step_id = seq + 1`，参数固定为 `b"params"`。
pub fn envelope(run_id: RunId, seq: u64) -> EventEnvelope {
    scheduled(run_id, seq, seq + 1, "llm.decide", b"params")
}

/// 订酒店 run 的完整 6 事件历史（对应 `docs/CRASH_MATRIX.md` §3.1）。
pub fn full_hotel_history() -> Vec<EventEnvelope> {
    let id = run_a();
    vec![
        started(id),
        scheduled(id, 1, 1, "llm.decide", b"decide"),
        completed(id, 2, 1, b"hotel-42"),
        scheduled(id, 3, 2, "hotel.book", b"book"),
        completed(id, 4, 2, b"booking-99"),
        event(
            id,
            5,
            EventKind::RunCompleted {
                result_digest: Digest::of_bytes(b"booking-99"),
            },
        ),
    ]
}

/// 示例工作流状态。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HotelState {
    pub step: u8,
    pub decision: Option<Vec<u8>>,
    pub booking: Option<Vec<u8>>,
}

/// 两步订酒店示例工作流：`llm.decide` → `hotel.book` → `CompleteRun`。
///
/// `drift = true` 时第一步参数改为 `decide-v2`，用于构造代码升级引发的重放分歧测试。
#[derive(Debug, Default)]
pub struct BookHotel {
    pub state: HotelState,
    pub drift: bool,
}

impl Workflow for BookHotel {
    type State = HotelState;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        let params: &[u8] = if self.drift { b"decide-v2" } else { b"decide" };
        match &event.kind {
            EventKind::RunStarted { .. } => {
                self.state.step = 1;
                Ok(vec![Command::ScheduleActivity {
                    step_id: 1,
                    name: "llm.decide".to_string(),
                    params: params.to_vec(),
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
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        canonical_state_hash(&self.state).unwrap()
    }
}
