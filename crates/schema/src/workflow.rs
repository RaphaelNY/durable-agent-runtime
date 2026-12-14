//! 工作流状态机契约：`Snapshot`、`Command`、`Workflow` 与确定性状态编码。
//!
//! - **确定性约束**：`State` 只能包含确定性数据；map 必须使用 `BTreeMap`，禁止 `HashMap`、无序集合与浮点数。
//! - **依赖方向**：本模块只定义 trait 与纯数据类型，重放与调度由 `engine` 实现。

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{Digest, ErrorClass, EventEnvelope, SchemaError, StepId, TimerId};

/// 可持久化、可计算确定性哈希的工作流状态。
///
/// 默认实现使用 canonical JSON：结构体字段与 map 键均按字典序输出，map 必须选用 `BTreeMap`。
/// 状态结构升级时应同步升级快照头部的 `state_schema_version`（见 ADR-0009）。
pub trait Snapshot: Serialize + DeserializeOwned + Sized {
    /// 编码为 canonical JSON 字节；同一逻辑状态多次编码结果一致。
    fn encode_snapshot(&self) -> Result<Vec<u8>, SchemaError> {
        canonical_json_bytes(self)
    }

    /// 从 canonical JSON 字节恢复状态；字节损坏或结构不兼容时返回 `SchemaError::Codec`。
    fn decode_snapshot(bytes: &[u8]) -> Result<Self, SchemaError> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

impl<T> Snapshot for T where T: Serialize + DeserializeOwned + Sized {}

/// 计算任意可序列化状态的确定性摘要，用于重放一致性校验（ADR-0006 §8）。
pub fn canonical_state_hash<T: Serialize + ?Sized>(state: &T) -> Result<Digest, SchemaError> {
    Ok(Digest::of_bytes(&canonical_json_bytes(state)?))
}

fn canonical_json_bytes<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, SchemaError> {
    // serde_json 默认未开启 preserve_order，Map 底层为 BTreeMap，序列化时键按字典序排列。
    let value = serde_json::to_value(value)?;
    Ok(serde_json::to_vec(&value)?)
}

/// 工作流状态机发出的命令。
///
/// 命令本身不执行任何 I/O；Engine 必须先将其转换为对应事件写入 Journal 并刷盘，再执行外部动作。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    /// 调度活动，对应 `EventKind::ActivityScheduled`。`params` 为原始参数字节。
    ScheduleActivity {
        /// 工作流步骤标识符，由状态机确定性分配。
        step_id: StepId,
        /// 活动名称。
        name: String,
        /// 原始参数字节；落盘时计算 `params_digest`。
        params: Vec<u8>,
        /// 单次执行超时时间（毫秒）。
        timeout_ms: u64,
        /// 最大尝试次数上限。
        max_attempts: u32,
    },
    /// 设定定时器，对应 `EventKind::TimerSet`。
    SetTimer {
        /// 定时器标识符。
        timer_id: TimerId,
        /// 计划触发的 Unix 时间戳（毫秒）。
        fire_at_ms: u64,
    },
    /// 正常结束运行，对应 `EventKind::RunCompleted`。
    CompleteRun {
        /// 运行最终结果的原始字节。
        result: Vec<u8>,
    },
    /// 业务失败终止运行，对应 `EventKind::RunFailed`。
    FailRun {
        /// 稳定的错误分类。
        error_class: ErrorClass,
    },
}

/// 工作流业务错误。
///
/// 重放期的命令不匹配由 Engine 归类为 `ReplayError::NonDeterministic`，不会写入 `RunFailed`。
#[derive(Debug, Error)]
pub enum WorkflowError {
    /// 状态机遇到非法事件顺序或业务校验失败。
    #[error("workflow error: {0}")]
    InvalidTransition(String),
}

/// 确定性工作流状态机。
///
/// 实现约束：禁止读取时钟、随机数、环境变量、文件或网络；所有外部结果只能来自事件。
/// 重放时按 `seq` 顺序对每个事件调用 `on_event`，返回的命令序列必须与历史记录一致。
pub trait Workflow {
    /// 状态类型，必须支持确定性快照编码。
    type State: Snapshot;

    /// 消费一个已持久化事件并返回后续命令；同一事件序列重复调用必须产生相同状态与命令。
    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError>;

    /// 返回当前 `State` 的 canonical 摘要，用于校验多次重放结果一致。
    fn state_hash(&self) -> Digest;
}
