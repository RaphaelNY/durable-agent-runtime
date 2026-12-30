//! 事件信封、事件载荷与错误分类的 JSON 线格式定义。

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{BlobRef, Digest, EventId, RunId, SchemaError, StepId, TimerId};

/// 当前写入事件使用的 `schema_version`。
///
/// v2 在 v1 基础上为 `RunStarted` 增加可选输入字段，并新增 `SignalReceived` 与 `CancelRequested`。
pub const CURRENT_SCHEMA_VERSION: u16 = 2;

/// 稳定的错误分类闭集。
///
/// 重试策略只依据该枚举判定，Journal 不保存完整错误栈；新增变体必须升 `schema_version`。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ErrorClass {
    /// 超过 `timeout_ms`；请求可能已在远端提交，重试前需检查幂等能力。
    Timeout,
    /// 可重试的临时故障，如网络波动、限流或服务端 5xx。
    Transient,
    /// 不可重试的永久性错误，如参数校验失败或 4xx。
    Permanent,
    /// 被用户或上层策略取消。
    Cancelled,
    /// 引擎或工作流内部缺陷。
    Internal,
    /// 未分类错误，默认不自动重试。
    Unknown,
}

/// 事件载荷，JSON 中以 `"type"` 字段区分变体。
///
/// 重放规则：只有已写入 Journal 的事件才能驱动状态变更；`ActivityScheduled` 必须先落盘刷盘，
/// Engine 才允许发起对应的外部调用。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum EventKind {
    /// 运行开始，记录工作流名称与输入；输入字节按 8 KiB 阈值内联或走 blob。
    RunStarted {
        /// 工作流定义名称。
        workflow: String,
        /// 运行输入的 BLAKE3-256 摘要。
        input_digest: Digest,
        /// 输入不超过 8 KiB 时内联存储（base64），与 `input_ref` 必有其一。
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            with = "optional_base64"
        )]
        input_inline: Option<Vec<u8>>,
        /// 输入超过 8 KiB 时引用外部 blob；blob 必须先于本事件落盘并刷盘。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_ref: Option<BlobRef>,
    },
    /// 两阶段意图日志的第一阶段：调度意图。`idempotency_key` 在调度时派生并固化。
    ActivityScheduled {
        /// 工作流步骤标识符。
        step_id: StepId,
        /// 活动名称，如 `"hotel.book"`。
        name: String,
        /// 原始参数的 BLAKE3-256 摘要。
        params_digest: Digest,
        /// 原始参数不超过 8 KiB 时内联存储（base64），与 `params_ref` 必有其一。
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            with = "optional_base64"
        )]
        params_inline: Option<Vec<u8>>,
        /// 原始参数超过 8 KiB 时引用外部 blob；blob 必须先于本事件落盘并刷盘。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        params_ref: Option<BlobRef>,
        /// 由 `(run_id, step_id)` 派生的幂等键，重试时保持不变。
        idempotency_key: String,
        /// 单次执行超时时间（毫秒）。
        timeout_ms: u64,
        /// 最大尝试次数上限。
        max_attempts: u32,
    },
    /// 两阶段意图日志的第二阶段：成功结果。重放时直接复用，不再调用外部系统。
    ActivityCompleted {
        /// 完成的活动步骤标识符。
        step_id: StepId,
        /// 本次成功的尝试次数，从 1 开始。
        attempt: u32,
        /// 原始结果字节的 BLAKE3-256 摘要。
        result_digest: Digest,
        /// 原始结果不超过 8 KiB 时内联存储（base64），与 `result_ref` 必有其一。
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            with = "optional_base64"
        )]
        result_inline: Option<Vec<u8>>,
        /// 原始结果超过 8 KiB 时引用外部 blob；blob 必须先于本事件落盘并刷盘。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result_ref: Option<BlobRef>,
    },
    /// 活动失败记录；`retry_at_ms` 存在表示计划重试，为空表示终止重试。
    ActivityFailed {
        /// 失败的活动步骤标识符。
        step_id: StepId,
        /// 本次失败的尝试次数，从 1 开始。
        attempt: u32,
        /// 稳定的错误分类。
        error_class: ErrorClass,
        /// 下次重试的 Unix 时间戳（毫秒）；为空表示终止重试。
        retry_at_ms: Option<u64>,
    },
    /// 设定定时器，到期时间来自注入时钟，不使用墙钟直接推进状态。
    TimerSet {
        /// 定时器标识符。
        timer_id: TimerId,
        /// 计划触发的 Unix 时间戳（毫秒）。
        fire_at_ms: u64,
    },
    /// 定时器触发，由 Engine 在到期后写入。
    TimerFired {
        /// 到期的定时器标识符。
        timer_id: TimerId,
    },
    /// 外部信号；名称与载荷字节按 8 KiB 阈值内联或走 blob。
    SignalReceived {
        /// 信号名称，由工作流状态机解释。
        name: String,
        /// 信号载荷的 BLAKE3-256 摘要。
        payload_digest: Digest,
        /// 载荷不超过 8 KiB 时内联存储（base64），与 `payload_ref` 必有其一。
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            with = "optional_base64"
        )]
        payload_inline: Option<Vec<u8>>,
        /// 载荷超过 8 KiB 时引用外部 blob；blob 必须先于本事件落盘并刷盘。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        payload_ref: Option<BlobRef>,
    },
    /// 取消请求：由 Engine 写入并交给 Workflow::on_event，状态机决定后续命令。
    CancelRequested,
    /// 运行正常结束。
    RunCompleted {
        /// 运行最终结果的 BLAKE3-256 摘要。
        result_digest: Digest,
    },
    /// 业务失败导致的运行终止；代码升级引发的重放分歧禁止写入该事件。
    RunFailed {
        /// 稳定的错误分类。
        error_class: ErrorClass,
    },
}

/// 事件信封：所有写入 Journal 的事件的统一外层结构。
///
/// 不变式：同一 `run_id` 内 `seq` 从 0 开始严格递增 1；`ts_ms` 仅用于展示与定时器，不参与排序；
/// 事件写入 Journal 后不可修改，重放顺序只依据 `(run_id, seq)` 与文件物理位置。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub event_id: EventId,
    pub run_id: RunId,
    pub seq: u64,
    pub ts_ms: u64,
    pub schema_version: u16,
    pub kind: EventKind,
}

/// 把旧版本事件升级到当前内部表示。
///
/// v1 → v2 只涉及 `schema_version` 与新增可选字段的默认值：旧 `RunStarted` 没有输入字节，
/// 解码后 `input_inline` 与 `input_ref` 均为 `None`。函数只修改内存值，不改变原始日志字节；
/// 高于当前版本返回 `SchemaError::UnsupportedSchemaVersion`。
pub fn upgrade_event(mut event: EventEnvelope) -> Result<EventEnvelope, SchemaError> {
    match event.schema_version {
        1 => {
            event.schema_version = CURRENT_SCHEMA_VERSION;
            Ok(event)
        }
        CURRENT_SCHEMA_VERSION => Ok(event),
        other => Err(SchemaError::UnsupportedSchemaVersion(other)),
    }
}

mod optional_base64 {
    use super::*;

    pub fn serialize<S>(value: &Option<Vec<u8>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(bytes) => serializer.serialize_str(&BASE64.encode(bytes)),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Vec<u8>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = Option::<String>::deserialize(deserializer)?;
        raw.map(|s| {
            BASE64
                .decode(s)
                .map_err(|_| serde::de::Error::custom("invalid base64"))
        })
        .transpose()
    }
}
