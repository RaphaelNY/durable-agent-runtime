//! 全局共享的事件模型与线格式定义。
//!
//! - **职责**：定义 `engine` 与 `memory` 共同依赖的事件信封、事件载荷、标识符与摘要算法。
//! - **状态**：纯数据类型与纯函数编码，不保存运行时状态，不读取时钟、环境变量或文件系统。
//! - **线格式**：JSON；`EventKind` 以 `"type"` 字段作为内部标签；摘要固定使用 BLAKE3-256。
//! - **演进规则**：不影响重放语义的可选字段可缺省解析；改语义、加必填字段或新增事件类型必须升 `schema_version`。

mod workflow;

pub use workflow::{Command, Snapshot, Workflow, WorkflowError, canonical_state_hash};

use std::fmt;
use std::str::FromStr;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;
use ulid::Ulid;

/// 工作流步骤标识符，由状态机内的确定性计数器分配。
///
/// 同一 run 内递增；重试复用同一 `StepId`，因此它是幂等键的输入之一。
pub type StepId = u64;

/// 定时器标识符，由工作流状态机分配，配合 `TimerSet` / `TimerFired` 推进时间。
pub type TimerId = u64;

/// 标识符、摘要与状态快照解析错误。
#[derive(Debug, Error)]
pub enum SchemaError {
    /// ULID 字符串长度或字符非法。
    #[error("invalid ULID: {0}")]
    Ulid(#[from] ulid::DecodeError),
    /// 摘要长度偏离 64 位，或包含大写及非十六进制字符。
    #[error("digest must be 64 lowercase hex characters")]
    InvalidDigest,
    /// 状态快照 JSON 序列化或反序列化失败。
    #[error("snapshot codec error: {0}")]
    Codec(#[from] serde_json::Error),
}

macro_rules! ulid_id {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        ///
        /// 线格式为 26 字符大写 Crockford base32 字符串，读取时兼容小写；解析失败返回 `SchemaError::Ulid`。
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub struct $name(Ulid);

        impl $name {
            /// 生成新的 ULID 标识符。调用方负责在首次写入事件前确定归属。
            pub fn new() -> Self {
                Self(Ulid::new())
            }

            /// 从 26 字符 ULID 字符串解析，大小写不敏感。
            pub fn from_ulid(value: &str) -> Result<Self, SchemaError> {
                Ok(Self(Ulid::from_string(value)?))
            }

            /// 返回 16 字节二进制表示，供幂等键等定长字节编码使用。
            pub fn to_bytes(self) -> [u8; 16] {
                self.0.to_bytes()
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                serializer.serialize_str(&self.0.to_string())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let raw = String::deserialize(deserializer)?;
                Self::from_ulid(&raw).map_err(serde::de::Error::custom)
            }
        }
    };
}

ulid_id!(
    EventId,
    "全局唯一事件标识符。\n\n写入 Journal 时生成一次，重放只读取历史值，绝不重新生成；不参与重放排序，排序只认 `(run_id, seq)`。"
);
ulid_id!(
    RunId,
    "工作流运行实例标识符。\n\n在 `RunStarted` 时确定，恢复时从事件读取；同一 run 的事件序号与幂等键都绑定到该标识符。"
);

/// 内容摘要，固定为 BLAKE3-256（32 字节）。
///
/// 线格式为 64 字符小写十六进制；反序列化拒绝大写或非法长度，保证同一内容只有唯一字符串表示。
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Digest([u8; 32]);

impl Digest {
    /// 计算任意字节切片的 BLAKE3-256 摘要。
    pub fn of_bytes(bytes: &[u8]) -> Self {
        Self(*blake3::hash(bytes).as_bytes())
    }

    /// 返回 32 字节原始摘要。
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl FromStr for Digest {
    type Err = SchemaError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        if raw.len() != 64
            || !raw
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(SchemaError::InvalidDigest);
        }
        let mut out = [0u8; 32];
        // 前置校验已保证长度为 64 且全为小写十六进制字符，这里不会失败。
        for (i, chunk) in raw.as_bytes().chunks_exact(2).enumerate() {
            let hi = (chunk[0] as char).to_digit(16).unwrap() as u8;
            let lo = (chunk[1] as char).to_digit(16).unwrap() as u8;
            out[i] = (hi << 4) | lo;
        }
        Ok(Self(out))
    }
}

impl Serialize for Digest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Digest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        raw.parse().map_err(serde::de::Error::custom)
    }
}

/// 活动调用的幂等键，线格式为 64 字符小写十六进制字符串。
///
/// 由 `(run_id, step_id)` 确定性派生；同一逻辑步骤的重试与崩溃恢复复用同一键，外部系统据此去重。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotencyKey(String);

impl IdempotencyKey {
    /// 按 `BLAKE3(run_id_bytes || 0x00 || step_id_le_bytes)` 计算幂等键。
    ///
    /// `0x00` 分隔符消除变长拼接歧义；`step_id` 使用小端定长编码。重复调用结果相同，且不包含重试次数。
    pub fn derive(run_id: RunId, step_id: StepId) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&run_id.to_bytes());
        hasher.update(&[0x00]);
        hasher.update(&step_id.to_le_bytes());
        Self(hasher.finalize().to_hex().to_string())
    }

    /// 返回十六进制字符串引用，用于写入 `EventKind::ActivityScheduled`。
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// 大载荷的内容寻址引用，指向 Journal 之外的 blob 文件。
///
/// 重放时由 Engine 读取 blob，并按 `size` 与 `digest` 校验内容完整性后再交给工作流状态机。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    /// 原始未编码字节的 BLAKE3-256 摘要。
    pub digest: Digest,
    /// 原始未编码字节的字节数。
    pub size: u64,
}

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
    /// 运行开始，记录工作流名称与输入摘要。
    RunStarted {
        /// 工作流定义名称。
        workflow: String,
        /// 运行输入的 BLAKE3-256 摘要。
        input_digest: Digest,
    },
    /// 两阶段意图日志的第一阶段：调度意图。`idempotency_key` 在调度时派生并固化。
    ActivityScheduled {
        /// 工作流步骤标识符。
        step_id: StepId,
        /// 活动名称，如 `"hotel.book"`。
        name: String,
        /// 原始参数的 BLAKE3-256 摘要。
        params_digest: Digest,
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
