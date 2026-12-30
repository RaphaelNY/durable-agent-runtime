//! 全局共享的事件模型与线格式定义。
//!
//! - **职责**：定义 `engine` 与 `memory` 共同依赖的事件信封、事件载荷、标识符与摘要算法。
//! - **状态**：纯数据类型与纯函数编码，不保存运行时状态，不读取时钟、环境变量或文件系统。
//! - **线格式**：JSON；`EventKind` 以 `"type"` 字段作为内部标签；摘要固定使用 BLAKE3-256。
//! - **演进规则**：不影响重放语义的可选字段可缺省解析；改语义、加必填字段或新增事件类型必须升 `schema_version`。
//! - **模块划分**：`id`（标识符）、`digest`（摘要与幂等键）、`event`（事件线格式）、`workflow`（状态机契约）。

mod digest;
mod event;
mod id;
mod workflow;

pub use digest::{BlobRef, Digest, IdempotencyKey};
pub use event::{CURRENT_SCHEMA_VERSION, ErrorClass, EventEnvelope, EventKind, upgrade_event};
pub use id::{EventId, RunId, StepId, TimerId};
pub use workflow::{Command, Snapshot, Workflow, WorkflowError, canonical_state_hash};

use thiserror::Error;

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
    /// 事件 `schema_version` 高于当前实现支持的版本。
    #[error("unsupported event schema version: {0}")]
    UnsupportedSchemaVersion(u16),
}
