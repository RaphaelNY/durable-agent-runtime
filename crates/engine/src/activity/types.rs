//! Activity 契约、上下文、错误分类与重试策略。

use std::future::Future;

use schema::{BlobRef, ErrorClass, RunId, StepId};
use serde::Serialize;
use serde::de::DeserializeOwned;
use thiserror::Error;

use crate::blob::BlobError;

/// 活动的幂等能力分级，决定结果未知时能否自动重试（CONTRACTS §5）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Idempotency {
    /// 只读操作，无副作用，可任意自动重试。
    ReadOnly,
    /// 支持幂等键的写操作，携带同一 `idempotency_key` 可安全自动重试。
    KeyedWrite,
    /// 不支持幂等键的写操作（如任意 Shell 命令）；结果未知时必须挂起等待人工裁决。
    NonIdempotentWrite,
}

/// 单次活动执行的上下文，透传给具体工具实现。
#[derive(Debug, Clone)]
pub struct ActivityContext {
    /// 所属运行标识符。
    pub run_id: RunId,
    /// 工作流步骤标识符。
    pub step_id: StepId,
    /// 当前尝试次数，从 1 开始。
    pub attempt: u32,
    /// 派生并固化的幂等键；`KeyedWrite` 工具应透传给外部服务去重。
    pub idempotency_key: String,
    /// 单次执行超时时间（毫秒），由执行器强制。
    pub timeout_ms: u64,
}

/// 活动执行错误，按“副作用是否可能已发生”区分重试安全性。
#[derive(Debug, Clone, Error)]
pub enum ActivityError {
    /// 请求确定未发出（如连接被拒绝、DNS 失败、本地参数校验失败），可安全自动重试。
    #[error("request not sent: {0}")]
    NotSent(String),
    /// 请求可能已在远端提交但结果未知（如发送后超时、连接中断），非幂等写工具必须挂起。
    #[error("unknown outcome: {0}")]
    UnknownOutcome(String),
    /// 永久性错误（如 4xx 参数错误），自动重试无意义。
    #[error("permanent error: {0}")]
    Permanent(String),
}

impl ActivityError {
    /// 映射为 Journal 中稳定的错误分类。
    pub fn error_class(&self) -> ErrorClass {
        match self {
            Self::NotSent(_) => ErrorClass::Transient,
            Self::UnknownOutcome(_) => ErrorClass::Timeout,
            Self::Permanent(_) => ErrorClass::Permanent,
        }
    }
}

/// 活动执行器的最终返回错误。
#[derive(Debug, Error)]
pub enum ExecuteError {
    /// 非幂等写工具结果未知，已挂起；不写终止事件，等待人工裁决。
    #[error("activity suspended: {0}")]
    Suspended(ActivityError),
    /// 重试次数耗尽或遇到永久性错误，可写入终止 `ActivityFailed`。
    #[error("activity failed: {0}")]
    Failed(ActivityError),
    /// 注册表中找不到指定名称的活动。
    #[error("unknown activity: {0}")]
    UnknownActivity(String),
    /// blob 读写或校验失败。
    #[error(transparent)]
    Blob(#[from] BlobError),
}

/// 活动执行产出的载荷形态。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredPayload {
    /// 不超过 8 KiB，直接内联进事件。
    Inline(Vec<u8>),
    /// 超过 8 KiB，已先写入内容寻址 blob store。
    Blob(BlobRef),
}

/// 确定性指数退避策略（不含随机抖动，保证测试与重放可复现）。
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    /// 首次失败后的退避基数（毫秒）。
    pub base_delay_ms: u64,
    /// 单次退避上限（毫秒）。
    pub max_delay_ms: u64,
}

impl RetryPolicy {
    /// 计算第 `failed_attempt` 次失败后的等待毫秒数：`base * 2^(failed_attempt - 1)`，封顶 `max_delay_ms`。
    pub fn delay_ms(&self, failed_attempt: u32) -> u64 {
        let shift = failed_attempt.saturating_sub(1).min(20);
        self.base_delay_ms
            .saturating_mul(1u64 << shift)
            .min(self.max_delay_ms)
    }
}

/// 可注册到执行器的外部活动。
///
/// 实现约束：`KeyedWrite` 实现应将 `ctx.idempotency_key` 传给外部系统；
/// 发送请求后发生的超时或连接中断必须返回 `ActivityError::UnknownOutcome`，
/// 只有确认请求未离开本进程时才返回 `ActivityError::NotSent`。
pub trait Activity: Send + Sync + 'static {
    /// JSON 反序列化的输入类型。
    type Input: DeserializeOwned + Send;
    /// JSON 序列化的输出类型。
    type Output: Serialize + Send;

    /// 声明该活动的幂等能力。
    fn idempotency(&self) -> Idempotency;

    /// 执行外部调用；返回 `Send` future 以便执行器投入 Tokio 任务并施加超时。
    fn execute(
        &self,
        ctx: &ActivityContext,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, ActivityError>> + Send;
}
