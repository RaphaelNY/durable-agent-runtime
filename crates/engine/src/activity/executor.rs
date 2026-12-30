//! 活动执行器：参数解析、超时强制、按幂等能力分级的重试与退避。

use std::sync::Arc;
use std::time::Duration;

use schema::BlobRef;

use super::registry::ActivityRegistry;
use super::types::{
    ActivityContext, ActivityError, ExecuteError, Idempotency, RetryPolicy, StoredPayload,
};
use crate::blob::BlobStore;
use crate::runtime::EngineCommand;
use crate::test_hooks::crash_point;

/// 活动执行器；持有只读注册表与 blob store，可在多个 Tokio 任务间共享。
pub struct ActivityExecutor<C> {
    registry: Arc<ActivityRegistry>,
    blobs: BlobStore,
    retry_policy: RetryPolicy,
    clock: C,
}

impl<C> ActivityExecutor<C>
where
    C: Fn() -> u64 + Send + Sync,
{
    /// 创建活动执行器；`clock` 用于计算可重试失败的下次重试时间戳。
    pub fn new(
        registry: Arc<ActivityRegistry>,
        blobs: BlobStore,
        retry_policy: RetryPolicy,
        clock: C,
    ) -> Self {
        Self {
            registry,
            blobs,
            retry_policy,
            clock,
        }
    }

    /// 返回底层 blob store 引用，供运行循环复用同一存储。
    pub fn blob_store(&self) -> &BlobStore {
        &self.blobs
    }

    /// 返回注入时钟的下次重试时间戳（当前时间 + 退避毫秒数）。
    pub fn next_retry_at_ms(&self, failed_attempt: u32) -> u64 {
        (self.clock)() + self.retry_policy.delay_ms(failed_attempt)
    }

    /// 执行一次完整的多尝试调用，直到成功、终止失败或非幂等写挂起。
    ///
    /// 崩溃语义：每次返回给上层的结果都应先写入 Journal 再推进状态；
    /// 本函数不直接写 Journal，保持单次执行与持久化解耦。
    pub async fn execute(
        &self,
        cmd: EngineCommand,
        mut ctx: ActivityContext,
    ) -> Result<StoredPayload, ExecuteError> {
        let EngineCommand::ScheduleActivity {
            name,
            params_inline,
            params_ref,
            timeout_ms,
            max_attempts,
            ..
        } = cmd
        else {
            return Err(ExecuteError::Failed(ActivityError::Permanent(
                "executor requires ScheduleActivity command".to_string(),
            )));
        };

        let activity = self
            .registry
            .get(&name)
            .ok_or_else(|| ExecuteError::UnknownActivity(name.clone()))?;
        let idempotency = activity.idempotency();

        let params = match (params_inline, params_ref) {
            (Some(bytes), None) => bytes,
            (None, Some(blob_ref)) => self.blobs.get(&blob_ref)?,
            _ => {
                return Err(ExecuteError::Failed(ActivityError::Permanent(
                    "params_inline and params_ref must be mutually exclusive".to_string(),
                )));
            }
        };

        loop {
            ctx.timeout_ms = timeout_ms;
            let attempt = ctx.attempt;
            crash_point("activity_attempt_before_execute");
            let outcome = tokio::time::timeout(
                Duration::from_millis(timeout_ms),
                activity.execute_boxed(&ctx, &params),
            )
            .await;

            match outcome {
                Ok(Ok(bytes)) => {
                    return if bytes.len() <= 8 * 1024 {
                        Ok(StoredPayload::Inline(bytes))
                    } else {
                        let blob_ref = self.blobs.put(&bytes)?;
                        crash_point("result_blob_before_return");
                        Ok(StoredPayload::Blob(blob_ref))
                    };
                }
                Ok(Err(err @ ActivityError::Permanent(_))) => {
                    return Err(ExecuteError::Failed(err));
                }
                Ok(Err(err @ ActivityError::NotSent(_))) => {
                    // 请求未离开本进程，对任何幂等等级都可安全重试。
                    if attempt >= max_attempts {
                        crash_point("activity_exhausted_before_failed_result");
                        return Err(ExecuteError::Failed(err));
                    }
                }
                Ok(Err(err @ ActivityError::UnknownOutcome(_))) => {
                    if idempotency == Idempotency::NonIdempotentWrite {
                        crash_point("activity_suspended_before_return");
                        return Err(ExecuteError::Suspended(err));
                    }
                    if attempt >= max_attempts {
                        crash_point("activity_exhausted_before_failed_result");
                        return Err(ExecuteError::Failed(err));
                    }
                }
                Err(_) => {
                    let err =
                        ActivityError::UnknownOutcome(format!("timed out after {timeout_ms}ms"));
                    if idempotency == Idempotency::NonIdempotentWrite {
                        crash_point("activity_suspended_before_return");
                        return Err(ExecuteError::Suspended(err));
                    }
                    if attempt >= max_attempts {
                        crash_point("activity_exhausted_before_failed_result");
                        return Err(ExecuteError::Failed(err));
                    }
                    crash_point("activity_timeout_before_retry");
                }
            }

            crash_point("activity_retry_backoff_before_sleep");
            tokio::time::sleep(Duration::from_millis(self.retry_policy.delay_ms(attempt))).await;
            crash_point("activity_retry_backoff_after_sleep");
            ctx.attempt += 1;
        }
    }

    /// 判断一个崩溃恢复出的未完成调度是否允许自动重发。
    ///
    /// 进程崩溃会切断所有在途请求；`NonIdempotentWrite` 无法区分崩溃前是否已提交，必须挂起等待人工裁决。
    pub fn can_auto_resume(&self, name: &str) -> Result<bool, ExecuteError> {
        let activity = self
            .registry
            .get(name)
            .ok_or_else(|| ExecuteError::UnknownActivity(name.to_string()))?;
        Ok(activity.idempotency() != Idempotency::NonIdempotentWrite)
    }

    /// 构造大参数的 blob 引用辅助函数，供调度侧在写入 `ActivityScheduled` 前调用。
    pub fn put_params(&self, params: &[u8]) -> Result<Option<BlobRef>, ExecuteError> {
        if params.len() <= 8 * 1024 {
            Ok(None)
        } else {
            self.blobs.put(params).map(Some).map_err(Into::into)
        }
    }
}
