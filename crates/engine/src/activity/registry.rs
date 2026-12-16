//! 按名称分发的 Activity 注册表。

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use super::types::{Activity, ActivityContext, ActivityError, Idempotency};

pub(super) type BoxedActivityFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<u8>, ActivityError>> + Send + 'a>>;

/// 擦除输入/输出具体类型的活动接口，用于注册表动态分发。
pub(super) trait ErasedActivity: Send + Sync {
    fn idempotency(&self) -> Idempotency;
    fn execute_boxed<'a>(
        &'a self,
        ctx: &'a ActivityContext,
        input: &[u8],
    ) -> BoxedActivityFuture<'a>;
}

struct Adapter<A: Activity>(A);

impl<A: Activity> ErasedActivity for Adapter<A> {
    fn idempotency(&self) -> Idempotency {
        self.0.idempotency()
    }

    fn execute_boxed<'a>(
        &'a self,
        ctx: &'a ActivityContext,
        input: &[u8],
    ) -> BoxedActivityFuture<'a> {
        let parsed = serde_json::from_slice::<A::Input>(input)
            .map_err(|e| ActivityError::Permanent(format!("invalid activity input: {e}")));
        Box::pin(async move {
            let input = parsed?;
            let output = self.0.execute(ctx, input).await?;
            serde_json::to_vec(&output)
                .map_err(|e| ActivityError::Permanent(format!("invalid activity output: {e}")))
        })
    }
}

/// 活动名称到实现的注册表；注册后只读共享，供多个执行并发查询。
#[derive(Default)]
pub struct ActivityRegistry {
    activities: HashMap<String, Arc<dyn ErasedActivity>>,
}

impl ActivityRegistry {
    /// 创建空注册表。
    pub fn new() -> Self {
        Self::default()
    }

    /// 以名称注册活动实现；同名重复注册会覆盖旧实现。
    pub fn register<A: Activity>(&mut self, name: impl Into<String>, activity: A) {
        self.activities
            .insert(name.into(), Arc::new(Adapter(activity)));
    }

    /// 查询指定名称活动的幂等能力；未注册返回 `None`。
    pub fn idempotency_of(&self, name: &str) -> Option<Idempotency> {
        self.activities.get(name).map(|a| a.idempotency())
    }

    pub(super) fn get(&self, name: &str) -> Option<&Arc<dyn ErasedActivity>> {
        self.activities.get(name)
    }
}
