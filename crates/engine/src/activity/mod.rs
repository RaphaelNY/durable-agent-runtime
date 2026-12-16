//! Activity 执行层：注册表、异步执行器与幂等能力分级（CONTRACTS §5）。

mod executor;
mod registry;
mod types;

pub use executor::ActivityExecutor;
pub use registry::ActivityRegistry;
pub use types::{
    Activity, ActivityContext, ActivityError, ExecuteError, Idempotency, RetryPolicy, StoredPayload,
};
