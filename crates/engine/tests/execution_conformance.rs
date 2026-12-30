//! Execution API conformance suite v0：同一套断言分别运行在内存适配器与 durable 适配器上
//! （ADR-0004 §3、CONTRACTS §5）。

use std::path::Path;
use std::sync::Arc;

use engine::activity::{ActivityExecutor, ActivityRegistry, RetryPolicy};
use engine::blob::BlobStore;
use engine::durable::DurableRuntime;
use execution::MemoryRuntime;
use execution::conformance;

type TestClock = fn() -> u64;

fn fixed_clock() -> u64 {
    1_700_000_000_000
}

fn durable_backend(dir: &Path) -> DurableRuntime<TestClock> {
    let blobs = BlobStore::new(dir.join("blobs")).unwrap();
    let executor = Arc::new(ActivityExecutor::new(
        Arc::new(ActivityRegistry::new()),
        blobs,
        RetryPolicy {
            base_delay_ms: 1,
            max_delay_ms: 4,
        },
        fixed_clock as TestClock,
    ));
    DurableRuntime::open(
        dir,
        conformance::catalog(),
        executor,
        fixed_clock as TestClock,
    )
    .unwrap()
}

#[tokio::test]
async fn memory_adapter_passes_conformance_suite_v0() {
    let backend = MemoryRuntime::new(conformance::catalog());
    conformance::run_suite(&backend).await;
}

#[tokio::test]
async fn durable_adapter_passes_conformance_suite_v0() {
    let dir = tempfile::tempdir().unwrap();
    let backend = durable_backend(dir.path());
    conformance::run_suite(&backend).await;
}
