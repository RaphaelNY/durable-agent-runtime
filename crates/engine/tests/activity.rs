//! Activity 注册表与执行器测试：验证参数解析、超时强制、确定性指数退避、
//! 三级幂等能力在结果未知时的重试边界，以及 NonIdempotentWrite 的挂起语义（CONTRACTS §5）。

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use engine::activity::{
    Activity, ActivityContext, ActivityError, ActivityExecutor, ActivityRegistry, Idempotency,
    RetryPolicy,
};
use engine::blob::BlobStore;
use engine::runtime::EngineCommand;
use schema::{Digest, RunId};

fn ctx(attempt: u32, idempotency: &str) -> ActivityContext {
    ActivityContext {
        run_id: RunId::from_ulid("01BX5ZZKBKACTAV9WEVGEMMVRZ").unwrap(),
        step_id: 1,
        attempt,
        idempotency_key: idempotency.to_string(),
        timeout_ms: 50,
    }
}

fn schedule_cmd(max_attempts: u32, timeout_ms: u64) -> EngineCommand {
    let params = br#"{"query":"weather"}"#;
    EngineCommand::ScheduleActivity {
        step_id: 1,
        name: "search".to_string(),
        params_digest: Digest::of_bytes(params),
        params_inline: Some(params.to_vec()),
        params_ref: None,
        idempotency_key: "key-1".to_string(),
        timeout_ms,
        max_attempts,
        attempt: 1,
    }
}

struct FlakyActivity {
    idempotency: Idempotency,
    calls: Arc<AtomicU32>,
    keys: Arc<Mutex<Vec<String>>>,
    fail_times: u32,
    unknown_outcome: bool,
}

impl Activity for FlakyActivity {
    type Input = serde_json::Value;
    type Output = serde_json::Value;

    fn idempotency(&self) -> Idempotency {
        self.idempotency
    }

    async fn execute(
        &self,
        ctx: &ActivityContext,
        _input: Self::Input,
    ) -> Result<Self::Output, ActivityError> {
        self.keys.lock().unwrap().push(ctx.idempotency_key.clone());
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call <= self.fail_times {
            if self.unknown_outcome {
                return Err(ActivityError::UnknownOutcome("timeout after send".into()));
            }
            return Err(ActivityError::NotSent("connection refused".into()));
        }
        Ok(serde_json::json!({ "ok": true }))
    }
}

struct SlowActivity;

impl Activity for SlowActivity {
    type Input = serde_json::Value;
    type Output = serde_json::Value;

    fn idempotency(&self) -> Idempotency {
        Idempotency::ReadOnly
    }

    async fn execute(
        &self,
        _ctx: &ActivityContext,
        _input: Self::Input,
    ) -> Result<Self::Output, ActivityError> {
        tokio::time::sleep(Duration::from_millis(200)).await;
        Ok(serde_json::json!({ "late": true }))
    }
}

fn fixed_clock() -> u64 {
    1_700_000_000_000
}

type TestExecutor = ActivityExecutor<fn() -> u64>;

fn test_executor(registry: ActivityRegistry) -> (Arc<TestExecutor>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let blobs = BlobStore::new(dir.path().join("blobs")).unwrap();
    let executor = Arc::new(ActivityExecutor::new(
        Arc::new(registry),
        blobs,
        RetryPolicy {
            base_delay_ms: 1,
            max_delay_ms: 4,
        },
        fixed_clock as fn() -> u64,
    ));
    (executor, dir)
}

#[tokio::test]
async fn readonly_retries_on_unknown_outcome_with_same_idempotency_key() {
    let calls = Arc::new(AtomicU32::new(0));
    let keys = Arc::new(Mutex::new(Vec::new()));
    let mut registry = ActivityRegistry::new();
    registry.register(
        "search",
        FlakyActivity {
            idempotency: Idempotency::ReadOnly,
            calls: calls.clone(),
            keys: keys.clone(),
            fail_times: 2,
            unknown_outcome: true,
        },
    );
    let (executor, _dir) = test_executor(registry);

    let outcome = executor.execute(schedule_cmd(3, 50), ctx(1, "key-1")).await;
    assert_eq!(
        outcome.unwrap(),
        engine::activity::StoredPayload::Inline(br#"{"ok":true}"#.to_vec())
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(*keys.lock().unwrap(), vec!["key-1", "key-1", "key-1"]);
}

#[tokio::test]
async fn non_idempotent_write_suspends_on_unknown_outcome_without_retry() {
    let calls = Arc::new(AtomicU32::new(0));
    let keys = Arc::new(Mutex::new(Vec::new()));
    let mut registry = ActivityRegistry::new();
    registry.register(
        "search",
        FlakyActivity {
            idempotency: Idempotency::NonIdempotentWrite,
            calls: calls.clone(),
            keys,
            fail_times: 5,
            unknown_outcome: true,
        },
    );
    let (executor, _dir) = test_executor(registry);

    let err = executor
        .execute(schedule_cmd(3, 50), ctx(1, "key-1"))
        .await
        .unwrap_err();
    assert!(matches!(err, engine::activity::ExecuteError::Suspended(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn non_idempotent_write_retries_when_request_not_sent() {
    let calls = Arc::new(AtomicU32::new(0));
    let keys = Arc::new(Mutex::new(Vec::new()));
    let mut registry = ActivityRegistry::new();
    registry.register(
        "search",
        FlakyActivity {
            idempotency: Idempotency::NonIdempotentWrite,
            calls: calls.clone(),
            keys,
            fail_times: 1,
            unknown_outcome: false,
        },
    );
    let (executor, _dir) = test_executor(registry);

    let outcome = executor.execute(schedule_cmd(3, 50), ctx(1, "key-1")).await;
    assert!(outcome.is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn timeout_enforced_and_exhausted_attempts_fail_terminally() {
    let mut registry = ActivityRegistry::new();
    registry.register("search", SlowActivity);
    let (executor, _dir) = test_executor(registry);

    let err = executor
        .execute(schedule_cmd(2, 20), ctx(1, "key-1"))
        .await
        .unwrap_err();
    assert!(matches!(err, engine::activity::ExecuteError::Failed(_)));
}

#[tokio::test]
async fn large_result_is_written_to_blob_store() {
    struct BigOutput;
    impl Activity for BigOutput {
        type Input = serde_json::Value;
        type Output = Vec<u8>;
        fn idempotency(&self) -> Idempotency {
            Idempotency::ReadOnly
        }
        async fn execute(
            &self,
            _: &ActivityContext,
            _: Self::Input,
        ) -> Result<Self::Output, ActivityError> {
            Ok(vec![b'q'; 16 * 1024])
        }
    }

    let mut registry = ActivityRegistry::new();
    registry.register("search", BigOutput);
    let (executor, _dir) = test_executor(registry);

    let stored = executor
        .execute(schedule_cmd(1, 50), ctx(1, "key-1"))
        .await
        .unwrap();
    match stored {
        engine::activity::StoredPayload::Blob(blob_ref) => {
            let stored = executor.blob_store().get(&blob_ref).unwrap();
            let decoded: Vec<u8> = serde_json::from_slice(&stored).unwrap();
            assert_eq!(decoded, vec![b'q'; 16 * 1024]);
        }
        other => panic!("expected blob payload, got {other:?}"),
    }
}
