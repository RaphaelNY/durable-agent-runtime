//! `schema` 线格式契约测试：验证 ULID 大小写规则、BLAKE3 官方向量、错误分类稳定字符串、
//! 可选字段向后兼容与幂等键派生规则（ADR-0006、ADR-0008）。

use schema::{
    CURRENT_SCHEMA_VERSION, Digest, ErrorClass, EventEnvelope, EventId, EventKind, IdempotencyKey,
    RunId, StepId, upgrade_event,
};

fn sample_envelope(kind: EventKind) -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::from_ulid("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
        run_id: RunId::from_ulid("01BX5ZZKBKACTAV9WEVGEMMVRZ").unwrap(),
        seq: 2,
        ts_ms: 1_700_000_000_000,
        schema_version: CURRENT_SCHEMA_VERSION,
        kind,
    }
}

#[test]
fn ulid_serializes_uppercase_and_parses_lowercase() {
    let run_id = RunId::from_ulid("01arz3ndektsv4rrffq69g5fav").unwrap();
    let json = serde_json::to_string(&run_id).unwrap();
    assert_eq!(json, "\"01ARZ3NDEKTSV4RRFFQ69G5FAV\"");

    let parsed: RunId = serde_json::from_str("\"01arz3ndektsv4rrffq69g5fav\"").unwrap();
    assert_eq!(parsed, run_id);
}

#[test]
fn error_class_uses_stable_lowercase_strings() {
    let cases = [
        (ErrorClass::Timeout, "\"timeout\""),
        (ErrorClass::Transient, "\"transient\""),
        (ErrorClass::Permanent, "\"permanent\""),
        (ErrorClass::Cancelled, "\"cancelled\""),
        (ErrorClass::Internal, "\"internal\""),
        (ErrorClass::Unknown, "\"unknown\""),
    ];
    for (class, expected) in cases {
        assert_eq!(serde_json::to_string(&class).unwrap(), expected);
        let parsed: ErrorClass = serde_json::from_str(expected).unwrap();
        assert_eq!(parsed, class);
    }
    assert!(serde_json::from_str::<ErrorClass>("\"network_error\"").is_err());
}

#[test]
fn digest_matches_blake3_official_vectors() {
    assert_eq!(
        Digest::of_bytes(b"").to_string(),
        "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
    );
    assert_eq!(
        Digest::of_bytes(b"abc").to_string(),
        "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"
    );
    assert!(serde_json::from_str::<Digest>("\"abcd\"").is_err());
    assert!(
        serde_json::from_str::<Digest>(
            "\"AF1349B9F5F9A1A6A0404DEA36DCC9499BCB25C9ADC112B7CC9A93CAE41F3262\""
        )
        .is_err()
    );
}

#[test]
fn activity_completed_encodes_inline_bytes_as_base64() {
    let envelope = sample_envelope(EventKind::ActivityCompleted {
        step_id: 1,
        attempt: 1,
        result_digest: Digest::of_bytes(b"hello"),
        result_inline: Some(b"hello".to_vec()),
        result_ref: None,
    });

    let value = serde_json::to_value(&envelope).unwrap();
    assert_eq!(value["kind"]["type"], "ActivityCompleted");
    assert_eq!(value["kind"]["result_inline"], "aGVsbG8=");
    assert!(value["kind"].get("result_ref").is_none());

    let decoded: EventEnvelope = serde_json::from_value(value).unwrap();
    assert_eq!(decoded, envelope);
}

#[test]
fn v2_signal_and_cancel_roundtrip() {
    let signal = sample_envelope(EventKind::SignalReceived {
        name: "approve".to_string(),
        payload_digest: Digest::of_bytes(b"ok"),
        payload_inline: Some(b"ok".to_vec()),
        payload_ref: None,
    });
    let value = serde_json::to_value(&signal).unwrap();
    assert_eq!(value["schema_version"], 2);
    assert_eq!(value["kind"]["type"], "SignalReceived");
    assert_eq!(value["kind"]["payload_inline"], "b2s=");
    let decoded: EventEnvelope = serde_json::from_value(value).unwrap();
    assert_eq!(decoded, signal);

    let cancel = sample_envelope(EventKind::CancelRequested);
    let value = serde_json::to_value(&cancel).unwrap();
    assert_eq!(value["kind"]["type"], "CancelRequested");
    let decoded: EventEnvelope = serde_json::from_value(value).unwrap();
    assert_eq!(decoded, cancel);
}

#[test]
fn v1_run_started_upgrades_without_input_bytes() {
    let legacy = serde_json::json!({
        "event_id": "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "run_id": "01BX5ZZKBKACTAV9WEVGEMMVRZ",
        "seq": 0,
        "ts_ms": 1700000000000u64,
        "schema_version": 1,
        "kind": {
            "type": "RunStarted",
            "workflow": "legacy",
            "input_digest": Digest::of_bytes(b"legacy-input").to_string()
        }
    });
    let decoded: EventEnvelope = serde_json::from_value(legacy).unwrap();
    assert_eq!(decoded.schema_version, 1);
    let upgraded = upgrade_event(decoded).unwrap();
    assert_eq!(upgraded.schema_version, CURRENT_SCHEMA_VERSION);
    match upgraded.kind {
        EventKind::RunStarted {
            input_inline,
            input_ref,
            ..
        } => {
            assert!(input_inline.is_none());
            assert!(input_ref.is_none());
        }
        other => panic!("unexpected kind: {other:?}"),
    }
}

#[test]
fn older_event_without_optional_inline_fields_still_decodes() {
    let legacy = serde_json::json!({
        "event_id": "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "run_id": "01BX5ZZKBKACTAV9WEVGEMMVRZ",
        "seq": 2,
        "ts_ms": 1700000000000u64,
        "schema_version": 1,
        "kind": {
            "type": "ActivityCompleted",
            "step_id": 1,
            "attempt": 1,
            "result_digest": Digest::of_bytes(b"hello").to_string(),
            "result_ref": { "digest": Digest::of_bytes(b"hello").to_string(), "size": 5 }
        }
    });

    let decoded: EventEnvelope = serde_json::from_value(legacy).unwrap();
    match decoded.kind {
        EventKind::ActivityCompleted {
            result_inline,
            result_ref,
            ..
        } => {
            assert!(result_inline.is_none());
            assert_eq!(result_ref.unwrap().size, 5);
        }
        other => panic!("unexpected kind: {other:?}"),
    }
}

#[test]
fn idempotency_key_is_stable_per_step_and_independent_of_attempt() {
    let run_id = RunId::from_ulid("01BX5ZZKBKACTAV9WEVGEMMVRZ").unwrap();
    let step: StepId = 7;
    let first = IdempotencyKey::derive(run_id, step);
    let retry = IdempotencyKey::derive(run_id, step);
    let other_step = IdempotencyKey::derive(run_id, 8);

    assert_eq!(first, retry);
    assert_ne!(first, other_step);
    assert_eq!(first.as_str().len(), 64);
}
