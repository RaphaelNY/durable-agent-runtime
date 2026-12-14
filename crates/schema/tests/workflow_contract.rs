//! `Workflow`、`Command` 与 `Snapshot` 契约测试：验证 canonical JSON 状态编码的精确字节输出、
//! `BTreeMap` 插入顺序无关性与快照往返。

use std::collections::BTreeMap;

use schema::{Snapshot, canonical_state_hash};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct DemoState {
    step_counter: u64,
    labels: BTreeMap<String, String>,
}

#[test]
fn canonical_hash_ignores_btreemap_insertion_order() {
    let mut first = BTreeMap::new();
    first.insert("b".to_string(), "2".to_string());
    first.insert("a".to_string(), "1".to_string());

    let mut second = BTreeMap::new();
    second.insert("a".to_string(), "1".to_string());
    second.insert("b".to_string(), "2".to_string());

    let left = DemoState {
        step_counter: 3,
        labels: first,
    };
    let right = DemoState {
        step_counter: 3,
        labels: second,
    };

    assert_eq!(
        canonical_state_hash(&left).unwrap(),
        canonical_state_hash(&right).unwrap()
    );
}

#[test]
fn snapshot_roundtrip_preserves_state() {
    let mut labels = BTreeMap::new();
    labels.insert("city".to_string(), "shanghai".to_string());
    let state = DemoState {
        step_counter: 2,
        labels,
    };

    let bytes = state.encode_snapshot().unwrap();
    let restored = DemoState::decode_snapshot(&bytes).unwrap();
    assert_eq!(restored, state);
}

#[test]
fn canonical_encoding_sorts_map_keys() {
    let mut labels = BTreeMap::new();
    labels.insert("b".to_string(), "2".to_string());
    labels.insert("a".to_string(), "1".to_string());
    let state = DemoState {
        step_counter: 3,
        labels,
    };

    let encoded = String::from_utf8(state.encode_snapshot().unwrap()).unwrap();
    assert_eq!(
        encoded,
        "{\"labels\":{\"a\":\"1\",\"b\":\"2\"},\"step_counter\":3}"
    );
}
