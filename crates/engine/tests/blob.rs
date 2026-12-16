//! 内容寻址 BlobStore 测试：验证目录布局、put/get 往返、内容去重、缺失与篡改检测（ADR-0008）。

use std::fs;

use engine::blob::{BlobError, BlobStore};
use schema::Digest;

#[test]
fn put_and_get_roundtrip_uses_sharded_layout() {
    let dir = tempfile::tempdir().unwrap();
    let store = BlobStore::new(dir.path().join("blobs")).unwrap();
    let payload = vec![b'x'; 16 * 1024];

    let blob_ref = store.put(&payload).unwrap();
    assert_eq!(blob_ref.digest, Digest::of_bytes(&payload));
    assert_eq!(blob_ref.size, payload.len() as u64);

    let hex = blob_ref.digest.to_string();
    let expected_path = dir
        .path()
        .join("blobs")
        .join("blake3")
        .join(&hex[0..2])
        .join(&hex[2..4])
        .join(&hex);
    assert!(expected_path.is_file());
    assert_eq!(store.get(&blob_ref).unwrap(), payload);
}

#[test]
fn repeated_put_deduplicates_and_leaves_no_temp_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("blobs");
    let store = BlobStore::new(&root).unwrap();
    let payload = b"duplicate tool output".to_vec();

    let first = store.put(&payload).unwrap();
    let second = store.put(&payload).unwrap();
    assert_eq!(first, second);
    assert_eq!(fs::read_dir(root.join("tmp")).unwrap().count(), 0);
}

#[test]
fn missing_blob_returns_missing_error() {
    let dir = tempfile::tempdir().unwrap();
    let store = BlobStore::new(dir.path().join("blobs")).unwrap();
    let blob_ref = schema::BlobRef {
        digest: Digest::of_bytes(b"never-written"),
        size: 12,
    };

    assert!(matches!(
        store.get(&blob_ref).unwrap_err(),
        BlobError::Missing(_)
    ));
}

#[test]
fn tampered_blob_is_detected_by_digest() {
    let dir = tempfile::tempdir().unwrap();
    let store = BlobStore::new(dir.path().join("blobs")).unwrap();
    let payload = b"original-output".to_vec();
    let blob_ref = store.put(&payload).unwrap();

    let path = store.path_for(&blob_ref.digest);
    fs::write(&path, b"tampered-output").unwrap();

    assert!(matches!(
        store.get(&blob_ref).unwrap_err(),
        BlobError::Corrupt { .. }
    ));
}

#[test]
fn concurrent_put_of_same_payload_is_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let store = std::sync::Arc::new(BlobStore::new(dir.path().join("blobs")).unwrap());
    let payload = vec![b'z'; 64 * 1024];

    let handles: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            let payload = payload.clone();
            std::thread::spawn(move || store.put(&payload).unwrap())
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();

    for blob_ref in &results {
        assert_eq!(blob_ref, &results[0]);
    }
    assert_eq!(store.get(&results[0]).unwrap(), payload);
    assert_eq!(
        fs::read_dir(dir.path().join("blobs").join("tmp"))
            .unwrap()
            .count(),
        0
    );
}
