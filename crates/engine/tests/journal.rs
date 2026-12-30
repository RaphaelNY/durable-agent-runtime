//! Journal 正常读写与崩溃恢复测试：覆盖 CP1（写入前崩溃）、CP2（撕裂尾部截断）、
//! CP3（刷盘前完整/缺失分支）、CP4（调度落盘后崩溃）、中间损坏拒绝与 64 KiB 上限（ADR-0007、ADR-0010）。

mod common;

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use common::{envelope, run_a, run_b};
use engine::journal::{Journal, JournalError, MAX_RECORD_BYTES};
use schema::{CURRENT_SCHEMA_VERSION, Digest, EventEnvelope, EventId, EventKind};

fn encode_line(event: &EventEnvelope) -> Vec<u8> {
    let json = serde_json::to_vec(event).unwrap();
    let crc = crc32fast::hash(&json);
    let mut line = format!("{crc:08x} ").into_bytes();
    line.extend_from_slice(&json);
    line.push(b'\n');
    line
}

fn read_raw(path: &Path) -> Vec<u8> {
    fs::read(path).unwrap()
}

#[test]
fn create_append_and_reopen_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");

    let mut journal = Journal::create(&path).unwrap();
    let pos0 = journal.append(&envelope(run_a(), 0)).unwrap();
    let pos1 = journal.append(&envelope(run_a(), 1)).unwrap();
    let pos2 = journal.append(&envelope(run_b(), 0)).unwrap();

    assert_eq!(pos0.segment_id, 0);
    assert!(pos0.offset < pos1.offset && pos1.offset < pos2.offset);
    assert_eq!(
        pos2.offset as usize,
        fs::metadata(&path).unwrap().len() as usize
    );

    let raw = read_raw(&path);
    let first_line = raw.split(|b| *b == b'\n').next().unwrap();
    let header_json = std::str::from_utf8(&first_line[9..]).unwrap();
    assert_eq!(
        header_json,
        "{\"record_type\":\"header\",\"magic\":\"DARJNL01\",\"format_version\":1}"
    );

    let journal = Journal::open(&path).unwrap();
    let events = journal.read_events().unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(journal.next_seq(run_a()), 2);
    assert_eq!(journal.next_seq(run_b()), 1);
    assert_eq!(journal.position(), pos2);
}

#[tokio::test]
async fn journal_runs_on_spawn_blocking() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let journal = tokio::task::spawn_blocking(move || {
        let mut journal = Journal::create(path).unwrap();
        journal.append(&envelope(run_a(), 0)).unwrap();
        journal
    })
    .await
    .unwrap();

    let shared = std::sync::Arc::new(std::sync::Mutex::new(journal));
    let writer = shared.clone();
    tokio::task::spawn_blocking(move || {
        writer
            .lock()
            .unwrap()
            .append(&envelope(run_a(), 1))
            .unwrap();
    })
    .await
    .unwrap();

    let journal = shared.lock().unwrap();
    assert_eq!(journal.read_events().unwrap().len(), 2);
}

#[test]
fn append_rejects_seq_gap() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();

    let err = journal.append(&envelope(run_a(), 2)).unwrap_err();
    assert!(matches!(
        err,
        JournalError::SeqMismatch {
            expected: 1,
            actual: 2,
            ..
        }
    ));
}

#[test]
fn cp2_torn_tail_is_truncated_and_seq_reused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");

    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();
    let valid_end = journal.append(&envelope(run_a(), 1)).unwrap().offset;

    let torn = encode_line(&envelope(run_a(), 2));
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&torn[..torn.len() / 2]).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let mut journal = Journal::open(&path).unwrap();
    assert_eq!(journal.position().offset, valid_end);
    assert_eq!(fs::metadata(&path).unwrap().len(), valid_end);
    assert_eq!(journal.read_events().unwrap().len(), 2);
    assert_eq!(journal.next_seq(run_a()), 2);

    journal.append(&envelope(run_a(), 2)).unwrap();
    let reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.read_events().unwrap().len(), 3);
}

#[test]
fn cp3_tail_missing_or_complete_both_recover() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");

    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();
    let end_seq0 = journal.position().offset;

    // 完整尾部：模拟写入页缓存但尚未刷盘时进程终止，页缓存仍在，记录应完整恢复。
    journal.append(&envelope(run_a(), 1)).unwrap();
    let complete = Journal::open(&path).unwrap();
    assert_eq!(complete.read_events().unwrap().len(), 2);
    assert_eq!(complete.next_seq(run_a()), 2);

    // 缺失尾部：模拟掉电丢失未刷盘脏页，日志回退到 seq 0 末尾。
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(end_seq0)
        .unwrap();
    let missing = Journal::open(&path).unwrap();
    assert_eq!(missing.read_events().unwrap().len(), 1);
    assert_eq!(missing.next_seq(run_a()), 1);
}

#[test]
fn middle_corruption_is_rejected_without_truncating() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");

    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();
    let second = journal.append(&envelope(run_a(), 1)).unwrap();
    journal.append(&envelope(run_a(), 2)).unwrap();

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.seek(SeekFrom::Start(second.offset - 12)).unwrap();
    file.write_all(b"XXXXX").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let corrupted = read_raw(&path);

    let err = Journal::open(&path).unwrap_err();
    assert!(matches!(err, JournalError::Corruption { .. }));
    assert_eq!(read_raw(&path), corrupted);
}

#[test]
fn blank_line_and_bad_header_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");

    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();
    journal.append(&envelope(run_a(), 1)).unwrap();
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(b"\n").unwrap();
    file.write_all(&encode_line(&envelope(run_a(), 2))).unwrap();
    drop(file);

    assert!(matches!(
        Journal::open(&path).unwrap_err(),
        JournalError::Corruption { .. }
    ));

    let bad = dir.path().join("bad.jsonl");
    fs::write(
        &bad,
        b"00000000 {\"record_type\":\"header\",\"magic\":\"WRONG\",\"format_version\":1}\n",
    )
    .unwrap();
    assert!(matches!(
        Journal::open(&bad).unwrap_err(),
        JournalError::InvalidHeader(_)
    ));
}

#[test]
fn oversized_record_is_rejected_without_writing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();
    let before = read_raw(&path);

    let mut big = envelope(run_a(), 1);
    big.kind = EventKind::ActivityCompleted {
        step_id: 1,
        attempt: 1,
        result_digest: Digest::of_bytes(&vec![b'x'; MAX_RECORD_BYTES]),
        result_inline: Some(vec![b'x'; MAX_RECORD_BYTES]),
        result_ref: None,
    };

    assert!(matches!(
        journal.append(&big).unwrap_err(),
        JournalError::RecordTooLarge { .. }
    ));
    assert_eq!(read_raw(&path), before);
}

#[test]
fn v1_event_is_upgraded_on_read_and_readonly_scan_does_not_truncate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let journal = Journal::create(&path).unwrap();
    drop(journal);

    let legacy = EventEnvelope {
        event_id: EventId::new(),
        run_id: run_a(),
        seq: 0,
        ts_ms: 1_700_000_000_000,
        schema_version: 1,
        kind: EventKind::RunStarted {
            workflow: "legacy".to_string(),
            input_digest: Digest::of_bytes(b"legacy-input"),
            input_inline: None,
            input_ref: None,
        },
    };
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&encode_line(&legacy)).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let journal = Journal::open(&path).unwrap();
    let events = journal.read_events().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].schema_version, CURRENT_SCHEMA_VERSION);
    match &events[0].kind {
        EventKind::RunStarted {
            workflow,
            input_inline,
            input_ref,
            ..
        } => {
            assert_eq!(workflow, "legacy");
            assert!(input_inline.is_none());
            assert!(input_ref.is_none());
        }
        other => panic!("unexpected kind: {other:?}"),
    }
    assert_eq!(journal.next_seq(run_a()), 1);
    drop(journal);

    let torn = encode_line(&envelope(run_a(), 1));
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&torn[..torn.len() / 2]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let torn_len = fs::metadata(&path).unwrap().len();

    let readonly = Journal::read_events_readonly(&path).unwrap();
    assert_eq!(readonly.len(), 1);
    assert_eq!(readonly[0].schema_version, CURRENT_SCHEMA_VERSION);
    assert_eq!(fs::metadata(&path).unwrap().len(), torn_len);

    let reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.read_events().unwrap().len(), 1);
    assert!(fs::metadata(&path).unwrap().len() < torn_len);
}

// `--nocapture` 下测试框架会先输出 "running 1 test"，因此逐行扫描直到子进程报告就绪，并设超时防止卡死。
fn wait_for_ready(child: &mut std::process::Child) {
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) if line.trim() == "ready" => {
                    let _ = tx.send(());
                    break;
                }
                Ok(_) => {}
            }
        }
    });
    rx.recv_timeout(Duration::from_secs(5))
        .expect("child did not signal ready within 5s");
}

fn kill_and_wait(child: &mut std::process::Child) {
    child.kill().unwrap();
    let _ = child.wait().unwrap();
}

// 子进程崩溃载体：通过环境变量切换崩溃点，由父进程发送 SIGKILL 后重新打开日志验证恢复结果。
#[test]
fn crash_child() {
    let Ok(path) = std::env::var("DAR_CRASH_JOURNAL") else {
        return;
    };
    let path = PathBuf::from(path);
    let mode = std::env::var("DAR_CRASH_MODE").unwrap();

    if mode == "before_append" || mode == "after_schedule" {
        let mut journal = Journal::open(&path).unwrap();
        if mode == "after_schedule" {
            journal.append(&envelope(run_a(), 1)).unwrap();
        }
        println!("ready");
        std::io::stdout().flush().unwrap();
        loop {
            std::thread::sleep(Duration::from_secs(1));
        }
    } else if mode == "storm" {
        let mut journal = Journal::open(&path).unwrap();
        let payload = vec![b'z'; 4096];
        let mut seq = journal.next_seq(run_a());
        loop {
            let mut event = envelope(run_a(), seq);
            event.kind = EventKind::ActivityCompleted {
                step_id: seq + 1,
                attempt: 1,
                result_digest: Digest::of_bytes(&payload),
                result_inline: Some(payload.clone()),
                result_ref: None,
            };
            journal.append(&event).unwrap();
            seq += 1;
        }
    } else {
        panic!("unknown crash mode");
    }
}

#[test]
fn cp1_subprocess_killed_before_append_leaves_no_event() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();
    drop(journal);

    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_child", "--nocapture"])
        .env("DAR_CRASH_JOURNAL", &path)
        .env("DAR_CRASH_MODE", "before_append")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();

    wait_for_ready(&mut child);
    kill_and_wait(&mut child);

    let journal = Journal::open(&path).unwrap();
    assert_eq!(journal.read_events().unwrap().len(), 1);
    assert_eq!(journal.next_seq(run_a()), 1);
}

#[test]
fn cp4_subprocess_killed_after_schedule_keeps_pending_intent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();
    drop(journal);

    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_child", "--nocapture"])
        .env("DAR_CRASH_JOURNAL", &path)
        .env("DAR_CRASH_MODE", "after_schedule")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();

    wait_for_ready(&mut child);
    kill_and_wait(&mut child);

    let journal = Journal::open(&path).unwrap();
    let events = journal.read_events().unwrap();
    assert_eq!(events.len(), 2);
    assert!(matches!(
        events[1].kind,
        EventKind::ActivityScheduled { step_id: 2, .. }
    ));
    assert_eq!(journal.next_seq(run_a()), 2);
}

#[test]
fn cp2_cp3_subprocess_killed_during_append_storm_recovers_valid_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();
    drop(journal);

    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_child", "--nocapture"])
        .env("DAR_CRASH_JOURNAL", &path)
        .env("DAR_CRASH_MODE", "storm")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();

    let start = Instant::now();
    while fs::metadata(&path).unwrap().len() < 40_000 && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    kill_and_wait(&mut child);

    let mut journal = Journal::open(&path).unwrap();
    let events = journal.read_events().unwrap();
    assert!(
        events.len() >= 2,
        "expected at least initial + storm events"
    );
    for (idx, event) in events.iter().enumerate() {
        assert_eq!(event.seq, idx as u64);
    }
    let next = journal.next_seq(run_a());
    assert_eq!(next, events.len() as u64);

    journal.append(&envelope(run_a(), next)).unwrap();
    let reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.read_events().unwrap().len(), events.len() + 1);
}

#[test]
fn append_batch_persists_multiple_runs_and_reopens_identically() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();

    let batch = vec![
        envelope(run_a(), 0),
        envelope(run_b(), 0),
        envelope(run_a(), 1),
        envelope(run_a(), 2),
    ];
    let positions = journal.append_batch(&batch).unwrap();
    assert_eq!(positions.len(), 4);
    assert_eq!(
        positions.last().unwrap().offset as usize,
        fs::metadata(&path).unwrap().len() as usize
    );
    assert_eq!(journal.position(), *positions.last().unwrap());
    assert_eq!(journal.next_seq(run_a()), 3);
    assert_eq!(journal.next_seq(run_b()), 1);

    let reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.read_events().unwrap(), batch);
}

#[test]
fn append_batch_invalid_item_writes_nothing_and_keeps_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();
    let before_len = fs::metadata(&path).unwrap().len();
    let before_pos = journal.position();

    assert!(journal.append_batch(&[]).unwrap().is_empty());
    assert_eq!(journal.position(), before_pos);

    let gap_batch = vec![envelope(run_a(), 1), envelope(run_a(), 3)];
    assert!(matches!(
        journal.append_batch(&gap_batch),
        Err(JournalError::SeqMismatch {
            expected: 2,
            actual: 3,
            ..
        })
    ));

    let mut oversized = envelope(run_a(), 2);
    if let EventKind::ActivityScheduled { params_inline, .. } = &mut oversized.kind {
        *params_inline = Some(vec![b'x'; MAX_RECORD_BYTES]);
    }
    assert!(matches!(
        journal.append_batch(&[envelope(run_a(), 1), oversized]),
        Err(JournalError::RecordTooLarge { .. })
    ));

    assert_eq!(fs::metadata(&path).unwrap().len(), before_len);
    assert_eq!(journal.position(), before_pos);
    assert_eq!(journal.next_seq(run_a()), 1);

    let positions = journal
        .append_batch(&[envelope(run_a(), 1), envelope(run_a(), 2)])
        .unwrap();
    assert_eq!(positions.len(), 2);
    let reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.read_events().unwrap().len(), 3);
}

#[test]
fn append_batch_torn_tail_recovers_contiguous_prefix_and_accepts_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&envelope(run_a(), 0)).unwrap();
    drop(journal);

    // 模拟批次写到一半掉电：前两条完整记录与第三条前半截已写入并留在磁盘上。
    let unsynced_batch = [
        envelope(run_a(), 1),
        envelope(run_a(), 2),
        envelope(run_a(), 3),
        envelope(run_a(), 4),
    ];
    let mut raw = Vec::new();
    for event in &unsynced_batch[..2] {
        raw.extend_from_slice(&encode_line(event));
    }
    let torn_line = encode_line(&unsynced_batch[2]);
    raw.extend_from_slice(&torn_line[..torn_line.len() / 2]);

    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&raw).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let mut journal = Journal::open(&path).unwrap();
    let recovered = journal.read_events().unwrap();
    assert_eq!(recovered.len(), 3);
    assert_eq!(journal.next_seq(run_a()), 3);

    // 未 ack 的 seq 3、4 重发后形成连续前缀，重开不丢不重。
    journal.append_batch(&unsynced_batch[2..]).unwrap();
    let reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.read_events().unwrap().len(), 5);
}
