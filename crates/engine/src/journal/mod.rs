//! 全局单写者追加日志（Journal）。
//!
//! - **职责**：写入序号校验、单条追加（`append`）与整批一次 fsync 追加（`append_batch`）、崩溃恢复扫描、
//!   追加游标管理、旧版本事件升级与只读前缀扫描；
//!   分帧与 CRC 见 `codec`，刷盘见 `fsync`。
//! - **状态**：内存只缓存追加游标 `position` 和各 run 的下一序号 `next_seqs`；磁盘文件是唯一事实来源。
//!   语义记忆向量索引（HNSW）只是本日志的异步派生视图，允许落后，不影响日志写入。
//! - **恢复语义**：扫描到第一条无效记录时，若其后不存在有效记录，则截断撕裂尾部并刷盘；
//!   若其后仍存在有效记录，则返回 `Corruption` 并保留原文件，避免误删后续有效事件。
//!   读取时把 v1 事件升级为当前版本；`read_events_readonly` 只返回已验证前缀，不修改文件。

mod codec;
mod types;

pub use types::{Durability, GroupCommitConfig, JournalError, JournalPosition, MAX_RECORD_BYTES};

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;

use codec::{
    FORMAT_VERSION, Header, MAGIC, decode_record, encode_record, has_valid_record_after, read_line,
};
use schema::{CURRENT_SCHEMA_VERSION, EventEnvelope, RunId, SchemaError, upgrade_event};

use crate::fsync::{sync_file, sync_parent_dir};

/// 单写者追加日志句柄。
///
/// 并发假设：同一日志文件同一时刻只允许一个写者；接入 Tokio 时由调用方通过 `spawn_blocking`
/// 串行化 `append` 调用。重复调用 `append` 传入相同事件会因 `seq` 已推进而返回 `SeqMismatch`，不会重复写入。
#[derive(Debug)]
pub struct Journal {
    file: File,
    position: JournalPosition,
    next_seqs: HashMap<RunId, u64>,
    /// 测试构建下累计成功完成的批次 fsync 次数，用于精确断言批量合并效果。
    #[cfg(test)]
    batch_fsyncs: usize,
}

impl Journal {
    /// 新建日志文件并写入文件头，文件与父目录刷盘成功后返回。
    ///
    /// 路径已存在时返回 `Io` 错误，避免覆盖已有日志。崩溃语义：文件头刷盘前终止，重新打开会报 `InvalidHeader`。
    pub fn create(path: impl AsRef<Path>) -> Result<Self, JournalError> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;

        let header = Header {
            record_type: "header".to_string(),
            magic: MAGIC.to_string(),
            format_version: FORMAT_VERSION,
        };
        let line = encode_record(&header)?;
        file.write_all(&line)?;
        sync_file(&file)?;
        // 先刷文件再刷父目录，保证掉电后文件内容与目录项同时可见。
        sync_parent_dir(&path)?;

        Ok(Self {
            file,
            position: JournalPosition {
                segment_id: 0,
                offset: line.len() as u64,
            },
            next_seqs: HashMap::new(),
            #[cfg(test)]
            batch_fsyncs: 0,
        })
    }

    /// 校验文件头并顺序扫描日志，重建追加游标与各 run 的下一序号。
    ///
    /// 崩溃语义：最后一条已刷盘记录之后的半条记录、空行或 CRC 不匹配记录会被截断并刷盘；
    /// 中间损坏返回 `Corruption`，文件保持原样。
    pub fn open(path: impl AsRef<Path>) -> Result<Self, JournalError> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
        let mut reader = BufReader::new(file.try_clone()?);

        read_header(&mut reader)?;

        let mut position = JournalPosition {
            segment_id: 0,
            offset: reader.stream_position()?,
        };
        let mut next_seqs: HashMap<RunId, u64> = HashMap::new();

        while let Some(line_result) = read_line(&mut reader) {
            let line_offset = position.offset;
            let parsed = line_result
                .and_then(|line| decode_record(&line).map_err(io::Error::other))
                .and_then(|bytes| {
                    serde_json::from_slice::<EventEnvelope>(&bytes).map_err(io::Error::other)
                });

            match parsed {
                Ok(raw_event) => {
                    let event =
                        upgrade_event(raw_event).map_err(|e| map_upgrade_error(e, line_offset))?;
                    // 恢复时序号缺口同样视为损坏，防止状态机带着不连续历史推进。
                    validate_event(&event, &next_seqs).map_err(|e| match e {
                        JournalError::SeqMismatch { .. } => JournalError::Corruption {
                            offset: line_offset,
                            reason: e.to_string(),
                        },
                        other => other,
                    })?;
                    *next_seqs.entry(event.run_id).or_insert(0) = event.seq + 1;
                    position.offset = reader.stream_position()?;
                }
                Err(err) => {
                    if has_valid_record_after(&mut reader)? {
                        return Err(JournalError::Corruption {
                            offset: line_offset,
                            reason: err.to_string(),
                        });
                    }
                    // 崩溃点：截断后、刷盘前再次崩溃。截断只收缩到已验证前缀末尾，重开时会重复同一截断，幂等安全。
                    file.set_len(line_offset)?;
                    sync_file(&file)?;
                    position.offset = line_offset;
                    break;
                }
            }
        }

        // BufReader 预读会推进共享文件描述符的偏移量，恢复后必须显式定位到已验证末尾再追加。
        file.seek(SeekFrom::Start(position.offset))?;
        Ok(Self {
            file,
            position,
            next_seqs,
            #[cfg(test)]
            batch_fsyncs: 0,
        })
    }

    /// 校验序号连续性，追加单条事件并同步刷盘，成功后才推进内存游标。
    ///
    /// 崩溃语义：`write_all` 中途终止只会在尾部留下缺少换行的半条记录，下次 `open` 截断；
    /// 刷盘成功后终止则记录完整保留。返回错误不代表字节一定未落盘，调用方在恢复前不得复用该序号发起副作用。
    pub fn append(&mut self, event: &EventEnvelope) -> Result<JournalPosition, JournalError> {
        let positions = self.append_batch(std::slice::from_ref(event))?;
        // `event` 非空切片只产生一条位置记录。
        Ok(positions[0])
    }

    /// 把一组事件按给定顺序拼成连续字节块写入，整批只做一次 fsync，全部成功后才推进内存游标。
    ///
    /// 输入约束：`events` 内同一 `run_id` 的 `seq` 必须与日志已验证前缀连续递增（批内也连续）；
    /// 空切片不写盘不刷盘，直接返回空向量。
    ///
    /// 返回值：与 `events` 一一对应的记录末尾 `JournalPosition`；整批共享同一次 fsync 的持久性保证，
    /// 要么整批返回成功（全部已刷盘），要么整批返回错误（不确认任何一条）。
    ///
    /// 失败与崩溃语义：所有序号与编码、长度校验都在写盘前完成，校验失败时文件一个字节不变。
    /// 写入或刷盘中途失败时把文件游标退回批次起点、内存游标保持不变，向整批调用方报错；
    /// 但磁盘上可能已存在部分甚至全部完整记录，调用方拿到错误后不得假定事件一定未落盘。
    /// 若在 `write_all` 与 fsync 之间掉电，未刷盘的脏页可能撕裂或丢失，下次 `open` 按 CRC 与连续序号
    /// 截断到最后一条完整记录；若部分批次记录完整落盘而其后记录撕裂，恢复保留该完整前缀，
    /// 重放按命令前缀匹配跳过已落盘命令并补写剩余命令。本函数不截断文件、不部分 ack。
    pub fn append_batch(
        &mut self,
        events: &[EventEnvelope],
    ) -> Result<Vec<JournalPosition>, JournalError> {
        if events.is_empty() {
            return Ok(Vec::new());
        }

        // 先用本地覆盖表暂存批内推进的序号，校验失败时不污染 `self.next_seqs`。
        let mut batch_next_seqs: HashMap<RunId, u64> = HashMap::new();
        let mut lines = Vec::with_capacity(events.len());
        let mut total_len = 0usize;
        for event in events {
            let expected = batch_next_seqs
                .get(&event.run_id)
                .copied()
                .unwrap_or_else(|| self.next_seq(event.run_id));
            if event.schema_version != CURRENT_SCHEMA_VERSION {
                return Err(JournalError::UnsupportedSchemaVersion(event.schema_version));
            }
            if event.seq != expected {
                return Err(JournalError::SeqMismatch {
                    run_id: event.run_id,
                    expected,
                    actual: event.seq,
                });
            }
            let line = encode_record(event)?;
            if line.len() > MAX_RECORD_BYTES {
                return Err(JournalError::RecordTooLarge {
                    size: line.len(),
                    max: MAX_RECORD_BYTES,
                });
            }
            total_len += line.len();
            batch_next_seqs.insert(event.run_id, event.seq + 1);
            lines.push(line);
        }

        let mut buffer = Vec::with_capacity(total_len);
        for line in &lines {
            buffer.extend_from_slice(line);
        }

        let start_offset = self.position.offset;
        if let Err(err) = self
            .file
            .write_all(&buffer)
            .and_then(|()| sync_file(&self.file))
        {
            // 把内核文件偏移退回批次起点，保证后续追加从同一已验证位置覆盖写，不留下空洞。
            // 崩溃点：seek 前崩溃只是文件描述符偏移丢失，重开 `open` 按扫描重建游标并截断尾部。
            self.file.seek(SeekFrom::Start(start_offset))?;
            return Err(JournalError::Io(err));
        }

        // fsync 成功后才一次性提交内存游标与序号映射：此后崩溃重开看到的事件与本次返回完全一致。
        let mut offset = start_offset;
        let mut positions = Vec::with_capacity(lines.len());
        for line in &lines {
            offset += line.len() as u64;
            positions.push(JournalPosition {
                segment_id: self.position.segment_id,
                offset,
            });
        }
        self.position.offset = offset;
        #[cfg(test)]
        {
            self.batch_fsyncs += 1;
        }
        for (run_id, next_seq) in batch_next_seqs {
            self.next_seqs.insert(run_id, next_seq);
        }
        Ok(positions)
    }

    /// 读取当前已验证前缀内的全部事件；重复调用结果相同，不改变追加游标。
    pub fn read_events(&self) -> Result<Vec<EventEnvelope>, JournalError> {
        let mut reader = BufReader::new(self.file.try_clone()?);
        // Unix 下 try_clone 共享同一打开文件描述符的偏移量，必须显式回到文件头。
        reader.seek(SeekFrom::Start(0))?;
        let mut buf = Vec::new();
        reader
            .by_ref()
            .take(self.position.offset)
            .read_to_end(&mut buf)?;

        let mut cursor = io::Cursor::new(buf);
        let _header = read_line(&mut cursor);
        let mut events = Vec::new();
        while cursor.position() < self.position.offset {
            let line = read_line(&mut cursor).ok_or_else(|| JournalError::Corruption {
                offset: cursor.position(),
                reason: "unexpected end of verified prefix".to_string(),
            })??;
            let bytes = decode_record(&line).map_err(|reason| JournalError::Corruption {
                offset: cursor.position(),
                reason,
            })?;
            let raw_event =
                serde_json::from_slice(&bytes).map_err(|e| JournalError::Corruption {
                    offset: cursor.position(),
                    reason: e.to_string(),
                })?;
            let event =
                upgrade_event(raw_event).map_err(|e| map_upgrade_error(e, cursor.position()))?;
            events.push(event);
        }
        Ok(events)
    }

    /// 只读扫描当前已验证前缀并升级旧版本事件，不截断文件、不修改追加游标。
    ///
    /// 先按打开时的文件长度截取快照，避免写者继续追加时把尾部半条误判为中间损坏；
    /// 供查询在写者运行期间读取日志快照：尾部半条或校验失败记录被忽略并停止扫描，
    /// 若无效记录后仍存在有效记录则返回 `Corruption`。与 [`Journal::open`] 不同，本函数不修复文件，
    /// 写者仍负责尾部截断与刷盘。
    pub fn read_events_readonly(
        path: impl AsRef<Path>,
    ) -> Result<Vec<EventEnvelope>, JournalError> {
        let file = File::open(path.as_ref())?;
        let snapshot_len = file.metadata()?.len();
        let mut bytes = Vec::with_capacity(snapshot_len as usize);
        file.take(snapshot_len).read_to_end(&mut bytes)?;
        let mut cursor = io::Cursor::new(bytes);
        read_header(&mut cursor)?;

        let mut events = Vec::new();
        let mut next_seqs: HashMap<RunId, u64> = HashMap::new();
        loop {
            let line_offset = cursor.position();
            let Some(line_result) = read_line(&mut cursor) else {
                break;
            };
            let parsed = line_result
                .and_then(|line| decode_record(&line).map_err(io::Error::other))
                .and_then(|bytes| {
                    serde_json::from_slice::<EventEnvelope>(&bytes).map_err(io::Error::other)
                });
            match parsed {
                Ok(raw_event) => {
                    let event =
                        upgrade_event(raw_event).map_err(|e| map_upgrade_error(e, line_offset))?;
                    validate_event(&event, &next_seqs).map_err(|e| match e {
                        JournalError::SeqMismatch { .. } => JournalError::Corruption {
                            offset: line_offset,
                            reason: e.to_string(),
                        },
                        other => other,
                    })?;
                    *next_seqs.entry(event.run_id).or_insert(0) = event.seq + 1;
                    events.push(event);
                }
                Err(err) => {
                    if has_valid_record_after(&mut cursor)? {
                        return Err(JournalError::Corruption {
                            offset: line_offset,
                            reason: err.to_string(),
                        });
                    }
                    break;
                }
            }
        }
        Ok(events)
    }

    /// 返回指定 run 下一个合法的 `seq`；无历史事件时返回 0。
    pub fn next_seq(&self, run_id: RunId) -> u64 {
        self.next_seqs.get(&run_id).copied().unwrap_or(0)
    }

    /// 返回下一条待写记录的位置。
    pub fn position(&self) -> JournalPosition {
        self.position
    }

    /// 测试构建下返回本实例已完成的 `append_batch` 刷盘次数。
    #[cfg(test)]
    pub(crate) fn batch_fsyncs(&self) -> usize {
        self.batch_fsyncs
    }

    /// 单元测试专用：把日志句柄换成只读句柄，使后续 `write_all` 必然失败且不动已有文件字节。
    #[cfg(test)]
    pub(crate) fn make_write_fail_for_test(&mut self, path: &Path) {
        self.file = File::open(path).expect("open read-only handle for test");
    }
}

fn read_header<R: io::BufRead>(reader: &mut R) -> Result<(), JournalError> {
    let header_line = read_line(reader)
        .ok_or_else(|| JournalError::InvalidHeader("journal is empty".to_string()))?;
    let header_line = header_line.map_err(|e| JournalError::InvalidHeader(e.to_string()))?;
    let header_bytes =
        decode_record(&header_line).map_err(|e| JournalError::InvalidHeader(e.to_string()))?;
    let header: Header = serde_json::from_slice(&header_bytes)
        .map_err(|e| JournalError::InvalidHeader(e.to_string()))?;
    if header.record_type != "header" || header.magic != MAGIC {
        return Err(JournalError::InvalidHeader(
            "unexpected magic or record_type".to_string(),
        ));
    }
    if header.format_version != FORMAT_VERSION {
        return Err(JournalError::UnsupportedFormatVersion(
            header.format_version,
        ));
    }
    Ok(())
}

fn map_upgrade_error(err: SchemaError, offset: u64) -> JournalError {
    match err {
        SchemaError::UnsupportedSchemaVersion(version) => {
            JournalError::UnsupportedSchemaVersion(version)
        }
        other => JournalError::Corruption {
            offset,
            reason: other.to_string(),
        },
    }
}

fn validate_event(
    event: &EventEnvelope,
    next_seqs: &HashMap<RunId, u64>,
) -> Result<(), JournalError> {
    if event.schema_version != CURRENT_SCHEMA_VERSION {
        return Err(JournalError::UnsupportedSchemaVersion(event.schema_version));
    }
    let expected = next_seqs.get(&event.run_id).copied().unwrap_or(0);
    if event.seq != expected {
        return Err(JournalError::SeqMismatch {
            run_id: event.run_id,
            expected,
            actual: event.seq,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use schema::{CURRENT_SCHEMA_VERSION, Digest, EventId, EventKind};

    fn event(seq: u64) -> EventEnvelope {
        let run_id = RunId::new();
        EventEnvelope {
            event_id: EventId::new(),
            run_id,
            seq,
            ts_ms: 1_700_000_000_000,
            schema_version: CURRENT_SCHEMA_VERSION,
            kind: EventKind::RunStarted {
                workflow: "test".to_string(),
                input_digest: Digest::of_bytes(b"in"),
                input_inline: Some(b"in".to_vec()),
                input_ref: None,
            },
        }
    }

    #[test]
    fn append_batch_write_failure_restores_offset_and_keeps_memory_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.jsonl");
        let run_id = RunId::new();
        let mut first = event(0);
        first.run_id = run_id;
        let mut second = event(1);
        second.run_id = run_id;

        let mut journal = Journal::create(&path).unwrap();
        journal.append(&first).unwrap();
        let verified_pos = journal.position();

        // 换成只读句柄强制 write_all 失败，验证批次报错后游标与文件偏移回退。
        let readonly = File::open(&path).unwrap();
        journal.file = readonly;
        assert!(journal.append_batch(&[second]).is_err());
        assert_eq!(journal.position(), verified_pos);
        assert_eq!(journal.next_seq(run_id), 1);

        drop(journal);
        let reopened = Journal::open(&path).unwrap();
        assert_eq!(reopened.read_events().unwrap().len(), 1);
    }
}
