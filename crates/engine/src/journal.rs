//! 全局单写者追加日志（Journal）。
//!
//! - **职责**：记录分帧、CRC32C 校验、持久化刷盘、写入序号校验与崩溃恢复扫描。
//! - **状态**：内存只缓存追加游标 `position` 和各 run 的下一序号 `next_seqs`；磁盘文件是唯一事实来源。
//!   语义记忆向量索引（HNSW）只是本日志的异步派生视图，允许落后，不影响日志写入。
//! - **恢复语义**：扫描到第一条无效记录时，若其后不存在有效记录，则截断撕裂尾部并刷盘；
//!   若其后仍存在有效记录，则返回 `Corruption` 并保留原文件，避免误删后续有效事件。

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;

use schema::{EventEnvelope, RunId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// 单条记录（含 8 位 CRC、空格、JSON 与换行）的最大字节数，来源 ADR-0007。
/// 更大的结果载荷应先写入内容寻址 blob，事件里只保存引用。
pub const MAX_RECORD_BYTES: usize = 64 * 1024;
const MAGIC: &str = "DARJNL01";
const FORMAT_VERSION: u16 = 1;
const SCHEMA_VERSION: u16 = 1;

/// 物理日志位置。
///
/// `offset` 指向下一条待读（即上一条已验证记录末尾之后）的字节位置。
/// 全局 Journal 跨 run 的消费进度用 `JournalPosition` 表示，单个 run 的重放顺序用 `seq` 表示。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalPosition {
    pub segment_id: u32,
    pub offset: u64,
}

/// Journal 操作错误。
///
/// 除 `open` 的尾部截断分支外，任何错误都不会截断或覆盖已有记录；
/// `append` 返回错误时，调用方不得推进内存状态或发起外部副作用。
#[derive(Debug, Error)]
pub enum JournalError {
    /// 文件读写、刷盘或目录同步失败。
    #[error("journal io error: {0}")]
    Io(#[from] io::Error),
    /// 文件为空、文件头 CRC 损坏或 magic 不匹配。
    #[error("invalid journal header: {0}")]
    InvalidHeader(String),
    /// 文件头的 `format_version` 高于当前实现支持的版本。
    #[error("unsupported journal format version: {0}")]
    UnsupportedFormatVersion(u16),
    /// 事件的 `schema_version` 高于当前实现支持的版本。
    #[error("unsupported event schema version: {0}")]
    UnsupportedSchemaVersion(u16),
    /// 记录中间损坏，或有效前缀内出现序号缺口。
    #[error("corrupt journal record at offset {offset}: {reason}")]
    Corruption { offset: u64, reason: String },
    /// 事件序列化失败。
    #[error("record codec error: {0}")]
    Codec(serde_json::Error),
    /// 编码后的整条记录超过 `MAX_RECORD_BYTES`，未写入任何字节。
    #[error("record size {size} exceeds limit {max}")]
    RecordTooLarge { size: usize, max: usize },
    /// 写入事件的 `seq` 与该 run 的下一期望序号不一致，未写入任何字节。
    #[error("run {run_id} expected seq {expected}, got {actual}")]
    SeqMismatch {
        run_id: RunId,
        expected: u64,
        actual: u64,
    },
}

#[derive(Serialize, Deserialize)]
struct Header {
    record_type: String,
    magic: String,
    format_version: u16,
}

/// 单写者追加日志句柄。
///
/// 并发假设：同一日志文件同一时刻只允许一个写者；接入 Tokio 时由调用方通过 `spawn_blocking`
/// 串行化 `append` 调用。重复调用 `append` 传入相同事件会因 `seq` 已推进而返回 `SeqMismatch`，不会重复写入。
#[derive(Debug)]
pub struct Journal {
    file: File,
    position: JournalPosition,
    next_seqs: HashMap<RunId, u64>,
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

        let header_line = read_line(&mut reader)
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
                Ok(event) => {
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
        })
    }

    /// 校验序号连续性，追加单条事件并同步刷盘，成功后才推进内存游标。
    ///
    /// 崩溃语义：`write_all` 中途终止只会在尾部留下缺少换行的半条记录，下次 `open` 截断；
    /// 刷盘成功后终止则记录完整保留。返回错误不代表字节一定未落盘，调用方在恢复前不得复用该序号发起副作用。
    pub fn append(&mut self, event: &EventEnvelope) -> Result<JournalPosition, JournalError> {
        validate_event(event, &self.next_seqs)?;
        let line = encode_record(event)?;
        if line.len() > MAX_RECORD_BYTES {
            return Err(JournalError::RecordTooLarge {
                size: line.len(),
                max: MAX_RECORD_BYTES,
            });
        }

        self.file.write_all(&line)?;
        sync_file(&self.file)?;

        self.position.offset += line.len() as u64;
        self.next_seqs.insert(event.run_id, event.seq + 1);
        Ok(self.position)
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
            let event = serde_json::from_slice(&bytes).map_err(|e| JournalError::Corruption {
                offset: cursor.position(),
                reason: e.to_string(),
            })?;
            events.push(event);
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
}

fn validate_event(
    event: &EventEnvelope,
    next_seqs: &HashMap<RunId, u64>,
) -> Result<(), JournalError> {
    if event.schema_version != SCHEMA_VERSION {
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

fn encode_record<T: Serialize>(value: &T) -> Result<Vec<u8>, JournalError> {
    let json = serde_json::to_vec(value).map_err(JournalError::Codec)?;
    let crc = crc32fast::hash(&json);
    let mut line = Vec::with_capacity(9 + json.len() + 1);
    write!(line, "{crc:08x} ").map_err(io::Error::other)?;
    line.extend_from_slice(&json);
    // 换行必须是整个缓冲区的最后一个字节，撕裂写才会留下缺换行的可识别尾部。
    line.push(b'\n');
    Ok(line)
}

fn decode_record(line: &[u8]) -> Result<Vec<u8>, String> {
    if !line.ends_with(b"\n") {
        return Err("missing trailing newline".to_string());
    }
    if line.len() > MAX_RECORD_BYTES {
        return Err(format!("record exceeds {MAX_RECORD_BYTES} bytes"));
    }
    let space = line
        .iter()
        .position(|b| *b == b' ')
        .ok_or_else(|| "missing crc separator".to_string())?;
    let crc_hex = std::str::from_utf8(&line[..space]).map_err(|e| e.to_string())?;
    if crc_hex.len() != 8 {
        return Err("crc must be 8 hex characters".to_string());
    }
    let expected_crc = u32::from_str_radix(crc_hex, 16).map_err(|e| format!("invalid crc: {e}"))?;
    let payload = &line[space + 1..line.len() - 1];
    if payload.is_empty() {
        return Err("empty payload".to_string());
    }
    // 直接对磁盘原始 JSON 字节重算 CRC，避免反序列化再序列化引入字段顺序或数字格式差异。
    let actual_crc = crc32fast::hash(payload);
    if actual_crc != expected_crc {
        return Err(format!(
            "crc mismatch: expected {expected_crc:08x}, got {actual_crc:08x}"
        ));
    }
    Ok(payload.to_vec())
}

fn read_line<R: BufRead>(reader: &mut R) -> Option<io::Result<Vec<u8>>> {
    let mut line = Vec::new();
    match reader.read_until(b'\n', &mut line) {
        Ok(0) => None,
        Ok(_) => Some(Ok(line)),
        Err(e) => Some(Err(e)),
    }
}

fn has_valid_record_after<R: BufRead>(reader: &mut R) -> io::Result<bool> {
    while let Some(line) = read_line(reader) {
        let line = line?;
        if decode_record(&line)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<EventEnvelope>(&bytes).ok())
            .is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn sync_file(file: &File) -> io::Result<()> {
    file.sync_all()?;
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::io::AsRawFd;
        // macOS 的 fsync 只刷新到设备缓存，F_FULLFSYNC 才保证写入非易失介质（ADR-0010）。
        let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

fn sync_parent_dir(path: &Path) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}
