//! Journal 记录分帧与校验（ADR-0007）。
//!
//! 格式：`<8 位小写十六进制 CRC32C> <compact JSON>\n`。CRC 覆盖空格后的 JSON 原始字节。

use std::io::{self, BufRead, Write};

use schema::EventEnvelope;
use serde::{Deserialize, Serialize};

use super::types::{JournalError, MAX_RECORD_BYTES};

pub(super) const MAGIC: &str = "DARJNL01";
pub(super) const FORMAT_VERSION: u16 = 1;

#[derive(Serialize, Deserialize)]
pub(super) struct Header {
    pub record_type: String,
    pub magic: String,
    pub format_version: u16,
}

/// 将可序列化记录编码为单行帧；换行作为最后一个字节写入。
pub(super) fn encode_record<T: Serialize>(value: &T) -> Result<Vec<u8>, JournalError> {
    let json = serde_json::to_vec(value).map_err(JournalError::Codec)?;
    let crc = crc32fast::hash(&json);
    let mut line = Vec::with_capacity(9 + json.len() + 1);
    write!(line, "{crc:08x} ").map_err(io::Error::other)?;
    line.extend_from_slice(&json);
    // 换行必须是整个缓冲区的最后一个字节，撕裂写才会留下缺换行的可识别尾部。
    line.push(b'\n');
    Ok(line)
}

/// 校验换行、长度、CRC 前缀与 JSON 原始字节校验和，返回未解析的 JSON 字节。
pub(super) fn decode_record(line: &[u8]) -> Result<Vec<u8>, String> {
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

/// 读取一行（含换行符）；到达文件末尾返回 `None`。
pub(super) fn read_line<R: BufRead>(reader: &mut R) -> Option<io::Result<Vec<u8>>> {
    let mut line = Vec::new();
    match reader.read_until(b'\n', &mut line) {
        Ok(0) => None,
        Ok(_) => Some(Ok(line)),
        Err(e) => Some(Err(e)),
    }
}

/// 判断当前位置之后是否还存在可通过 CRC 与类型解析的事件，用于区分尾部撕裂与中间损坏。
pub(super) fn has_valid_record_after<R: BufRead>(reader: &mut R) -> io::Result<bool> {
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
