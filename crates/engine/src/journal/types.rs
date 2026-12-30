//! Journal 层的数据结构、常量与错误类型。

use std::io;
use std::num::NonZeroUsize;
use std::time::Duration;

use schema::RunId;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// 单条记录（含 8 位 CRC、空格、JSON 与换行）的最大字节数，来源 ADR-0007。
/// 更大的结果载荷应先写入内容寻址 blob，事件里只保存引用。
pub const MAX_RECORD_BYTES: usize = 64 * 1024;

/// 物理日志位置。
///
/// `offset` 指向下一条待读（即上一条已验证记录末尾之后）的字节位置。
/// 全局 Journal 跨 run 的消费进度用 `JournalPosition` 表示，单个 run 的重放顺序用 `seq` 表示。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalPosition {
    /// 日志分段编号；MVP 固定为 0，未来分段后递增。
    pub segment_id: u32,
    /// 段内字节偏移量，指向下一条待读记录的起始位置。
    pub offset: u64,
}

/// 日志持久性模式（ADR-0010）。
///
/// 两种模式都只在事件刷入稳定存储后才向调用方确认成功，承诺已 ack 事件掉电安全；
/// 区别在于刷盘粒度：`Durable` 每次追加单独 fsync，`GroupCommit` 把同批多条事件合并为一次 fsync。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Durability {
    /// 每条事件追加后立即 `fsync`（macOS 追加 `F_FULLFSYNC`），成功后才返回。
    #[default]
    Durable,
    /// 单写者循环内把多个并发输入及其命令事件合并为一批，整批一次刷盘后统一确认。
    GroupCommit(GroupCommitConfig),
}

/// `GroupCommit` 微批收集参数。
///
/// 不变式：`max_batch_size` 通过 `NonZeroUsize` 保证至少为 1，不会出现永不触发刷盘的空批配置。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupCommitConfig {
    /// 单批最多包含的外部输入条数；达到该值立即落盘，不再等待收集窗口。
    pub max_batch_size: NonZeroUsize,
    /// 首条输入到达后等待同批后续输入的最长时间；到期即把当前已收集批次落盘刷盘。
    ///
    /// 取 0 表示只做非阻塞 drain（只合并调用时已就绪的消息），低延迟优先；
    /// 调大该值可让并发输入合并更充分，但空闲间隔到达的首条消息最多多等该时长。
    pub max_delay: Duration,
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
    Corruption {
        /// 损坏记录的起始字节偏移量。
        offset: u64,
        /// 具体损坏原因。
        reason: String,
    },
    /// 事件序列化失败。
    #[error("record codec error: {0}")]
    Codec(serde_json::Error),
    /// 编码后的整条记录超过 `MAX_RECORD_BYTES`，未写入任何字节。
    #[error("record size {size} exceeds limit {max}")]
    RecordTooLarge {
        /// 实际编码字节数。
        size: usize,
        /// 允许的最大字节数。
        max: usize,
    },
    /// 写入事件的 `seq` 与该 run 的下一期望序号不一致，未写入任何字节。
    #[error("run {run_id} expected seq {expected}, got {actual}")]
    SeqMismatch {
        /// 发生序号不一致的运行标识符。
        run_id: RunId,
        /// 下一个期望序号。
        expected: u64,
        /// 实际传入的序号。
        actual: u64,
    },
}

impl JournalError {
    /// 复制一份同类别同内容的错误值，供一次批量刷盘失败同时通知多个等待者。
    ///
    /// 原错误仍由调用方返回或记录；副本通过 `io::Error::new` / `serde_json::Error::io`
    /// 重建底层 IO 错误，保留错误类别与可读原因，不依赖 `Clone` 实现。
    pub(crate) fn duplicate(&self) -> Self {
        match self {
            Self::Io(e) => Self::Io(io::Error::new(e.kind(), e.to_string())),
            Self::InvalidHeader(s) => Self::InvalidHeader(s.clone()),
            Self::UnsupportedFormatVersion(v) => Self::UnsupportedFormatVersion(*v),
            Self::UnsupportedSchemaVersion(v) => Self::UnsupportedSchemaVersion(*v),
            Self::Corruption { offset, reason } => Self::Corruption {
                offset: *offset,
                reason: reason.clone(),
            },
            Self::Codec(e) => Self::Codec(serde_json::Error::io(io::Error::other(e.to_string()))),
            Self::RecordTooLarge { size, max } => Self::RecordTooLarge {
                size: *size,
                max: *max,
            },
            Self::SeqMismatch {
                run_id,
                expected,
                actual,
            } => Self::SeqMismatch {
                run_id: *run_id,
                expected: *expected,
                actual: *actual,
            },
        }
    }
}
