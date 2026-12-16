//! BlobStore 错误类型。

use std::io;

use schema::Digest;
use thiserror::Error;

/// 内容寻址 blob 读写错误。
#[derive(Debug, Error)]
pub enum BlobError {
    /// 文件创建、写入、rename 或刷盘失败。
    #[error("blob io error: {0}")]
    Io(#[from] io::Error),
    /// 目标 blob 不存在；若已被 Journal 事件引用，调用方应视为存储损坏并暂停 run。
    #[error("blob missing: {0}")]
    Missing(Digest),
    /// blob 内容长度或 BLAKE3 摘要与引用不一致。
    #[error(
        "blob corrupt: expected {expected} ({expected_size} bytes), got {actual} ({actual_size} bytes)"
    )]
    Corrupt {
        /// 引用中记录的期望摘要。
        expected: Digest,
        /// 引用中记录的期望字节数。
        expected_size: u64,
        /// 实际读取内容的摘要。
        actual: Digest,
        /// 实际读取内容的字节数。
        actual_size: u64,
    },
}
