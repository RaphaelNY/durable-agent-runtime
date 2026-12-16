//! 内容寻址 BlobStore（ADR-0008）。
//!
//! - **职责**：存放超过 8 KiB 内联阈值的活动结果与参数，按 BLAKE3-256 摘要寻址并去重。
//! - **崩溃不变量**：必须先完成临时文件写入、fsync、原子 rename 与父目录刷盘，Engine 才允许写入引用该 blob 的 Journal 事件。
//! - **孤儿处理**：blob 落盘后、事件写入前崩溃只会留下无引用文件，不影响恢复；离线 GC 另行清理。

mod types;

pub use types::BlobError;

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use schema::{BlobRef, Digest};
use ulid::Ulid;

use crate::fsync::{sync_file, sync_parent_dir};
use crate::test_hooks::crash_point;

/// 基于本地文件系统的内容寻址 blob 存储。
///
/// 目录布局：`<root>/blake3/<hex[0..2]>/<hex[2..4]>/<hex>`；写入临时文件位于 `<root>/tmp/`。
#[derive(Debug, Clone)]
pub struct BlobStore {
    root: PathBuf,
}

impl BlobStore {
    /// 打开或创建 blob 根目录及临时目录。
    pub fn new(root: impl AsRef<Path>) -> Result<Self, BlobError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(root.join("tmp"))?;
        Ok(Self { root })
    }

    /// 写入载荷并返回内容寻址引用；相同摘要已存在时直接复用，重复调用幂等。
    ///
    /// 崩溃语义：rename 前终止只留下 `tmp/` 下的临时文件；rename 后、Journal 事件写入前终止留下孤儿 blob。
    pub fn put(&self, payload: &[u8]) -> Result<BlobRef, BlobError> {
        let digest = Digest::of_bytes(payload);
        let blob_ref = BlobRef {
            digest,
            size: payload.len() as u64,
        };
        let target = self.path_for(&digest);
        if target.is_file() {
            return Ok(blob_ref);
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }

        let tmp_path = self.root.join("tmp").join(Ulid::new().to_string());
        let mut tmp_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        tmp_file.write_all(payload)?;
        crash_point("blob_tmp_written");
        sync_file(&tmp_file)?;
        drop(tmp_file);
        crash_point("blob_tmp_synced");

        // POSIX 下同目录 rename 原子替换目标；Windows 下若并发写者已抢先落盘，复用现有文件即可。
        if let Err(err) = fs::rename(&tmp_path, &target) {
            let _ = fs::remove_file(&tmp_path);
            if !target.is_file() {
                return Err(BlobError::Io(err));
            }
        }
        crash_point("blob_renamed");
        if let Some(parent) = target.parent() {
            sync_parent_dir(parent)?;
        }
        crash_point("blob_synced");
        Ok(blob_ref)
    }

    /// 按引用读取 blob，并校验字节数与 BLAKE3 摘要；缺失或篡改均返回错误，绝不静默降级。
    pub fn get(&self, blob_ref: &BlobRef) -> Result<Vec<u8>, BlobError> {
        let path = self.path_for(&blob_ref.digest);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Err(BlobError::Missing(blob_ref.digest));
            }
            Err(err) => return Err(BlobError::Io(err)),
        };

        let actual_size = bytes.len() as u64;
        let actual_digest = Digest::of_bytes(&bytes);
        if actual_size != blob_ref.size || actual_digest != blob_ref.digest {
            return Err(BlobError::Corrupt {
                expected: blob_ref.digest,
                expected_size: blob_ref.size,
                actual: actual_digest,
                actual_size,
            });
        }
        Ok(bytes)
    }

    /// 返回指定摘要对应的磁盘路径。
    pub fn path_for(&self, digest: &Digest) -> PathBuf {
        let hex = digest.to_string();
        self.root
            .join("blake3")
            .join(&hex[0..2])
            .join(&hex[2..4])
            .join(&hex)
    }
}
