//! 持久化刷盘原语（ADR-0010）。

use std::fs::File;
use std::io;
use std::path::Path;

/// 将文件数据与元数据刷入稳定存储；macOS 追加 `F_FULLFSYNC` 确保写入非易失介质。
pub(crate) fn sync_file(file: &File) -> io::Result<()> {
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

/// 同步父目录，保证新建文件或 rename 后的目录项在掉电后不丢失。
pub(crate) fn sync_parent_dir(path: &Path) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}
