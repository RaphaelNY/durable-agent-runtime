//! 测试用崩溃注入钩子（仅 `test-hooks` feature 生效）。
//!
//! - **职责**：在写入边界提供阻塞点，让父进程测试发送 `SIGKILL` 精确模拟进程崩溃。
//! - **启用条件**：只有同时满足 `feature = "test-hooks"` 与环境变量 `DAR_CRASH_POINT`
//!   等于当前边界名时才生效；未启用 feature 时函数编译为内联空操作。
//! - **子进程协议**：命中边界后向 stdout 打印 `CRASH_READY <point>` 并永久睡眠等待父进程终止；
//!   不主动退出，避免子进程自行清理或触发 `Drop`，确保观察到的是被强制终止后的磁盘状态。
//! - **边界语义**：调用点决定崩溃瞬间已完成的操作；钩子本身不读写业务状态，也不修改磁盘。

#[cfg(feature = "test-hooks")]
pub(crate) fn crash_point(point: &str) {
    use std::io::Write as _;

    if std::env::var("DAR_CRASH_POINT").ok().as_deref() != Some(point) {
        return;
    }
    println!("CRASH_READY {point}");
    let _ = std::io::stdout().flush();
    loop {
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}

#[cfg(not(feature = "test-hooks"))]
#[inline]
pub(crate) fn crash_point(_point: &str) {}
