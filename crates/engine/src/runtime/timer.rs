//! 单写者事件循环内置的定时器调度器。
//!
//! - **职责**：把已刷盘 `TimerSet` 对应的定时器登记为异步等待任务，到期后向循环投递带 generation 的
//!   `LoopMsg::TimerDue`；同一 `timer_id` 再次登记时取消旧任务并替换截止时间。
//! - **状态**：`armed` 映射只在单写者循环任务内读写；每个定时器任务只持有时长与通知通道，
//!   不接触 `Workflow`、`Journal` 或磁盘。进程崩溃后内存中的等待任务全部丢失，
//!   未落盘 `TimerFired` 的定时器由启动重放从日志中的 `TimerSet` 重新得到。
//! - **时间语义**：等待时长按登记时刻的注入时钟计算为 `fire_at_ms - now_ms`，随后由 Tokio 单调计时器
//!   计时；已过期（差值为 0）时立即投递到期消息。注入时钟只在登记时读取，不用于轮询真实时间。
//! - **并发与顺序**：到期消息带 generation，被重新登记或注销的旧任务即使已经投递消息，
//!   循环也会因 generation 不匹配而忽略，保证同一 `timer_id` 只触发一次。
//! - **失败与恢复语义**：投递失败（循环已退出）时静默结束；`Drop` 取消全部未触发的等待任务。

use std::collections::BTreeMap;
use std::time::Duration;

use schema::TimerId;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::LoopMsg;

/// 已登记定时器的内存状态与等待任务句柄。
pub(super) struct TimerScheduler {
    /// 下一个待分配的 generation；单调递增，用于区分同一 `timer_id` 的新旧等待任务。
    next_generation: u64,
    /// 尚未触发且未被替换的定时器；键为 `timer_id`，重复登记覆盖旧条目。
    armed: BTreeMap<TimerId, ArmedTimer>,
}

struct ArmedTimer {
    generation: u64,
    handle: JoinHandle<()>,
}

impl TimerScheduler {
    /// 创建空调度器；不启动任何后台任务。
    pub(super) fn new() -> Self {
        Self {
            next_generation: 0,
            armed: BTreeMap::new(),
        }
    }

    /// 登记或替换一个定时器。
    ///
    /// `now_ms` 为登记时刻的注入时钟读数，等待时长取 `fire_at_ms.saturating_sub(now_ms)`；
    /// 已过期的定时器以 0 延迟立即投递。调用方必须保证对应 `TimerSet` 事件已刷盘。
    /// 同一 `timer_id` 已有定时器时中止旧等待任务并分配新 generation，旧任务随后到达的消息会被忽略。
    /// 投递不经过确认：循环在收到消息后自行校验 generation 并决定是否写入 `TimerFired`。
    pub(super) fn arm(
        &mut self,
        timer_id: TimerId,
        fire_at_ms: u64,
        now_ms: u64,
        tx: &mpsc::Sender<LoopMsg>,
    ) {
        let delay_ms = fire_at_ms.saturating_sub(now_ms);
        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1);
        let tx = tx.clone();
        let handle = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            // 循环已退出时通道关闭，到期消息无人接收，直接丢弃即可。
            let _ = tx
                .send(LoopMsg::TimerDue {
                    timer_id,
                    generation,
                })
                .await;
        });
        if let Some(previous) = self
            .armed
            .insert(timer_id, ArmedTimer { generation, handle })
        {
            previous.handle.abort();
        }
    }

    /// 判断指定 `timer_id` 当前是否已登记定时器。
    pub(super) fn is_armed(&self, timer_id: TimerId) -> bool {
        self.armed.contains_key(&timer_id)
    }

    /// 注销指定定时器并中止其等待任务；定时器未登记时为空操作。
    pub(super) fn retire(&mut self, timer_id: TimerId) {
        if let Some(timer) = self.armed.remove(&timer_id) {
            timer.handle.abort();
        }
    }

    /// 校验到期消息是否属于当前登记的定时器；匹配时注销该定时器并返回 `true`。
    ///
    /// generation 不匹配说明该消息来自已被替换或注销的旧任务，返回 `false` 且不改变状态。
    pub(super) fn take_due(&mut self, timer_id: TimerId, generation: u64) -> bool {
        let matches = self
            .armed
            .get(&timer_id)
            .is_some_and(|timer| timer.generation == generation);
        if matches {
            self.retire(timer_id);
        }
        matches
    }
}

impl Drop for TimerScheduler {
    fn drop(&mut self) {
        // 循环终止或任务异常结束时取消所有等待任务，避免定时器任务在后台继续存活到截止时间。
        for (_, timer) in std::mem::take(&mut self.armed) {
            timer.handle.abort();
        }
    }
}
