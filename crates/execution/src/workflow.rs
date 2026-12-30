//! 可存放不同类型工作流的目录接口。
//!
//! `schema::Workflow` 带有 `State` 关联类型，不能直接作为 trait object 存放；本模块提供
//! 擦除 `State` 的 [`ErasedWorkflow`] 与按名称创建实例的 [`WorkflowCatalog`]，供 durable
//! 适配器与内存适配器共用同一份工作流定义。

use std::collections::HashMap;
use std::sync::Arc;

use schema::{Command, Digest, EventEnvelope, Workflow, WorkflowError};

/// 擦除状态类型的运行期工作流接口。
///
/// 只暴露状态机推进与状态哈希；`Workflow::State` 的完整类型仍由具体实现持有。
pub trait ErasedWorkflow: Send {
    /// 按 `seq` 顺序消费事件并返回应发出的命令。
    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError>;

    /// 返回当前状态 canonical 摘要。
    fn state_hash(&self) -> Digest;
}

impl<W: Workflow + Send> ErasedWorkflow for W {
    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        Workflow::on_event(self, event)
    }

    fn state_hash(&self) -> Digest {
        Workflow::state_hash(self)
    }
}

/// 按工作流名称创建全新实例的目录。
pub trait WorkflowCatalog: Send + Sync {
    /// 创建指定工作流的初始实例；名称未注册返回 `None`。
    fn create(&self, name: &str) -> Option<Box<dyn ErasedWorkflow>>;
}

type Factory = Arc<dyn Fn() -> Box<dyn ErasedWorkflow> + Send + Sync>;

/// 基于名称注册表的默认工作流目录。
#[derive(Default)]
pub struct WorkflowLibrary {
    factories: HashMap<String, Factory>,
}

impl WorkflowLibrary {
    /// 创建空目录。
    pub fn new() -> Self {
        Self::default()
    }

    /// 注册工作流工厂；同名重复注册覆盖旧工厂。
    pub fn register<W, F>(&mut self, name: impl Into<String>, factory: F)
    where
        W: Workflow + Send + 'static,
        F: Fn() -> W + Send + Sync + 'static,
    {
        let factory = Arc::new(move || Box::new(factory()) as Box<dyn ErasedWorkflow>);
        self.factories.insert(name.into(), factory);
    }

    /// 转为可共享的目录 trait object。
    pub fn into_catalog(self) -> Arc<dyn WorkflowCatalog> {
        Arc::new(self)
    }
}

impl WorkflowCatalog for WorkflowLibrary {
    fn create(&self, name: &str) -> Option<Box<dyn ErasedWorkflow>> {
        self.factories.get(name).map(|factory| factory())
    }
}
