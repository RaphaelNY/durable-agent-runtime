//! 标识符类型：ULID 事件/运行标识符与状态机分配的步骤、定时器标识符。

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use ulid::Ulid;

use crate::SchemaError;

/// 工作流步骤标识符，由状态机内的确定性计数器分配。
///
/// 同一 run 内递增；重试复用同一 `StepId`，因此它是幂等键的输入之一。
pub type StepId = u64;

/// 定时器标识符，由工作流状态机分配，配合 `TimerSet` / `TimerFired` 推进时间。
pub type TimerId = u64;

macro_rules! ulid_id {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        ///
        /// 线格式为 26 字符大写 Crockford base32 字符串，读取时兼容小写；解析失败返回 `SchemaError::Ulid`。
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub struct $name(Ulid);

        impl $name {
            /// 生成新的 ULID 标识符。调用方负责在首次写入事件前确定归属。
            pub fn new() -> Self {
                Self(Ulid::new())
            }

            /// 从 26 字符 ULID 字符串解析，大小写不敏感。
            pub fn from_ulid(value: &str) -> Result<Self, SchemaError> {
                Ok(Self(Ulid::from_string(value)?))
            }

            /// 返回 16 字节二进制表示，供幂等键等定长字节编码使用。
            pub fn to_bytes(self) -> [u8; 16] {
                self.0.to_bytes()
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                serializer.serialize_str(&self.0.to_string())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let raw = String::deserialize(deserializer)?;
                Self::from_ulid(&raw).map_err(serde::de::Error::custom)
            }
        }
    };
}

ulid_id!(
    EventId,
    "全局唯一事件标识符。\n\n写入 Journal 时生成一次，重放只读取历史值，绝不重新生成；不参与重放排序，排序只认 `(run_id, seq)`。"
);
ulid_id!(
    RunId,
    "工作流运行实例标识符。\n\n在 `RunStarted` 时确定，恢复时从事件读取；同一 run 的事件序号与幂等键都绑定到该标识符。"
);
