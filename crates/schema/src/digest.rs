//! 内容摘要、幂等键与内容寻址引用（BLAKE3-256）。

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{RunId, SchemaError, StepId};

/// 内容摘要，固定为 BLAKE3-256（32 字节）。
///
/// 线格式为 64 字符小写十六进制；反序列化拒绝大写或非法长度，保证同一内容只有唯一字符串表示。
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Digest([u8; 32]);

impl Digest {
    /// 计算任意字节切片的 BLAKE3-256 摘要。
    pub fn of_bytes(bytes: &[u8]) -> Self {
        Self(*blake3::hash(bytes).as_bytes())
    }

    /// 返回 32 字节原始摘要。
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl FromStr for Digest {
    type Err = SchemaError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        if raw.len() != 64
            || !raw
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(SchemaError::InvalidDigest);
        }
        let mut out = [0u8; 32];
        // 前置校验已保证长度为 64 且全为小写十六进制字符，这里不会失败。
        for (i, chunk) in raw.as_bytes().as_chunks::<2>().0.iter().enumerate() {
            let hi = (chunk[0] as char).to_digit(16).unwrap() as u8;
            let lo = (chunk[1] as char).to_digit(16).unwrap() as u8;
            out[i] = (hi << 4) | lo;
        }
        Ok(Self(out))
    }
}

impl Serialize for Digest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Digest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        raw.parse().map_err(serde::de::Error::custom)
    }
}

/// 活动调用的幂等键，线格式为 64 字符小写十六进制字符串。
///
/// 由 `(run_id, step_id)` 确定性派生；同一逻辑步骤的重试与崩溃恢复复用同一键，外部系统据此去重。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotencyKey(String);

impl IdempotencyKey {
    /// 按 `BLAKE3(run_id_bytes || 0x00 || step_id_le_bytes)` 计算幂等键。
    ///
    /// `0x00` 分隔符消除变长拼接歧义；`step_id` 使用小端定长编码。重复调用结果相同，且不包含重试次数。
    pub fn derive(run_id: RunId, step_id: StepId) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&run_id.to_bytes());
        hasher.update(&[0x00]);
        hasher.update(&step_id.to_le_bytes());
        Self(hasher.finalize().to_hex().to_string())
    }

    /// 返回十六进制字符串引用，用于写入 `EventKind::ActivityScheduled`。
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// 大载荷的内容寻址引用，指向 Journal 之外的 blob 文件。
///
/// 重放时由 Engine 读取 blob，并按 `size` 与 `digest` 校验内容完整性后再交给工作流状态机。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    /// 原始未编码字节的 BLAKE3-256 摘要。
    pub digest: Digest,
    /// 原始未编码字节的字节数。
    pub size: u64,
}
