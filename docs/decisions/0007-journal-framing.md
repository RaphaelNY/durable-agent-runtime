# ADR-0007：Journal 分帧：JSONL + 行外 CRC32C

- 日期：2026-12-09
- 状态：接受

## 背景

ADR-0010 定了持久性：已 ack 的事件掉电安全，`append` 在 fsync 成功后才返回。分帧要回答：

- 一条记录在磁盘上怎么切分；
- 怎么检测 torn write 和损坏；
- 恢复时截断到哪里；
- 将来怎么切到二进制格式；
- 全局 journal 还是每个 run 一个文件。

CP2/CP3/CP6 的恢复行为和测试钩子直接依赖这里的规则。

## 选项

| 方案 | 格式 | 优点 | 缺点 |
| --- | --- | --- | --- |
| **A. JSONL + 行外 CRC32C** | `<crc> <json>\n` | 可读、好调试、不需要 canonical JSON | 比二进制慢；有行格式约束 |
| **B. 二进制帧 + JSON payload** | `[len][crc][json]` | 长度 + CRC，健壮、高效 | 不可读，需要工具；实现更多 |
| **C. 二进制帧 + 二进制 payload** | `[len][crc][bincode/postcard]` | 最快、最小 | schema 演进和重放兼容最难 |

C 与“日志可重放”这个核心命题冲突，MVP 直接排除。B 保留为后续性能对照，不在 P1 初期做。

## 决定

**MVP 选 A：JSONL + 行外 CRC32C 前缀，配合 `JournalCodec` 边界和文件头。**

### 1. 记录格式

```text
<8 位十六进制 CRC32C> <紧凑 JSON>\n
```

- CRC 覆盖**第一个空格之后的 JSON 字节**，不含前缀和换行。
- 不做 canonical JSON：CRC 直接对写出的字节计算，读取时对原始字节重算，字段顺序/空白不影响。
- CRC 放在行首，读取时可以 fail-fast，不必先扫完整行。
- JSON 必须 compact（`serde_json::to_string` 不 pretty-print），不能有字面换行。
- 单条记录上限 **64 KiB**；超过走 blob（ADR-0008）。
- 不允许空行。空行按“无效记录”处理，规则见第 4 节。

为什么不把 CRC 作为 JSON 字段：那会要求 canonical JSON（字段顺序、空白、数字格式 `1.0` vs `1`），读写两端很容易对不上。行外 CRC 避开这个坑。

### 2. 文件头

第一行是一条特殊的 header 记录，格式与普通记录一致：

```text
<crc> {"record_type":"header","magic":"DARJNL01","format_version":1}\n
```

- 读取时先校验 header 的 CRC、magic 和 `format_version`；不匹配直接失败，不猜格式。
- header 不是 `EventEnvelope`，读取器跳过它，只把后续行当事件。
- `format_version` 是**分帧格式**版本，和事件里的 `schema_version` 是两件事。
- 用 header 行而不是裸 magic 字节，保持单一 codec，`tail -f` 也能看到。

### 3. append 的写入原子性

`append` 按以下顺序执行：

1. compact 序列化 `EventEnvelope`；
2. 对 JSON 字节计算 CRC32C；
3. 拼成一个 buffer：`crc_hex + ' ' + json_bytes + '\n'`；
4. 对 buffer 调用 `write_all`；
5. 按 ADR-0010 执行 fsync；成功后才返回。

关键不变量：

- **换行是 buffer 的最后一个字节**，绝不先写换行，绝不把一行拆成多次逻辑写入；
- `write_all` 可能分多次系统调用，这没关系；中途失败/崩溃只会留下“没有换行的前缀”；
- 写失败或 fsync 失败 → `append` 返回错误，Engine 不推进 run；
- 恢复按第 4 节处理尾部。

“一次 `write` 系统调用写完”不是 POSIX 能保证的，真正要保证的是 buffer 顺序和换行位置。

### 4. 恢复与截断

读取器从文件头开始顺序扫描：

1. 校验 header；
2. 对每一行：按第一个空格切出 CRC 和 JSON；解析 JSON；对 JSON 字节重算 CRC32C；
3. 校验通过后解析 `EventEnvelope`，检查 `seq` 连续性（每个 `run_id` 内连续；全局顺序就是文件顺序）；
4. 遇到第一条无效记录就停止。

无效记录的处理：

| 位置 | 处理 |
| --- | --- |
| 在文件尾部（后面没有有效记录） | torn tail → 截断到最后一条完整记录的末尾，fsync 截断结果，继续恢复 |
| 在文件中间（后面还有有效记录） | 默认报错停止，不跳过；只有显式 repair 模式才允许截断，并记录告警 |
| 空行 | 视为无效记录，按上述位置规则处理 |

这样做的原因：MVP 是全局 journal，中间损坏如果直接截断，会把其他 run 后面的有效事件一起丢掉。**能安全截断的是尾部，不是中间。**

截断本身是幂等的：截断过程中再崩，重启后重新扫描、重新截断。截断后必须 fsync，否则文件长度可能回退。

CRC 只防意外损坏和 torn write，不是认证，不防恶意篡改。

### 5. codec 边界

- `JournalCodec` 负责 header、encode、decode、CRC 校验和错误分类。
- Engine、replay、测试只依赖 codec，不直接依赖 JSONL 文本格式。
- 未来切到 B 时，只替换 codec 实现；engine/replay 和崩溃测试不动。
- 文件头的 `format_version` 是切换依据，不允许“猜格式”。

### 6. 文件布局与未来分段

MVP：

- 一个全局 journal 文件，单写者顺序追加；
- 只有一个 segment：`segment_id = 0`；
- 位置用 `JournalPosition { segment_id: u32, offset: u64 }` 表示；
- `offset` 是**最后一条已消费记录之后的字节位置**（下一条待读位置）；
- checkpoint 从一开始就存 `JournalPosition`，不要只存裸 `offset`。

未来：

- 可以按 run 或按大小分段，缩小损坏的影响范围；
- `JournalCodec` 不变，engine/replay 不变；
- checkpoint 已经带 `segment_id`，不用改 schema；
- indexer 需要一个 manifest 来维持跨 segment 的全局顺序，这是后续 ADR 的范围。

**全局 journal 是 MVP 简化，不是永久契约。** 中间损坏默认报错而不是静默截断，就是为了不掩盖这个风险。

### 7. 性能论证

durable 模式下真正的瓶颈是 fsync，不是编解码：

- SSD 上一次 fsync 大致在 0.5–2 ms 量级（以实测为准）；
- 64 KiB 以内的 JSON 序列化 + CRC32C 在微秒量级；
- 所以 A 和 B 在 per-append fsync 下的吞吐差异可以忽略。

B 的优势只有在 group commit 的高吞吐场景才明显，而那是 P1 之后的优化。**MVP 选 A 是为了调试性和正确性，不是因为它“简单所以将就”。**

### 8. 工具

P1 需要 `journal dump` / reader：

- 打印 offset、`seq`、事件类型、CRC 状态；
- 支持 `--from` / `--to`；
- 测试代码用它做断言，不要依赖 `cut | jq` 之类的 shell 管道；
- 它也是崩溃矩阵和 replay 调试的基础工具。

### 9. 如果以后实现 B

- 区分 **torn write**（尾部半条 → 截断）和 **corruption**（`len` 越界、CRC 不匹配且后面还有记录 → 报错或显式修复，不能跳过）。
- 测试用例分开造：torn 用截断文件；corruption 用篡改 length 或中间字节。
- CRC 覆盖 `[len][payload]`，这样 length 被改也能发现；只覆盖 payload 则 length 只能靠范围校验兜底。

## 后果

- P1 先用文本格式把恢复语义跑通；吞吐数据在 group commit 阶段再比较。
- `JournalPosition` 现在就要进 checkpoint 设计（ADR-0009），避免未来分段时改 schema。
- 全局 journal 的中间损坏会影响所有 run；默认报错，不静默丢事件。未来分段是已知的演进方向。
- B 保留为 P1 后期或 P5 的性能对照实验，不预设结论。
- 需要新增 P1 任务：journal dump / reader 工具。

## 参考

- ADR-0010：持久性模型
- ADR-0006：事件信封与 `seq`/`schema_version`（待写）
- `docs/CONTRACTS.md` §3
- `docs/CRASH_MATRIX.md` 的 CP2/CP3/CP6
- GitHub issue #2
