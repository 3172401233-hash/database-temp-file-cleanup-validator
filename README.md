# database-temp-file-cleanup-validator

排序（external sort）和哈希聚合（hash aggregation）会在本地生成 spill
临时文件。事务取消、进程崩溃或同一查询重试后，磁盘上可能残留旧文件，
而映射引用、重复读取和重试复用仍可能使其中的文件处于使用状态。
只按 `created_at` 和创建年龄删除，会误删仍被 reader 映射或读取的 spill。

本项目用 Python 3.8.2 兼容的纯标准库实现：

- 临时文件生命周期状态机；
- 事件溯源与崩溃/重启/重试恢复归并；
- 基于映射、重复读取、取消、崩溃恢复和重试依赖的逐文件安全删除时间；
- 泄漏文件、创建时间清理器误删风险和确定性恢复顺序输出；
- 带原子认领和本地文件后端的并发清理器；
- `python -m unittest` 测试与 JSON CLI 示例。

## 本地模型声明

**所有文件均为本地模型。** 这里的“模型”指在本机运行的临时文件状态机和
安全时间计算模型，不调用远程服务、外部 AI 模型、数据库或真实查询引擎。
输入可以是内存对象或本地 JSON；测试只在 `tempfile.TemporaryDirectory()`
创建模拟 spill 文件。CLI 默认是 dry-run；只有显式传入 `--execute` 才会
删除文件，传入 `--root` 时还会拒绝解析到根目录之外的路径。

## 目录结构

- `tempcleanup/model.py`：输入记录、事件、策略和枚举。
- `tempcleanup/state_machine.py`：严格的 `FileState` 迁移图和历史记录。
- `tempcleanup/registry.py`：线程安全事件注册表、崩溃重启和重试归并。
- `tempcleanup/planner.py`：安全删除时间、泄漏清单、误删审计、恢复顺序。
- `tempcleanup/cleaner.py`：原子认领、内存/本地文件后端、并发清理结果。
- `tempcleanup/cli.py` 与 `tempcleanup/__main__.py`：JSON 命令行入口。
- `tests/`：状态机、安全规划、重启恢复和并发清理测试。
- `examples/cleanup_scenario.json`：排序、哈希聚合、取消、崩溃、重试、
  重复读取和活跃映射的完整本地示例。

## 状态机

文件状态包括：

`created` → `completed` ⇄ `mapped` ⇄ `reading`

取消路径：

`created/completed/mapped/reading` → `cancel_pending` → `canceled`

崩溃恢复路径：

活跃状态 → `crashed` → `recovering` →
`orphaned` / `superseded` / `completed`

清理路径：

`canceled` / `orphaned` / `superseded` / `completed` →
`claimed` → `deleted`；后端失败时进入 `delete_failed`，可重新认领。

非法跳转抛出 `IllegalTransitionError`。重复事件 ID 会被幂等忽略。

## 安全删除时间

每个文件的 `safe_delete_after` 取所有有限保护边界的最大值：

- 创建年龄下限：`created_at + min_age_seconds`；
- 文件完成事件：`completed_at + completion_grace_seconds`；
- 事务取消传播：`canceled_at + cancel_grace_seconds`；
- 崩溃恢复或进程重启对账：`recovered_at/restarted_at + grace`；
- 每个已关闭映射：`max(closed_at, last_read_at) + read_grace_seconds`；
- 被同查询重试复用的文件：必须等到新 attempt 完成事件并经过宽限。

以下情况返回 `safe_delete_after = null`，即当前观测下没有有限安全时间：

- 仍有未关闭且未被崩溃恢复对账的映射；
- owner 进程崩溃后没有 restart/recovery 事件；
- 映射被标记 stale 但没有对账时间；
- 文件被同一查询重试显式复用，但新 attempt 尚未完成或取消。

关键保守原则：映射即使很久没有新读取，只要仍处于 active 状态，就可能再次
被 `mmap`/读取，因此不能仅按最后读取时间或创建时间删除。重复读取事件会
推进 `last_read_at` 并累计读取次数，从而延后安全时间。

崩溃恢复时，重启事件会先保存旧 PID，再更新会话 PID；属于旧进程的 active
映射被标记为 `stale` 并记录 `reconciled_at`。同一查询重试时，未出现在
`reuse_file_ids` 中的旧 attempt 文件进入 `superseded`；显式复用的文件保留
`reused` 依赖，直到新 attempt 完成。

## 输出

`CleanupPlanner.evaluate(registry, now)` 返回 `CleanupReport`：

- `decisions`：每个文件的状态、安全时间、是否可立即删除、约束和阻塞原因；
- `leaked_files`：取消、崩溃、孤儿恢复或被重试取代的仍存在文件；
- `misdelete_risks`：用传统“创建年龄 + TTL”清理器选择文件后，与安全时间
  对比得到的误删风险；
- `recovery_order`：重放事件 → 崩溃映射对账 → 重试血缘解析 → 映射/读取
  审计 → 按安全时间排序删除 → 校验的有序步骤；
- `summary`：文件数、泄漏数、可删除数、阻塞数和风险数。

## 命令行用法

运行示例并输出 JSON 报告（默认 dry-run，不删除文件）：

```bash
python -m tempcleanup --input examples/cleanup_scenario.json \
  --output /tmp/cleanup-report.json
```

也可以从标准输入读取：

```bash
cat examples/cleanup_scenario.json | python -m tempcleanup
```

确认报告后，可让清理器实际删除已达到安全时间的文件；建议始终指定根目录：

```bash
python -m tempcleanup --input scenario.json --execute \
  --root /path/to/local/spill-root --output report.json
```

## Python API

```python
from tempcleanup import CleanupInput, CleanupPlanner, TempCleaner, LocalFileBackend
from tempcleanup.registry import build_registry

scenario = CleanupInput.from_dict(payload)  # 或直接构造 dataclass
registry = build_registry(scenario)
report = CleanupPlanner(scenario.policy).evaluate(registry, scenario.now)

print(report.to_dict()["leaked_files"])
print(report.to_dict()["misdelete_risks"])
print(report.to_dict()["recovery_order"])

# 仅删除 eligible 且通过原子 claim 的文件
cleaner = TempCleaner(registry, backend=LocalFileBackend(root="/spill-root"))
outcome = cleaner.cleanup_once(scenario.now)
```

## 测试

题目要求的命令：

```bash
python -m unittest
```

也可以详细列出：

```bash
python -m unittest discover -v
```

同一套测试已在 CPython 3.8.2 和当前环境默认 Python 3.14 下运行，
均为 22 个用例全部通过。

覆盖内容：

- 状态机正常路径、取消等待映射、崩溃重启、重试取代、非法迁移和失败认领重试；
- 事务取消时 active mapping 阻塞、关闭后按最大释放/读取时间转为可删除；
- 重复读取推进安全边界、多个映射中一个 active 即阻塞；
- 传统创建时间清理器在安全时间之前选择文件的误删风险；
- 同一查询新旧 attempt、旧文件取代、显式复用直到重试完成；
- 进程崩溃后未重启保持阻塞，JSON 序列化/反序列化后重放重启事件；
- CLI JSON 报告与 `python -m tempcleanup` 子进程；
- 12 个真实临时文件上的 24 个线程并发清理，每个文件只被认领/删除一次，
  仍在读取的保护文件保留；
- 两个进程同时执行 CLI cleanup，验证文件系统删除幂等且无错误。

实现只依赖 Python 标准库，代码语法和类型标注按 Python 3.8.2 兼容编写。
