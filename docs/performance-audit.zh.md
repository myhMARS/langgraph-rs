# 性能审计

<p class="subtitle">数字背后的审计，包括被回退的实验。</p>

这次审计由静态源码评审加上仓库自带的基准套件组成（`python benchmarks/run.py`，release 构建，
Windows 11，每次运行都在同一台机器上）。评审指出热路径的成本，套件在改动前后测量它，因此本页上每个
结论旁边都有一个数字。

## 方法

<figure class="dg">
--8<-- "snippets/diagrams/perf-audit-method.zh.svg"
<figcaption><strong>图 1。</strong>静态评审与基准运行一次只产出一个候选改动；只有当耗时改善且行为
仍然等价时，这个改动才会被保留。</figcaption>
</figure>

每个候选改动都在同一批场景上测量，峰值分配内存与耗时一起记录：更快但分配更多的路径不算胜利。下表中的
百分比变化就是保留一个改动的依据，而场景名保持稳定，后面的轮次才能和这一轮对比。

## 已应用的优化

| 区域 | 改动 |
|---|---|
| 流数据块构建 | `invoke` / `run` 改用 `execute_quiet`；values、debug、task、updates、usage、custom 与 message 数据块只在 API 真正流式时构建（`stream_with` / `stream_modes_with`） |
| 临时通道 | `clear_ephemeral` 报告是否有变化；常见情况下跳过每个 superstep 的第二次 `values_to_state` |
| 通道合并 | `apply_updates` 借用当前通道值，而不是在每次 reducer 之前克隆它 |
| 消息 reducer | 每次合并用一个 `HashMap` id 索引，取代对每条入站消息的线性扫描（原本是 O(n·m)）；入站数组是借用，不是克隆 |
| 检查点互操作 id | LangGraph SQLite sidecar 存储公开的十六进制 id；没有行为成本 |
| 恢复绑定、延迟节点、结束持久化 | 评审发现的一致性修复，预期没有基准回归 |

## 实测结果（Rust 原生）

下表中每个**改动后**的数字都是某个场景的中位数；"改动前"一列是同一场景在上一个构建上的结果。

| 场景 | 改动前 | 改动后 | 变化 |
|---|---|---|---|
| `linear_10` | 45.15 µs | 30.01 µs | **-33.5%** |
| `loop_50` | 225.64 µs | 150.13 µs | **-33.5%** |
| `fanout_4` | 319.01 µs | 251.03 µs | **-21.3%** |
| `checkpoint_5` | 64.63 µs | 54.08 µs | **-16.3%** |
| `build_compile` | 13.13 µs | 10.77 µs | -18.0% |
| `scale_100` | 502.90 µs | 282.40 µs | **-43.8%** |
| `mt_8x_linear_10` | 13.16 µs | 7.18 µs | **-45.4%** |

峰值分配内存持平或略有改善（`mem_linear_10` 7.2 → 6.8 KiB，`mem_loop_50` 15.9 → 15.5 KiB）。

在这些场景上，Rust 原生现在比 Python LangGraph 1.2.22 快约 66–81 倍（`mt_8x_linear_10` 吞吐约
314 倍）。原始数据：`benchmarks/results/latest.json`；报告：`benchmarks/RESULTS.md`。

## 仍然值得做的优化

下表的清单是这次审计留下的待办，保持当初写下的顺序，方便后续轮次逐项核对。

> **历史说明。** 清单中的几项已在后续轮次实现 —— 检查点共享（第 10/13/19/20/22 轮）、按写入通道
> 递增版本号（第 12 轮）、`apply_updates` 的借用与移动代替克隆（第 11 轮）、历史分页（第 6 轮）。
> 当前数字见[性能报告](performance-report.md)；这里的每一行保留下来，是为了展示当时考虑过什么。

1. **同步扇出的线程创建**：每个 superstep 的每个任务一个 OS 线程；`fanout_4` 的单节点成本仍是内联
   节点的约 12 倍。受作用域约束的线程池或 rayon 会是下一个大收益。
2. **检查点保存的拷贝**：每次保存都有 `persisted_values` + `checkpoint.clone()` + 待执行任务克隆；
   改用 `Arc<Checkpoint>`，或按引用持久化并传入已知的变更通道集合，而不是逐值比较。
3. **`Topic(accumulate=true)`** 每个 superstep 仍会克隆整个累积数组。
4. **`values_to_state`** 每次调用仍会序列化 `S::default()` 并深拷贝映射；缓存序列化后的默认值，或
   直接对类型化状态应用更新，会对大状态有帮助。
5. **异步运行时**：每次尝试都有 `join_all` + `Box::pin`；可复用的检查点写入器；异步 Redis put 仍是
   3 次串行 RTT。
6. **历史读取**：`get_state_history_filtered_in` 是 O(n²) 且克隆完整历史；Redis 的历史与 latest 使用
   N+1 次往返。
7. **Python 绑定**：每节点回调安装、JSON 状态转换、int/float 提取顺序。
8. **基准框架**：迁移到 criterion 与百分位数，并加入消息密集、异步、流式、子图与历史场景来守住这些
   区域。

## 内核缓存之后的复测

同一台机器上的同一批场景，在内核缓存工作之后：

| 场景 | 第 3 轮 | 最新 |
|---|---|---|
| linear_10 | 30.01 µs | 28.80 µs |
| loop_50 | 150.13 µs | 137.30 µs |
| fanout_4 | 251.03 µs | 220.36 µs |
| checkpoint_5 | 54.08 µs | 45.39 µs |
| scale_100 | 282.40 µs | 239.82 µs |
| mt_8x_linear_10 | 7.18 µs | 7.35 µs |

在这些场景上，Rust 原生现在比 Python LangGraph 快约 78-108 倍。

## 最新基准

最后一轮在适配层重构以及 Topic 与缓存工作之后，对 Python LangGraph 1.2.22 的测量：

| 场景 | Rust 原生 | Python LangGraph | 加速比 |
|---|---|---|---|
| linear_10 | 27.15 µs | 2,054.22 µs | 75.7x |
| loop_50 | 129.82 µs | 12,377.14 µs | 95.3x |
| fanout_4 | 233.34 µs | 2,440.71 µs | 10.5x |
| checkpoint_5 | 49.97 µs | 3,926.57 µs | 78.6x |
| scale_100 | 255.21 µs | 18,210.23 µs | 71.4x |
| mt_8x_linear_10 | 6.17 µs | 2,015.58 µs | 326.8x |

离理论下界还差多少，从这些数字里看得出来：`fanout_4` 是唯一提速比其余低一个数量级的场景，而这正是
上面待办清单点名的线程创建成本。

## 下一步

- [参与贡献](contributing/index.md) — 构建、测试、代码布局与一次改动的要求
- [常见问题](faq.md) — 常见问题的简短回答
- [许可](license.md) — MIT 许可，以及第三方依赖的许可
