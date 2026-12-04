# 性能审计与优化结果

<p class="subtitle">数字背后的审计，包括被回退的实验。</p>

这次审计由静态源码复查（Claude Code）加上仓库自带的基准套件完成（`python benchmarks/run.py`，
release 构建，Windows 11，每次运行在同一台机器上）。

## 已应用的优化

| 区域 | 改动 |
| --- | --- |
| 流式块构造 | `invoke`/`run` 改用 `execute_quiet`；只有在 API 真正流式时（`stream_with`/`stream_modes_with`）才构造 values/debug/task/updates/usage/custom/message 块。 |
| Ephemeral 通道 | `clear_ephemeral` 报告是否有变化；常见情况下跳过每步的第二次 `values_to_state`。 |
| 通道合并 | `apply_updates` 借用当前通道值，不再在每个 reducer 前克隆。 |
| messages reducer | 每次合并建一个 `HashMap` id 索引，取代每条消息线性扫描（原为 O(n·m)）；入参数组借用而非克隆。 |
| 检查点互通 id | LangGraph SQLite sidecar 存公开的十六进制 id；无行为代价。 |
| resume 绑定 / deferred / finish 持久化 | 复查发现并修掉的正确性问题（预期无基准回归）。 |

## 实测结果（Rust 原生，ns/op）

每根柱子是该场景**优化之后**的数值；下方表格同时给出"之前"的值与变化百分比。

```mermaid
xychart-beta
    title "优化后：各场景的微秒数（Rust 原生）"
    x-axis [linear_10, loop_50, fanout_4, checkpoint_5, build_compile, scale_100, mt_8x]
    y-axis "微秒" 0 --> 300
    bar [30.01, 150.13, 251.03, 54.08, 10.77, 282.40, 7.18]
```



| 场景 | 之前 | 之后 | 变化 |
| --- | ---: | ---: | ---: |
| `linear_10` | 45.15 µs | 30.01 µs | **-33.5%** |
| `loop_50` | 225.64 µs | 150.13 µs | **-33.5%** |
| `fanout_4` | 319.01 µs | 251.03 µs | **-21.3%** |
| `checkpoint_5` | 64.63 µs | 54.08 µs | **-16.3%** |
| `build_compile` | 13.13 µs | 10.77 µs | -18.0% |
| `scale_100` | 502.90 µs | 282.40 µs | **-43.8%** |
| `mt_8x_linear_10` | 13.16 µs | 7.18 µs | **-45.4%** |

峰值内存持平或略有下降（`mem_linear_10` 7.2 → 6.8 KiB，`mem_loop_50` 15.9 → 15.5 KiB）。

Rust 原生在这些场景上比 Python LangGraph 1.2.22 快约 66-81 倍（`mt_8x_linear_10` 吞吐约 314 倍）。
原始数据：`benchmarks/results/latest.json`，报告：`benchmarks/RESULTS.md`。

## 剩余的高价值优化（本次审计时的状态）

> **历史说明。** 本页记录的是产出上面这些数字的那次审计。清单里的多项后来已经实现 —— 检查点共享
> （第 10/13/19/20/22 轮）、按写入通道推导版本号（第 12 轮）、`apply_updates` 借用与移动替代克隆
> （第 11 轮）、历史分页（第 6 轮）。当前数字见[性能报告](performance-report.md)；保留本清单是为了
> 记录当初考虑过什么。

1. **同步扇出的线程创建**：每个 superstep 每个任务一个 OS 线程；`fanout_4` 的单节点成本仍是内联节点的
   ~12 倍。带作用域的线程池 / rayon 会是下一个大收益。
2. **检查点保存的拷贝**：每次保存都有 `persisted_values` + `checkpoint.clone()` + pending 任务克隆；
   可以改用 `Arc<Checkpoint>`，或按引用持久化并直接传入已知的变更通道集合，而不是逐值比较。
3. **`Topic(accumulate=true)`** 仍然每个 superstep 克隆整个累积数组。
4. **`values_to_state`** 每次调用仍序列化 `S::default()` 并深拷贝整个 map；缓存序列化默认值、或直接
   对类型化状态应用更新，对大状态会有帮助。
5. **异步运行时**：每次尝试都有 `join_all` + `Box::pin`；检查点写入器可复用；异步 Redis put 是 3 次
   串行 RTT。
6. **历史读取**：`get_state_history_filtered_in` 是 O(n²) 且克隆整个历史；Redis 的 history/latest 是
   N+1 次往返。
7. **Python 绑定**：每个节点安装回调、JSON 状态转换、int/float 的提取顺序。
8. **基准框架**：迁到 criterion/分位数，并补充消息密集、异步、流式、子图与历史场景来守住这些区域。

## 内核缓存后的复测（同一台机器）

| 场景 | 第 3 轮 | 最新 |
| --- | ---: | ---: |
| linear_10 | 30.01 µs | 28.80 µs |
| loop_50 | 150.13 µs | 137.30 µs |
| fanout_4 | 251.03 µs | 220.36 µs |
| checkpoint_5 | 54.08 µs | 45.39 µs |
| scale_100 | 282.40 µs | 239.82 µs |
| mt_8x_linear_10 | 7.18 µs | 7.35 µs |

在这些场景上，Rust 原生比 Python LangGraph 快约 78-108 倍。

## 最新基准（适配层/重构 + Topic/缓存之后）

| 场景 | Rust 原生 | Python LangGraph | 加速比 |
| --- | ---: | ---: | ---: |
| linear_10 | 27.15 µs | 2,054.22 µs | 75.7x |
| loop_50 | 129.82 µs | 12,377.14 µs | 95.3x |
| fanout_4 | 233.34 µs | 2,440.71 µs | 10.5x |
| checkpoint_5 | 49.97 µs | 3,926.57 µs | 78.6x |
| scale_100 | 255.21 µs | 18,210.23 µs | 71.4x |
| mt_8x_linear_10 | 6.17 µs | 2,015.58 µs | 326.8x |

## 下一步

- [参与贡献](contributing/index.md) — 构建、测试、代码布局与一次改动的要求
- [常见问题](faq.md) — 常见问题的简短回答
- [许可](license.md) — MIT 许可，以及第三方依赖的许可
