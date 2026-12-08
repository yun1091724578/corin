# ADR 0005：信任模型与插件来源边界

- **状态**：已接受（2026-11-07；2026-12-08 随 `0.4.0` 移除 T2 载体同步收口）
- **日期**：2026-11-07（修订 2026-12-08）
- **依据**：`README.md`、`docs/support-contract.md`、[ADR 0001](0001-second-carrier.md)、[ADR 0009](0009-rsi-deployment-substrate.md)、[ADR 0014](0014-carrier-unified-pipeline-span-tree-interceptors-and-t3-parity.md)
- **决定摘要**：本仓区分 **T1（同进程可信组件）** 与 **T3（独立进程故障域隔离）** 两层运行边界。T1 与宿主同信任域；T3 提供独立地址空间、环境变量凭据清洗、OS 进程树回收、SHA-256 二进制固定、IO JSON Schema 门禁与显式 fail-closed `SandboxPolicy`，但**不承诺**仅靠 SDK 即可构成多租户 OS/Wasm 安全沙箱。来源治理与审批属于准入与产品边界，不替代执行隔离。

---

## 1. 第一性原理

### 1.1 不可违背的执行事实

1. **T1 同进程插件与宿主共享地址空间、权限和生命周期。**
   `realm` / `scope` 只提供可见性隔离，不是安全边界。
2. **协作式取消不能强杀阻塞系统调用。**
   `CancelToken` 与 Drop-to-Cancel 依赖任务协作检查；若需要硬终止失控计算，必须将其放入 T3 子进程，由宿主经 OS 进程树机制终止。
3. **Rust 内存安全不等于资源安全。**
   语言级安全不能阻止逻辑内存泄漏、无界队列或恶意 I/O；硬资源限制需依赖 T3 的 OS 边界（Job Object / cgroup / rlimit）。
4. **插件自述不等于授权。**
   `inject` / `optional_inject` / `provision` / `schema` 均为插件自述；调用授权由宿主控制面（`CallAuthHook` / `MethodAllowList` / `CallInterceptor`）与产品审批层执行。
5. **信任是传递的。**
   若构建流水线、制品仓或宿主凭据被攻破，来源校验也会失效。

### 1.2 由此推出的产品结论

- **T1**：仅承载与宿主同仓库或经严格人工 review 的第一方可信组件；
- **T3**：承载独立演进插件、跨语言 worker、需要崩溃/卡死故障域隔离的组件，以及经受审演化流水线产出的 RSI 变体；
- **不可信第三方 / 未审恶意代码**：必须在 T3 外层通过 `ProcessLauncher` 叠加容器、MicroVM、OS 沙箱或 Wasm 运行时，绝不能假设 `rust-cordis-process` 默认配置构成多租户安全沙箱。

---

## 2. 载体信任域与纵深防御

| 载体 | 信任域与边界 | SDK 内置机制 | 不承诺 |
|---|---|---|---|
| **T1**（进程内原生） | 与宿主同信任域 | Fiber 生命周期监督、`MethodAllowList` / `CallAuthHook` / `CallInterceptor` / `TraceSink`、`spawn_scoped` 取消与三段停机预算 | 安全沙箱、per-plugin 硬内存上限、强杀阻塞线程 |
| **T3**（`rust-cordis-process`） | 独立地址空间与故障域 | 清空并白名单过滤子进程环境变量、OS 进程树回收（Windows Job Object / Unix PGID）、内存与进程数限制（`JobLimits`）、`expected_sha256` 二进制指纹固定、`MethodIoSchema` 输入/输出校验、显式 fail-closed `SandboxPolicy`（`Advisory` / `Strict`） | 多租户安全沙箱、无额外配置的完整文件系统/网络隔离 |

---

## 3. 演化产物（RSI）与受审流水线准入

自我改进/演化循环产出的候选变体属于模型生成代码：

1. **严禁直接合入 T1 宿主进程**，必须在独立 T3 子进程中以候选变体方式运行与评估；
2. 审查对象上移到**评估流水线、IO Schema 契约门禁与选择/回滚策略**；
3. 每个候选变体在启动前须通过 `WorkerSpec::expected_sha256` 固定二进制指纹，并通过 `TraceRecord.variant_sha256` 绑定全链路观测归因；
4. 准入决策与回滚触发由外部演化控制器/宿主产品持有，内核与 T3 载体只提供确定的执行、门禁与观测原语。
