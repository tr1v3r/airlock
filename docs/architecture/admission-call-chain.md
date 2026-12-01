# 请求准入与额度租约

```mermaid
flowchart TD
  A["AcquireNFor"] --> B{"没有等待者且剩余容量足够？"}
  B -->|是| P["发出整个 Permit"]
  B -->|否| Q["有界队列：选择租户并保护队首"]
  Q -->|权重可完整满足| P
  P --> R["Release：归还本地权重并重新调度"]
  S["Shared.AcquireNFor"] --> D["Driver.Submit"]
  D -->|Queued| O["用原请求身份 Observe"]
  D -->|Granted| L["校验权重和有效期，返回 Lease"]
  O -->|Granted| L
  L --> X["续租、释放或到期"]
  M["budget.Manager 控制循环"] -->|申请整块额度| S
  L --> H["有效 chunk 决定本地容量"]
  H --> B
  U["Manager.Acquire"] -->|逐请求准入| B
```

本地等待者获批后，迟到的取消仍会返回 Permit，调用方负责释放。分层预算中，释放 Permit 只减少本地占用；控制循环独立决定何时归还整块额度。[本地准入](../../airlock.go#L203) · [共享申请](../../shared.go#L143) · [逐请求准入](../../budget/manager.go#L305) · [预算控制循环](../../budget/manager.go#L594)

## 待验证：网关失联后，在途工作重叠多久？

网关 A 与共享池失联时，租约可以先于业务工作到期。现有回归测试覆盖了 A 的有效额度降至 2、在途权重仍为 3 时拒绝新请求。两个网关实际执行的工作重叠多久，仍需在目标部署中测量。[本地失租回归](../../budget/regression_test.go#L211)

用池容量为 1 的双网关环境，让 A 持有 Permit 并运行超过一个 TTL 的可观测任务，仅中断 A 到共享后端的连接。让 B 申请同一池的容量。记录 A、B 业务的开始与结束时间、共享租约的到期和再授予时间，以及各网关的 Held 和 InUse。以业务执行区间的交集计算重叠时长，并报告峰值执行权重；单独记录应用是否因失租而主动停止工作。
