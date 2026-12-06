# serverless-runtime-warm-start-reuse-validator
验证 warm sandbox、全局状态和租户隔离

## 功能

`src/warm-pool.js` 实现 `WarmPool`，输入 function version、sandbox、runtime、
global state、tmp files、tenant 和 reuse 事件，计算每个请求可复用的实例与
必须清理的状态：

- `acquire(request)`：按 tenant + runtime 匹配 idle 实例；版本一致走
  `warm-reuse`（清理残留全局变量与临时文件），版本不一致走 `reset-reuse`
  （全量重置并切换版本），无候选则 `cold-start`。
- `forceAssign(request, sandboxId)`：校验强制复用，检出 `concurrent-reuse`、
  `tenant-isolation`、`runtime-mismatch`、`stale-version`、`state-leak`
  五类错误复用。
- `polluted()` / `recoveryOrder()` / `recover()`：输出污染实例、恢复顺序
  （隔离违规 > 版本重置 > 状态清理，同级按污染量降序）并执行恢复。
- `simulate(events)`：按事件流（`sandbox` / `request_start` / `request_end` /
  `version_update` / `force_assign`）回放并输出完整报告。

## 测试

```sh
node --test
```
