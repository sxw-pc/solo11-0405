# 快照复原点承诺与祖先债务结算台

离线 Python/SQLite 模拟快照祖先链、带期限的恢复承诺及真实演练证明。
承诺为每个祖先登记债务；同一个根节点上两条分支各有独立合同。
一份合同过期或释放，不会解除另一份合同的保全义务。
演练失败会暂停承诺，祖先债务仍保全到期限或明确释放；下一次签发
必须先取得新的成功证明。承诺 ID 始终绑定同一恢复点。

```bash
python -m pip install . --no-deps --no-build-isolation
python -m restore_promise snapshot --fixture fixtures/snapshot-normal.json --db demo.sqlite
python -m restore_promise promise --fixture fixtures/promise-normal.json --db demo.sqlite
python -m restore_promise exercise --fixture fixtures/exercise-normal.json --db demo.sqlite
python examples/demo.py
python -m unittest discover -s tests -v
```

` snapshot-failure.json`、`promise-failure.json`、`exercise-failure.json` 展示
缺失祖先、无效承诺和演练摘要不符。每个命令从真实 SQLite 记录产生结果；
同事件重试保持原结论，矛盾重放拒绝。真实 CSI 和云快照服务不在首版范围。

## 祖先债务索引

原始承诺（`promises`）与签发/续约/释放事件是事实来源；`debt_index` 只是
可局部重建的物化视图：每个承诺对其链上每个祖先存一条带成员证明（链位置
`position` + 签发时链摘要 `chain_digest`）的期限。按承诺维护的水位线
`debt_watermark` 让覆盖范围可观察——一个祖先只有在所有可能覆盖它的承诺
都追平后才算完整覆盖，缺项绝不被当成零引用。

- `promise.rebuild(con, ancestor_id=None, limit=None, at=None)`：局部或全局
  重建，可限定本次追平的承诺数；完整覆盖的无关祖先不被进行中的全局重建阻塞。
- `promise.debt_view(con, ancestor_id, at)`：可观察访问，返回成员证明、有效
  保全承诺与覆盖缺口；索引落后时自动做该祖先的局部重建，受限未追平则显式
  返回 `debt_index_stale` 而非放行删除。
- `promise.stats(con)`：首次建索引（`build.initial_entries`）与之后的在线
  增量（`build.incremental_entries`）、完整/受阻/恢复访问分开计数，计数持久化。
- 删除准备把当时的债务指纹写入 `debt_coverage`；准备与债务增量竞争时，提交
  复核指纹，变化则以 `debt_coverage_changed` 拦截，旧删除事实不被改写。

`suspended` 不等于 `released`：暂停承诺仍保全整条实际祖先链到期限，只有
明确释放或到期才解除；共享分支上释放一份不解除另一份的责任。

后续边界：跨区域副本、密钥过期、多卷一致性、合同转让、冷归档回温、
演练资源预算、格式代际转换和客户证据签章。
