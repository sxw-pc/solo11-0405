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

`snapshot-failure.json`、`promise-failure.json`、`exercise-failure.json` 展示
缺失祖先、无效承诺和演练摘要不符。每个命令从真实 SQLite 记录产生结果；
同事件重试保持原结论，矛盾重放拒绝。真实 CSI 和云快照服务不在首版范围。

## 多卷一致性采集

`volume`、`tx-prepare`、`tx-apply`、`tx-commit`、`tx-abort` 维护两个键值卷
和跨卷转账：prepare 封存涉及键旧值，apply 分卷落地，双卷都应用才可 commit。
`capture`、`capture-advance`、`capture-status` 驱动卷组采集。策略选择
**等待在途事务结束后协调冻结**（记录在每条采集证据的 `strategy` 字段）：
对"扣款已落 A、转入未落 B"的在途事务，逐卷日志校正需要跨卷追踪事务边界
才能决定哪一半属于切面；先静候再逐卷冻结复制，切面天然原子——开始时
未提交的事务要么整体包含（静候期间提交）要么整体排除（回滚），绝不撕裂。
barrier 只拦截涉及成员卷的新事务，无关卷照常可写；采集日志
（`capture_events`）记录每笔写入何时被阻塞、何时获准继续。

每次 `capture-advance` 持久化一步（冻结 → 逐卷复制 → 逐卷解冻），进程可在
任意两步之间退出，重启后沿原采集身份推进；半份镜像尚未登记快照，不能签发
承诺。采集完成时，成员镜像与证据绑定为快照链上的 `group-<capture>` 恢复点，
由原有 promise/exercise/report 流程引用；演练只从封存镜像重建整组余额并
重算成员与组摘要，改坏任一成员镜像即失败并暂停承诺，绝不从在线卷补齐。

```bash
python -m restore_promise volume --fixture fixtures/volume-a.json --db demo.sqlite
python -m restore_promise capture --fixture fixtures/capture-begin.json --db demo.sqlite
python -m restore_promise capture-advance --fixture fixtures/capture-advance.json --db demo.sqlite
python -m restore_promise capture-status --fixture fixtures/capture-status.json --db demo.sqlite
```

后续边界：跨区域副本、密钥过期、合同转让、冷归档回温、
演练资源预算、格式代际转换和客户证据签章。
