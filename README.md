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

后续边界：跨区域副本、密钥过期、多卷一致性、合同转让、冷归档回温、
演练资源预算、格式代际转换和客户证据签章。
