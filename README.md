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

## 已验证读取（演练读取协议）

演练不再把顶层 `checksum` 字段当作通行证，而是从只读内容源读取真实字节、
逐段封存，并用「内容身份 + 介质世代」判断证据是否仍然有效。

- 每个祖先的内容身份由账本行派生；介质世代（`media_generation`）在替换、
  迁移或损坏时递增。快照 ID 不变但介质被替换时，旧的“已校验”证明不得复用。
- 同一大祖先仅在内容身份与读取世代都仍然覆盖时共享，跨分支的两份承诺
  共读一次；一个分支读取失败不会误伤无债务的另一分支。
- 每个成功视图封存在 `read_views`，绑定「承诺 ID + 版本」；旧版本的证明
  不能冒充新版本，延长后的新演练必须重新建立覆盖当前版本的视图。

读取协议（`exercise` 载荷的 `protocol` 字段）：

- `lease`（默认）：视图期间对所有祖先取得固定读取租约，逐段对租约世代校验，
  视图完成后再核对世代。冲突的介质替换会被延后到租约释放，因此得到一份
  可解释的完整视图，绝不把替换前/后的字节拼成从未存在的成功镜像。
- `reread`：逐段校验并在结束时核对世代，允许替换继续；世代移动时丢弃
  半成品视图并重试一次，仍无法得到一致视图则失败而非伪造成功。

证据包含实际字节（每段 sha256）、本次读取次数、每个祖先的累计访问计数、
共享读取数、世代映射与封存证明，而非仅缓存命中率。

后续边界：跨区域副本、密钥过期、多卷一致性、合同转让、冷归档回温、
演练资源预算、格式代际转换和客户证据签章。
