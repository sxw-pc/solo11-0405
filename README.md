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

## 混合格式与解释器代际

每个增量快照可携带编码负载，登记时固定两种相互独立的身份：

- **编码身份**：对实际存储字节取 SHA-256，写入 `snapshots.checksum`，
  字节被篡改即与登记值不符；
- **逻辑身份**：按节点真实语义重放到该节点的逻辑镜像摘要
  （`snapshot_contents.logical_digest`），同一逻辑内容可有多种编码。

两代格式由各自的解释器版本解释，登记在 `interpreters` 表：

- `legacy-ordered`（`legacy/1`）：有序操作表，`set` 为显式赋值，
  `delete` 为显式删除标记，删除不会因键缺失而被重新继承出来；
- `sparse-segments`（`sparse/N`）：区段表，未出现的键走稀疏继承，
  区段内先赋值后删除，后段覆盖前段，删除后重建可以复活键。

恢复链按各节点登记的真实解释器**依序**重放；未知格式、缺解释器、
解释器已停用或内容损坏一律硬失败，绝不回退成空增量。

`interpreter` 命令登记新一代解释器或停用旧版本（停用不可逆）。
`convert` 命令走“等价验证新副本”路线：原快照字节与既有承诺所指字节
保持不变，新产物单独存入 `converted_contents`，可追溯到源节点、源编码
与所用解释器；每个节点都用整链重放对照独立参考摘要验证后才标记
`validated`。支持 `interrupt_after` 模拟中断与 `resume` 续作——
半完成转换不会让旧承诺在旧解释器停用后显得有效，未验证节点没有可读副本。

演练证据（`exercises.evidence`）逐节点记录实际使用的编码、格式、
解释器与逻辑摘要。停用旧解释器后，历史证明保留，但当前恢复资格按实际
可用内容与解释器重算；旧成功不能复制给新版本，必须重新演练。

后续边界：跨区域副本、密钥过期、多卷一致性、合同转让、冷归档回温、
演练资源预算、客户证据签章。

