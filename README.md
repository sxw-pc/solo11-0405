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

## 冷层回温（cold rehydration）

叶快照即使已经在热层，恢复仍要等共同冷根；根尾部损坏时不能因为叶 ready
就给承诺盖成功章。冷层回温由两个独立的本地库和一个确定性引擎承担：

- `restore_promise/cold.py`：冷层库。镜像被拆成带 sha256 摘要的**真实字节
  片段**；取回会排队、分段返回，支持瞬时失败（重试）与永久损坏注入，延迟可调。
  取回任务（`fetch_jobs`）和每次尝试（`fetch_attempts`）都落库，中断重启继续
  同一任务，不重复制造副作用。
- `restore_promise/hot.py`：热层内容源。容量有界，只保存**已验证**片段 blob；
  驻留内容按引用计数共享，任务引用（`task_refs`）、传输队列（`transfers`）和
  持久化模拟时钟都在库里。一个调用者取消只会减少自己的引用，删不掉另一条
  分支仍需的数据，且空间只退还一次。
- `restore_promise/rehydration.py`：引擎。采用**可验证片段边界上的流水取回**
  （不是整份隔离区方案）：片段一到就重算摘要、通过才入热层，已证明片段可提早
  消化而无需为整份内容预留热空间；尾部失败只留下部分进度，任务绝不标记完成。
  所有完成时间由模拟时钟按冷延迟 + 带宽传输时间真实计得，fixture 无法声明完成。

承诺签发（`promise.issue`）即为整条祖先链开一个**版本化**回温任务
（`rh:<承诺ID>:v<版本>`）；演练（`exercise.run`）在引擎在场时要求任务在承诺
期限前完成，并当场把每个热层 blob 对照冷层清单重新验摘要。片段缺失、摘要不符、
任务失败、热空间耗尽或完成时刻逾期，演练都只能失败。取消与释放通过引用计数
复用已验证的共享冷祖先；释放后重新提交的承诺拿到新任务 id，即使旧缓存命中也
不能当作新内容，必须按自己的新期限重新裁定，而旧成功证明保留历史归属。

`tests/test_cold_rehydration.py` 串起共享根复用、取消隔离、尾损坏、容量耗尽、
逾期、中断重启续跑，以及释放后提高冷层延迟的新承诺重裁定；断言直接从冷、热
两个 SQLite 库读出片段与任务引用。

后续边界：跨区域副本、密钥过期、多卷一致性、合同转让、
演练资源预算、格式代际转换和客户证据签章。
