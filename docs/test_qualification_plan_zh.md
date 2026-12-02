# Redis GunYu 全项目测试与发布验收方案

本方案用于验收一个确定的 GunYu 候选版本。交付结果应说明哪些配置可以使用、故障后哪些写入能安全恢复，以及验证过的负载和时长。覆盖范围从源 Redis 的 PSYNC、RDB/AOF 和本地 channel，一直到目标 Redis 的业务值、持久断点、双向元数据和运维接口。

**上一轮执行已由测试方反馈全部通过。本轮新增用例见第 5.1 节，按新场次独立留证。** 第 2 节是设计时对测试机的只读盘点。下文的重复次数、空间余量和性能对照阈值是执行建议。已有产品边界以仓库配置、断点协议和发布门禁为准。

> **验收范围更新**：etcd 选举后端已下线。发布验收仅验证仍受支持的 Redis 选举后端，etcd 专项的历史结果不计入放行判定。

## 1. 验收对象与优先级

- 冻结候选源码和实际测试代码。设计时工作区以 `4d4a842` 为基底，同时有暂存、未暂存和未跟踪的实现、回归测试与夹具。执行时记录完整 HEAD、两份 diff，以及候选文件清单与内容哈希，包括新增的 RDB 夹具。传输使用经过核对的源码快照，在远端核对哈希并保留可供 runner 读取的 Git 版本信息。另存 GunYu、Redis、redis-cli、旧版二进制的 SHA-256。不能仅用 HEAD 重建本次候选。
- 将历史问题按原始断言编号登记，关联后续修复、普通 CI 或独立标签入口、候选版实测证据。M6 历史记录是 **13,019 / 14,461 条语句，90.03%**；随后还有生产代码修复，分母可能变化。历史报告中的红、绿状态都要在候选版重新判定。[覆盖率计划](coverage_tasks/05_next_coverage_plan.md) · [独立红测及后续修复](coverage_tasks/06_independent_red_tests.md)
- **P0** 优先验证会丢写、重放非幂等写、无限回环、写错 DB/槽、删错断点或把失败报为成功的路径。先跑这些用例，再投入长稳资源。**P1** 覆盖所有对外承诺的配置、拓扑、工具、操作和依赖。**发布资格** 另外绑定 Redis 精确版本、GunYu 模式、旧版来源、实际观测时长和基准参数。本轮性能与耐久合计限时 120 分钟。

## 2. 测试机与磁盘预算

| 只读盘点项 | 观测值 | 执行安排 |
| --- | --- | --- |
| `ken@172.28.49.221` | Linux amd64，16 个逻辑 CPU，31 GiB 内存，当时可用约 15 GiB，swap 已用约 3.8 GiB | 一次运行一个多节点环境。基准与其他负载分开，保存运行前后 load、可用内存、swap 和 I/O |
| 根分区 | ext4，约 109 GiB，已用 92%，普通用户可用 **9.15 GiB**。`$HOME`、`/tmp`、`/var/tmp`、Docker 根目录 `/var/lib/docker` 共盘 | 所有预算按文件系统汇总。换临时目录、用 Docker 卷都不会增加这块盘的容量 |
| 其他挂载 | Windows NTFS 卷已用 94%，约余 24 GiB。`/dev/shm` 为 tmpfs | 本方案使用 Linux 文件系统做持久化验收。内存盘只适用于有上限的临时夹具，运行结果不能证明磁盘恢复 |
| 工具 | `/usr/local/go/bin/go` 为 1.23.0，Docker 服务可用。非交互 PATH 未找到成对的 Redis 工具。项目 `go.mod` 声明 Go 1.20 | 显式选择 Go 和同一安装目录的 Redis server/cli。优先复用经版本及哈希确认的工具；声明的 Go 基线另在相应工具链验证。Modules 先检查固定 digest 是否已缓存 |

**启动预算。** 对每个会增长的文件系统重测可用空间 `F`。本机根分区建议保留 `R = 6 GiB` 给系统；任务预算取 `(F − R) / 1.5`。1.5 是试跑后的峰值余量。按盘点值，根分区可安排的**单任务预计新增峰值约 2.1 GiB**。这不是每个进程的额度。工具下载/解包、Go module/build/race 缓存、场景自建 gocache、Docker 新层、两端及副本 Redis、RDB/AOF 重写、GunYu store、日志、归档临时双份全部计入。未知峰值的轻量场景先在限额目录或隔离卷试跑并采样；同一 runner 的容量数据才能用于放大。

**分配工作。** 当前机器优先做预编译后二进制黑盒、小数据故障和恢复实验。冷编译、race、拉镜像先核算缓存增量，必要时在容量充足的构建环境运行并保留平台与哈希。双向长稳脚本为每个方向配置 4 GiB 的 storer GC 目标，两条链路名义保留量合计 8 GiB。GC 每 30 秒触发，活跃段、多个输入、RDB 和回收延迟都可能抬高峰值，另须计入 Redis、副本和临时文件。本轮两小时测试优先复用已编译的工具，小键空间起步。用预热时的占用、写入增长率和已知的 RDB/重写峰值核算本轮预算。根盘能容纳时直接执行，超出时将 Redis、GunYu store 及临时缓存放到独立 Linux 测试卷，再核对系统盘余量。[长稳配置](../tests/bisync/run_category9.sh)

**保护与回收。**

1. 普通 `ken` 运行。每个阶段分配独立 `run-id`、工作目录、`TMPDIR`、产物根、测试前缀、Redis 配置、PID 和数据/总线/HTTP 端口。使用本轮独占的网络命名空间或隔离容器运行会按端口发 `SHUTDOWN` 或尝试改临时端口 sysctl 的脚本，避免触达宿主监听器。需要准备命名空间或挂载测试卷时才使用提供的管理员账号。优先由 runner 在回环地址创建 Redis。Modules 套件还应核对 Docker daemon 实际发布端口的位置与绑定范围，仅在本轮隔离环境内开放。外部目标套件使用自建集群包装器，记录 `ALLOW_DESTRUCTIVE_REDIS_TESTS=1` 和该环境唯一的 `TEST_ENVIRONMENT_ID`。任何非回环破坏性目标另需明确指定且满足仓库的额外授权条件。[外部集群包装器](../tests/integration/run_external_cluster_regression.sh) · [端口处理](../tests/bisync/lib/redis_env.sh)
2. 每 30 秒采 `df`、inode、任务目录分项大小与资源增长率。小文件场景同样检查 inode。预计下个采样周期加停机期间会触及保留线时，立即停压、停本轮进程、保存日志尾部与诊断；配额先于宿主磁盘阻断写入。磁盘满测试只在有硬限额的独占卷内注入。下档启动前用实际数据重新预算。
3. 每场结束先导出清单、断言、差异、故障时间线、门禁结果和最小复现，回传并校验 SHA-256。成功场次按本轮目录白名单回收可重建缓存、二进制及临时数据；失败场次优先留最小损坏文件、断点快照和原始错误。清理前核实 PID 启动信息和所属目录，清理后核对监听、容器、挂载和剩余空间。保留首次失败证据，避免同名 runner 下次清空。宿主已有文件、Windows 卷、全局 Docker 和 Go 缓存均不纳入回收。

## 3. 配置、拓扑与版本矩阵

| 维度 | 必测组合 | 边界和抽样办法 |
| --- | --- | --- |
| 单向 | standalone→standalone、standalone→Cluster、Cluster→standalone、Cluster→Cluster，分别 `sync`、`pipeline` | 7.4.1 八格均验证全量、增量、离线写、冷启动。Cluster 输出仅 DB0；覆盖 DB 映射和错误配置。单向 `parallel` 应在启动前拒绝 |
| 双向 | standalone↔standalone、Cluster↔Cluster，各自 `sync`、`pipeline`、`parallel` | 7.4.1 六格运行双端写、镜像抑制和单方向离线恢复。Cluster 三模式另做事务和故障矩阵；混合双向如纳入支持声明，单列资格，不从单向混合拓扑外推 |
| Sentinel 与 GunYu HA | 单向两种模式，Sentinel 分别作为源、目标、两端；对侧取 standalone 或 Cluster。源选择 master/slave/prefer_slave，目标跟随当前 master | 覆盖副本失联、Sentinel 少数节点失联、源/目标分别换主和两个 GunYu 竞争。任一端配置 Sentinel + bisync 均应拒绝。验证 Redis 选举后端 |
| 存储和回放 | `storer` 与 `memory`；断点开/关、事务开/关、具备或缺少事务条件、源/目标持久化策略、过滤及冲突策略 | 固定同一数据集比较两类 channel；重启后磁盘可复用，内存只能依赖源 backlog 或全量。记录实际走到的回放分支。合法低风险组合做两两覆盖；断点×模式×故障窗口、目标槽×事务×重定向逐项强制覆盖 |
| 版本 | Redis **7.4.1** 跑完整功能矩阵和本轮限时性能、耐久测试；**8.0.0、8.6.2** 各做同版本集成、E2E 和版本特有格式。7.4.1→8、8→7.4.1 分方向测迁移 | 跨版本覆盖三类数据：公共命令、源端新命令、不同 RDB 格式/模块对象。为每项指定成功、显式拒绝、按配置跳过或有据可查的降级。对文档提及的旧版本范围，以 4.0、5.0、6.2、7.0、7.2 的固定补丁版本抽测 RDB/PSYNC/命令边界。记录确切通过的版本与功能 |
| 平台和发布物 | Linux amd64 真进程；Go 1.20 基线与实际构建版本分别留证，复用 Linux/macOS 静态 CI。对拟发布的其他架构复核构建产物和最小启动 | 交叉编译只计构建覆盖。单机可模拟多节点进程、网络隔离和重启；跨主机故障域、真实掉电及真实广域网能力应另有环境与证据 |

执行前将矩阵展开成清单，每格包含 `case-id / 版本 / 方向 / 拓扑 / 模式 / 数据集 / 故障 / 预期 / 入口`。每个必测格至少关联一个实际执行的子用例。显式记录配置拒绝和理由。分类脚本支持的模式各不相同，不能用统一设置过的 `SCENARIOS` 推算覆盖数量。[配置校验](../config/config.go) · [现行集成矩阵](../tests/integration/README.md)

### 可复用数据集

| 场景 | 建议初始规模 | 用来发现什么 |
| --- | --- | --- |
| 可手算的恢复样本 | 每方向 32 个带 ID 的操作，两个 DB 或三个指定槽。保留一个不参与复制的哨兵键 | 例如计数从 10 开始，确认 +2 后为 12。在事务恢复路径让 +4 实际执行后丢回复，独立读应为 16；未决预留仍在时冷启动应停住，计数仍为 16。健康对照中确认后再发 +8，应为 24 |
| 日常端到端 | 从 1 万个业务键起，固定种子。覆盖所有核心类型、可过期和永久键、同槽与跨槽；以不相交前缀承载两个写入方向 | 全键集合、顺序、TTL、过滤与双向抑制。额外用独立 Redis 或可信源快照回放已记录操作，校验期望生成器 |
| 边界与容量 | 关键编码、批大小、段大小、backlog 保留阈值逐一选阈值前一项、阈值、阈值后一项；分开做大键、热点和大量小键 | 找到行为切换点；记录慢目标的背压、队列增长、追平速度及 GC/重写时的峰值。按所在卷预算限制总体规模 |
| 复合故障 | 固定一次正常运行作对照，随后分别施加单向断链、半关闭扣住最后一帧、延迟/抖动、读端停顿，再在指定 ACK 或 EXEC 屏障叠加一次进程重启 | 同一输入重放各个种子，分别观察困在网络、缓存或目标提交阶段的写。固定恢复窗口和故障生效证据后再做随机化轮次 |

## 4. 如何判定同步正确

1. **准备独立账本。** 使用固定 seed、方向、逻辑操作 ID、DB、槽、期望业务变化和初始值。每次写入分别记录确定成功、确定拒绝和结果未知；事务检查每个 EXEC 子回复，以及是否有已生效的子项。客户端失去回复时，从独立连接和可辨认的业务值重建事实。未知项保留原始证据，避免重试本身造成第二次写入。正式长稳使用有界的分段账本、滚动校验和与定期回传，预计字节数计入开跑预算。
2. **校验键集合与语义。** 在指定 DB、各 Cluster master 和方向前缀上枚举全部业务键，与账本比较缺失键、多余键和错误 DB。字符串逐字节，hash/set 归一化，list 按序，zset 比成员与分值，stream 比 entry ID、字段、顺序。消费组和 PEL 按源格式与承诺单独读取。TTL 以绝对到期时间或采样时间加 PTTL 计算，区分永久、已过期、窗口中的临界键；阈值由往返耗时与两端时钟校准后在场前固定。模块用 `JSON.GET`、`BF.EXISTS` 等原生命令对账。目标预置额外键作为全量默认保留行为的对照。
3. **证明恢复起点。** 故障前、注入后、冷启动后分别快照 RunID、复制字节边界、所选 DB/槽、业务值及对应模式的元数据。记录真实 PSYNC 协商与首条增量，结束前再写一条非幂等探针。对于要求增量续传的场景，全量回退即判该断言失败，即使最终值碰巧一致。明确安排允许或要求回退的另一组场景。
4. **定义收敛窗口。** 停写后等待预先声明的时限；可从轻载 60 秒、故障恢复 180 秒作为试跑起点，长稳按积压与健康基线预先定值。至少连续三轮比对通过；记录最大追平耗时、故障到恢复时间和超时差异。镜像抑制另看静默期业务计数、命令 ID、marker/journal 增长，排除心跳与 GC 噪声。对双端抢写同一键记录可观察的顺序及结果，按产品弱一致边界单列，避免虚构冲突裁决。
5. **用反例验证测试工具。** 故意漏一条 INCR、重复一次、互换两个列表项、只改 TTL、只改 PEL、让两端同时漏同一键或让一个分片不可读。每种错误必须由对应的比较器或独立账本稳定检出，命令失败和空前缀不得产出通过结论。全量场景用 `bisync_compare --max-keys=0`；它的 XRANGE 和核心类型比对需与上述专项读取配合。[比较器](../tests/bisync/cmd/bisync_compare/main.go) · [真实工作负载校验](../tests/integration/run_cluster_integration.sh)

## 5. 用例目录与验收点

下表中，目录或 runner 是复用入口。“补”表示正式执行前须准备的场景、断言或夹具。一个已有脚本可以贡献多项证据，但要将每个断言映射到实际结果。

| 编号 | 施加的条件或操作 | 核心验收点及复用入口 |
| --- | --- | --- |
| D01 数据与命令 | 空库、空值/二进制键值、编码转换阈值前后、大键、热点键、多 DB、TTL/续期/主动删除；六类核心结构，Lua、同槽事务与跨槽事务 | 检查所有类型、顺序、TTL、事务结果和版本拒绝策略。对 list/计数器写入可辨认序列。单向 category7/8、双向 category4/6，补类型对账与边界数据集 |
| D02 全量与切换 | 新目标、已有目标；RDB 传输/校验/restore 中断，全量过程中源端连续写；`replace/ignore/error`、原生 RESTORE 及可用的命令回退路径 | 纯 RDB 双向场景快照临时 marker，确认尚无 AOF 的 latest/commit/index/frontier 新进度；RDB 完整后核根，再验首个 AOF 增量。读回预置键和过期键。补跨分片全局函数，每个目标主节点执行 FCALL 验值，单节点拒绝时全量完成边界不能前移。用 `pkg/rdb`、`pkg/rdbrestore`、两侧 category3；补固定数据集冷恢复 |
| D03 PSYNC 与 channel | 同 RunID、PSYNC2 次 ID、换主、backlog 刚好可用/刚好被覆盖；磁盘跨段读、截断、CRC、缺段；内存段回收、慢 reader、反压、follower 接 RDB 后续 AOF | 比 ACK 与已接收边界、首条有效帧；慢 reader 不丢未读段，缺失历史按策略停止或全量。重启证明从何处续接。用 `pkg/store`、`pkg/io/pipe`、`syncer`、两侧 category2/3，补配额和故障文件系统 |
| D04 普通回放 | 源事务前后边界、不同 DB、Cluster 槽确认已写而根发布失败；事务关闭、运行时无法事务化、断点关闭 | 有持久断点的事务模式按已确认单元恢复；非事务模式定时写根，测出命令已执行到落根之间的可重复窗口。新建的普通实例扫描不到 `redis-gunyu-bisync:*`。用 `syncer/replay_confirmation*_test.go` 与单向 category1/2/3 |
| D05 双向回放与迁移 | 三模式双端同时写不同键、同槽有序写、跨槽乱序提交；惰性删除 marker、GC 与回放并发、从普通切双向和切回、三种模式之间迁移 | sync 取完成的根边界及各槽 latest；pipeline/parallel 从匹配代次的连续 frontier 与 journal 恢复。验证无回环、缺口不被跳过、已匹配的提交按协议处理、同槽不能重排。迁移检查旧别名和新起点。用 `syncer`、`pkg/redis/checkpoint`、双向 category1/2/3/5；补 standalone 三模式端到端 |
| D06 过滤与路由 | DB/命令/前缀/槽组合、重叠槽、0/16383、事务部分命中、hash tag、动态 keyspec、MOVED/ASK、跨槽和未知命令 | DB、键、槽规则在 RDB 与 AOF 两段核对；命令黑名单单测增量命令和事务。获准投影的命令只改选中键，不能安全投影的按契约拒绝。逐槽对照全集；ASK 后保留永久 owner，MOVED 后学到新 owner。单向 category4/5/7、双向 category4/5、`keyspec_verify` |
| D07 拓扑与 HA | 目标迁槽、源迁槽、左右分别换主、Redis 选举与租约、leader 退出/交接、follower 断线；Sentinel 发现、重新解析及角色校验 | 记录实际处理该 input 的 leader、晋升的 master、有效 RunID 和非幂等业务值。源端跨分片 RESTORE/DEL 竞争按已知边界测差异，再验证定向 fullsync 回补。Redis 异步换主中，区分新主已拥有的写与旧主独有的写。两侧 category5、单向 category10、Sentinel 专项及 `topology` runner |
| D08 运维与配置 | CLI/YAML/default/clone/旧字段；HTTP 状态与配置、初始暂停、选择性 pause/resume/restart/fullsync、handover、GC、退出及并发重试；gRPC 副本连接和取消 | 检查选中与未选中 input 的状态、业务值及映射；清理部分失败返回 500 并按原状态和副作用验证后续恢复。逐项比 API 契约，例如当前 GC 实现是 `POST /storage/gc`，中文 API 文档仍写 GET，记录差异。覆盖无效输入和优雅关闭超时。用 `config`、`cmd`、`pkg/api`、smoke、两套 HA 专项。[API 实现](../cmd/syncer_api.go) · [API 文档](API_zh.md) |
| D09 离线工具、协议与并发 | 可执行文件 `rdb print/load`、`aof parse/verify/cmd`；真实旧/新 RDB 编码、损坏 footer、截断 AOF、空 RESP/RESP3 帧、半关闭、取消、慢读和资源释放 | 黑盒比 stdout/stderr、退出码、解析字节范围和目标值；AOF verify 历史上有 CRC 错误写 stdout、退出 0 的情形，检查诊断内容。对编解码器补有界 fuzz、分段输入属性测试，失败 seed 固化。用 `cmd`、`pkg/rdb`、`pkg/redis/client`、`pkg/io/pipe`、race |
| D10 认证与扩展 | 无认证、密码/ACL；去掉所需权限、错误凭据；Sentinel 与数据端独立账号及 TLS 三种组合；专用 Redis Stack 镜像含 JSON/Bloom、MODULE_AUX、目标缺少模块 | 必要权限恢复后重试可控，失败不能推进断点；TLS 分开记录加密通道与实际身份校验能力。模块对象显式验证值；AUX 默认 fail，显式 skip 后验证需要外部重建的状态。单向 security、Sentinel security、双向 category10、单向 category11，固定仓库 digest |
| D11 可观测与测试基础设施 | HTTP metrics、自定义路径、Pushgateway 取消、日志/状态、半关闭代理、比较器读错或 workload 收到 WRONGTYPE、EXEC 回复丢失 | 计数与账本匹配；取消后无残留推送；错误与未知分开统计。采样和告警能定位方向/阶段。强制缺包、skip、空场景或移除一个必测子用例，验收端应拒绝。用 `pkg/metric`、`tests/cmd/testjson_gate`、`workload` runner |
| D12 升级、回滚与交付 | 上一实际部署版 → 候选版 → 旧版；共用 checkpoint/store，停写者后切进程，离线继续 INCR/RPUSH。普通 standalone/Cluster、双向、direct/Sentinel 分列 | 同时核对 PSYNC 起点、业务值、历史代次与模式对应元数据。有未决预留或提交洞时先停写、保全 AOF 和目标事实并逐项对账。原位回滚只在预留排空、业务边界已核对、普通 Cluster 根已追平的兼容条件下进行；已发生旧版不能理解的代次/序号重置时，验证对账后向干净目标以新 namespace 做全量。现有普通升级入口主要覆盖 standalone/sync 的三个 SET，补非幂等和 Cluster。用两套 upgrade-rollback。[升级边界](checkpoint_en.md) |

### P0 故障窗口

每个窗口至少一条健康对照。精确窗口优先使用测试钩子或带屏障的代理，保存注入已命中的事件；单纯随机 kill 只作补充。对确定性故障至少重复 3 次，对调度相关用例做定向 `-race -count=20`，保留首次失败与全部种子。

| 故障窗口 | 重启或重试后怎样判定 |
| --- | --- |
| RDB 只写临时文件、部分目标键已写、校验完成前、RDB→AOF 第一条边界 | 冷启动查已发布的完整 RDB/根边界，再核对首条增量和可辨认序列。临时 RDB marker 无权推进 AOF 起点 |
| 预留写入后、WATCH 后身份变化、MULTI 被拒、EXEC 明确未执行 | 后端不受未授权批次影响，持久进度保持在确认位置；重连或重定向后须核验同一物理连接上的预留，再执行合法重试 |
| EXEC 混合成功/拒绝，或业务已执行但 EXEC 回包丢失 | 独立读出实际生效的子项，结果未知可识别；有未决预留的路径停止自动恢复/迁移。多次重启，验证没有第二次非幂等副作用 |
| 业务槽已确认，普通根写失败；双向后一个槽先提交、前一个槽有洞 | 普通模式用匹配的槽确认恢复；双向连续前沿不越洞。修复前项后，匹配代次、历史、序号、offset、槽及 digest 的提交不重复应用。另造同槽后序提交和不匹配历史，检查安全停止 |
| GC 刚扫描完、业务刷新 offset/代次、GC 删除 journal 时一侧回退；HDEL/NOPERM、部分清理或丢回复 | 新鲜根、offset 0、待确认记录和必要别名可找回；核对槽内 GC fence、索引和提交记录。fullsync 部分删除后冷启动不能选到更旧副本，定向清理重试不伤其他 input |
| GunYu 离线期间源端连续写，再叠加 Redis 换主、目标超时、磁盘配额耗尽或 channel 回收 | 按预先标注的可续传、要求全量、须停止三类核对恢复决策。分别记录 Redis 层丢写、GunYu 层差异、允许的重复窗口和实际恢复时间 |

首轮点名核查 `TestClusterReplayReservationLoss`、`TestClusterReplayWatchChangesBeforeExec`、`TestClusterReplayStopsAfterSameSlotRejection`、`TestBisyncRestartBeforeAndAfterLateCommit` 及 `TestColdReplayAfterRejectedFullsyncCleanupAppliesOnlyNewIncrement`。按文件 build tag 选入口，核对每个测试实际 PASS 事件。对 M1–M6 的其余原始反例沿用同一办法。[预留丢失回归](../syncer/replay_reservation_loss_integration_test.go) · [延迟提交回归](../syncer/bisync_late_commit_recovery_test.go) · [部分清理后恢复](../syncer/cleanup_resume_replay_test.go)

### 5.1 本轮新增的可执行用例

| 编号 / 优先级 | 设置与触发条件 | 必须读回的结果 | 用例入口 |
| --- | --- | --- | --- |
| Q01 · P0 · 旧写入者重放（D04） | 两个单向 writer 读到同一断点。第一个提交 `INCRBY balance 4`，第二个拿旧位置重提同一批。起点取 990（批次跨过 1000）和 `2^60`（起止偏移转成浮点后相同），各测 DB0 与 `SELECT 2`。 | 第二次提交必须报出已确认的精确字节偏移。新建 output 应读到该偏移及对应 DB，再执行一次 `+5`。两个 DB 初值为 9、40，最终只能为 18、40 或 9、49。DB2 场景还检验 DB0 旧根无法授权过期写入者。 | [旧写入者回归](../syncer/stale_writer_offset_test.go) · 4 个子用例，使用 miniredis |
| Q02 · P0 · 暂停重启后写错 DB（D03/D08） | 单向 standalone/sync。在 DB0、DB1 用同名计数器和列表，分别写不同增量和事件。暂停前最后写 DB1，暂停后的首笔也写 DB1。暂停中经 API 重启一次，恢复追平后在运行中再重启一次。 | 暂停中目标保持 1、7，各只有首个事件。恢复后为 111、777，最终源、目标均为 1111、7777，每个 DB 的四条事件按指定次序各出现一次。源端恢复后的 `sync_partial_ok` 必须增长，`sync_full` 保持在初次全量后的值。 | [初始暂停冒烟场次](../tests/integration/run_initial_paused.sh) · 两个 Redis 和真实 GunYu 进程 |
| Q03 · P0 · Stream 恢复后继续消费（D01/D02） | 加载 Redis 7.4.1 的固定 RDB。组 `readers` 已向 alice 投递 `1-0`，条目 `2-0` 已删除，`3-0` 未读。分别启用 RESTORE、显式按命令回放、注入 RESTORE 格式拒绝后回退。 | 目标 `XRANGE` 精确返回两条原始记录，组游标为 `1-0`。扩展 `XPENDING` 恰有 `1-0/alice/1 次`。bob 用 `XREADGROUP … >` 只收到 `3-0`，随后 ACK 两条返回 2，最终 pending 为 0。回退场须证明注入确实命中。 | [消费组恢复测试](../syncer/stream_group_restore_integration_test.go) · [固定快照](../pkg/rdb/testdata/shard-7.4.1.rdb) · 3 个真实 Redis 子用例 |
| Q04 · P1 · 等数量的数据损坏（D01/D11） | 两端同名键先写相同数据。每次只改右侧，保留类型和元素数。五种变体为 hash 两字段互换值、zset 两成员互换分数、Stream 仅改 ID、Stream 重复字段仅改第一个值、含分隔符和 NUL 的 list 改元素边界。 | 健康对照须返回 0 且报告 1 个键。每个反例须返回 1，指明同一业务键及左右两份精确值。这样可以发现对账过程中拆错二进制元素、丢掉重复字段等问题。 | [比较器 CLI 回归](../tests/bisync/cmd/bisync_compare/equal_cardinality_test.go) · 5 对健康与故障样本，使用两个 miniredis 实例 |
| Q05 · P0 · 镜像后紧跟内容相同的本地事务（D05） | 两端用同一组键，各执行一次相同事务，给计数器加 3，并往列表追加同一个含 NUL 的事件。捕获客户端实际发送的事务，把镜像事务和紧邻的本地事务一同交给反向 AOF 解析器，分别走 sync、pipeline、parallel 三条发送路径。 | 依次正向、反向、再次正向，产生的业务回放单元数必须为 1、1、0。两端计数均为 6，列表均恰有两个相同事件。sync 检查槽 latest，pipeline/parallel 检查 frontier，两端的序号均为 1 且结束偏移匹配。 | [双向相同事务回归](../syncer/bisync_identical_transaction_test.go) · 3 个子用例，使用两个 miniredis 实例 |

从仓库根目录运行下列入口。真实 Redis 场次先按第 2 节选好同一套 7.4.1 server/cli。Q01、Q04 与 Q05 可单独复跑，Q03 已列入真库门禁的点名清单，Q02 由单向 smoke 调度。

```bash
go test -race -count=20 -run '^Test(OrdinaryReplayRejectsStaleWriterAcrossOffsets|BisyncMirrorDoesNotSuppressIdenticalLocalTransaction)$' ./syncer
go test -count=3 -run '^TestCompareEqualCardinalityCorruption$' ./tests/bisync/cmd/bisync_compare
make test-integration
SMOKE_CASES=nonbisync make test-e2e-smoke
```

### 5.2 下一轮故障用例卡

以下场景为待实现或待编排的新增组合。建议从 Q06、Q07 开始，两者都能在很小的数据集上区分“最终值相同”和“走了正确的恢复路径”。每项沿用第 4 节的故障前、故障命中后、恢复后三次取证。

| 编号 / 优先级 | 固定数据与注入方式 | 预期结果及留证 |
| --- | --- | --- |
| Q06 · P0 · backlog 最早字节（D03） | 单向 standalone/sync，保持源 RunID，停 GunYu，冷启动时使用 memory channel。两场都从计数 10、列表 [a] 开始，离线时写 +4 和事件 b。各自使线上的 PSYNC 请求偏移落在 `repl_backlog_first_byte_offset` 或其前一字节。按合法命令边界生成历史，记录请求时的实际窗口。协议夹具可用于定向复现，真库资格须有源端的窗口记录。 | 前一场必须收到 CONTINUE，后一场必须收到 FULLRESYNC。分别保存请求中的 RunID/偏移、源 backlog 范围和回复。两场恢复后均应读到 14 和 [a, b]，保存首条增量帧。没有命中指定字节关系就重置夹具。 |
| Q07 · P0 · 业务键删除后同名重建（D01/D04） | 单向 standalone，分别跑 sync、pipeline。初始 `order` 是带长 TTL 的字符串。目标确认后停 GunYu，源端依次执行 `DEL order`、`RPUSH order created paid`，再写屏障键。保留 backlog，恢复后追加 `shipped`。 | 源确认增量 PSYNC，目标 `TYPE order=list`，`PTTL order=-1`，列表严格等于 `[created, paid, shipped]`。分别断言屏障与最后一个事件，检查旧类型、旧 TTL、重复元素三类错误。 |
| Q08 · P1 · 字段过期与整键过期独立（D01/D02） | 7.4.1 同版本。Hash 中 `keep`、`drop` 两字段到期时间取源端当前时间加 1、2 小时，另有永久字段，整键到期时间设在 3 小时后。全量确认后暂停，源端用 `HPERSIST` 取消 keep 的到期，再用已过去的时间使 drop 立即过期，写屏障后恢复。在默认编码阈值下分别用 5 字节和 128 字节的值，记录源端实际编码。 | 初始阶段用 `HPEXPIRETIME` 分辨两个字段的时间。恢复后 keep 存在且字段到期值为 -1，drop 缺失且返回 -2，永久字段仍在，整键绝对到期时间符合第 4 节容差。普通 `HGETALL` 相等也要检查上述时间。 |
| Q09 · P0 · 双向切模式遇到提交洞（D05/D12） | 双向 Cluster/parallel，在分属两个 worker 的槽上布置序号 n、n+1。分别在两槽写 `INCRBY balance:{a} 2`、`RPUSH events:{b} B`。在前项建立预留之前用屏障暂停该 worker，确认后一槽的 B 和 commit 已落地。停止旧 writer，取证确认 n 缺失、n+1 已提交且无未决预留，尝试将同一方向切回普通模式。健康对照先确认 n、让 frontier 连续追平，再切换。 | 有洞时迁移显式停止，旧 namespace 的 journal 与映射仍可供恢复，普通 writer 未获得越洞起点。健康场切换后发 `RPUSH events:{b} C`，列表精确等于 [B, C]。保存两个槽的 commit、连续 frontier、RunID 映射、业务列表和模式切换结果。 |
| Q10 · P1 · 同名键不同 DB 的对账反例（D06/D11） | 用两个本轮创建的 standalone 实例。账本记录 DB0 的 `order=A`、DB2 的 `order=B`。变体一在目标互换 A、B；变体二让两端 DB2 同时丢键；变体三两端都保留值，只给目标 DB2 加长 TTL。 | 对每个 DB 按账本独立取键集合、值与过期状态。三种报告分别指向 DB/值错误、DB2 缺键、DB2 TTL 错误。健康样本两格各命中 1 键，必测前缀返回 0 键应失败。 |

## 6. 执行顺序与现有入口

| 阶段 | 执行内容 | 通过后得到的结论 |
| --- | --- | --- |
| A 候选与环境 | 冻结源码、二进制、依赖和矩阵；核对卷、配额、端口、进程归属；运行对账反例和一个小数据预演 | 机器能容纳下一项任务，测试工具能抓住人为制造的错误 |
| B 快速回归 | `make test-static`、`make test-coverage COVERAGE_MIN=90`、`make test-race`。覆盖率按原始 profile 做下述整数验收；重复 P0 并发用例 | 当前源码/默认测试覆盖基线建立，关键错误路径可以稳定触发 |
| C 真 Redis 与 P0 | 固定 7.4.1，`make test-integration`、`make test-e2e-smoke`，再分别执行 `bash tests/integration/run_cluster_integration.sh topology` 和同一脚本的 `workload` 参数；补点名回归和故障窗口 | 真实 standalone、Cluster、Sentinel 上得到业务与断点证据；对新增 Go 用例按名核对 |
| D 全功能与兼容 | `make test-nightly`；用 `bash tests/integration/run_nightly.sh` 分别设置 `NIGHTLY_SUITE=nonbisync-resilience`、`external-cluster`、`security`、`modules`；`make test-sentinel-ha`、`make test-sentinel-security`。8.0.0、8.6.2 分版本各跑 `compatibility` 套件，另补跨版本场景 | 生成版本/方向/模式矩阵。TLS 或 Modules 缺依赖即在对应格登记阻塞 |
| E 发布与迁移 | 在最终候选上 `make test-release`（含 `test-race-all`），为两种 `make test-upgrade-rollback`、`make test-sentinel-upgrade-rollback` 传入经校验的 `PREVIOUS_GUNYU_BIN`，补 D12，归档旧/新配置和恢复证据 | 发布物和兼容升级路径验收完成。旧版按实际目标选定；工作流默认的旧 ref 仅作参考 |
| F 性能与耐久 | 按第 7 节在 Redis 7.4.1 上执行一次，预热、三模式短基准、一次持续写入、对账与清理共用 120 分钟 | 报告注明各模式的实测负载、持续时间和恢复结果 |

**入口覆盖核对。** 单向 category1–11 依次覆盖 Cluster 基础、Cluster 续传、standalone 续传、换主、热点复合故障、混合拓扑、过滤/冲突、富数据、短稳、Redis HA、Modules。双向目录下的 category1–10 依次覆盖双向基础、重启、RDB、keyspec、拓扑故障、混合结构、外部长写、**普通同步隔离**、分档长稳、Modules。默认 nightly 只包含单向 1–8 和双向目录 1–5/8；双向 category1 固定 sync，category8 验证普通同步。独立检查每个 case 产物里的实际模式及断言数；裸用不支持的模式可能零场景退出成功。[单向套件](../tests/nonbisync/README.md) · [双向套件](../tests/bisync/README.md) · [调度入口](../tests/integration/run_nightly.sh)

**整数覆盖率门禁。** `make test-coverage` 默认下限为 30.5，读取只显示一位小数的汇总。候选版默认无标签 `go test ./... -count=1` 成功后，从 `coverage.out` 按源码块去重，汇总命中块语句数 H 和总语句数 T，要求 `T > 0 && 100*H >= 90*T`。记录 H/T、包级回落和未覆盖的高风险分支。带标签的真 Redis 与可选 `SMOKE_COVERAGE=1` 的进程覆盖分别报告；保留强杀进程的采集缺失说明。[Make 入口](../Makefile) · [覆盖统计口径](coverage_tasks/05_next_coverage_plan.md)

**场次完整性。** 强制集成保留 `REQUIRE_REDIS_INTEGRATION=1` 及 `testjson_gate` 的事件、期望包/用例和退出码。Shell runner 另对照预先登记的 case/mode 清单、日志和独立对账，拒绝漏跑、零场景、必测跳过或缺证据。重复运行用新 run-id；修复后从故障卡、受影响包、真实环境重跑至对应发布阶段。相同快照与环境的重叠门禁可以引用同一份完整证据。

## 7. 性能与耐久（合计 2 小时）

阶段 F 只排一个 **120 分钟总窗口**，从启动测试环境计时，到对账和清理结束。使用 Redis 7.4.1、双向 Cluster。三种模式均测短时吞吐和同步延迟，持续写入选 `pipeline`，用同一场负载观察提交日志、断点和故障后的积压追平。单向、其他版本及其他模式的恢复证据引用阶段 C、D 对应的功能测试。

| 累计时间 | 用时 | 工作与产出 |
| --- | --- | --- |
| 0–10 分钟 | 10 分钟 | 核对服务与生效配置版本、磁盘预算和二进制哈希，启动环境并预热，确认两方向延迟和业务计数均有样本 |
| 10–40 分钟 | 30 分钟 | 双向 `sync`、`pipeline`、`parallel` 各跑 1k、5k、10k 合计目标逻辑命令/秒，每格采 2 分钟。9 格负载合计 18 分钟，余下 12 分钟用于切换、追平和逐格对账 |
| 40–110 分钟 | 70 分钟 | 为带副本的两套 Cluster 和 GunYu 预留启动与收敛时间。双向 `pipeline` 连续写 60 分钟，选择该模式短基准中已达载、延迟和磁盘均满足预算的一档。按负载开始后的第 15、30、42、51 分钟依次触发 API 重启、两端换主、同步器离线 3 分钟后恢复、末次 API 重启。每次记录业务写入、恢复起点和追平时间 |
| 110–120 分钟 | 10 分钟 | 停压并完成最终全量对账，核对非幂等计数、TTL、断点和镜像抑制。保存故障时间线、资源曲线，回收本轮进程和临时数据，复核可用空间 |

**执行参数。** 短基准设置 `SCENARIOS=sync,pipeline,parallel`、`BENCH_DURATION=2m`、`BENCH_TARGET_QPS_LIST=1000,5000,10000`、`SYNC_DELAY_MAX_MS=1000`、`BENCH_COMPARE_MAX_KEYS=0`。耐久仅设 `SCENARIOS=pipeline`，显式传 `SOAK_DURATION=60m` 和选定的 `SOAK_TARGET_QPS`。两段分别用 `BENCH_KEY_SPACE=1000` 和 `SOAK_KEY_SPACE=1000` 起步，记录实际键空间。两套脚本会在私有缓存中重新构建，执行前准备复用同一套已核验二进制的测试入口，或将重编耗时计入相应窗口。报告按实际持续写入时间登记，避免沿用 runner 默认的 `SOAK_TIER=2h` 标签误报时长。外层执行器按单调时钟设置绝对截止时间，覆盖脚本内部的构建、重试和对账等待。到第 40 分钟即结束短基准，至迟第 110 分钟停压；准备、切换或恢复超时时，记录未完成项与实际样本，优先留足对账和清理时间。[短基准入口](../tests/bisync/run_benchmark_local.sh) · [耐久入口](../tests/bisync/run_category9.sh)

**验收。** 每个基准格记录目标和实际成功 QPS、双向有效样本、同步延迟 p50/p95/p99 与最大值。最大同步延迟门槛为 1000 ms；以实际吞吐达到目标 95% 作为本轮达载参考。耐久要求四个故障事件均有命中记录，每次恢复后继续接受写入，最终账本与业务值差异为零，断点与确认位置相符。按 30 秒采样记录 RSS、goroutine、磁盘和积压。出现磁盘触线、未解释差异或跳过的故障时，标明该场的实际结果。

**核对现有脚本。** 基准与耐久脚本当前生成的 Redis 配置版本固定为 `7.0.11`，执行前由测试夹具写入实际版本或留空探测，并核对两端生效配置。脚本默认只比较 `:stable:*`，每格在测试前缀被清理前补对账本中的业务键、过期状态和事务结果。两分钟样本用于定位吞吐和延迟异常，耐久结论限于实测版本、模式和 60 分钟负载。Redis 8 本轮按功能兼容结果报告，其发布耐久资格仍按仓库既有门禁判定。[基准实现](../tests/bisync/run_benchmark.sh) · [版本探测](../pkg/redis/util.go) · [发布门禁](../.github/workflows/release-regression.yaml)

## 8. 交付物与放行规则

每次执行在 `.artifacts/tests/<run-id>/` 下按阶段和 case 保存 manifest、复现命令、配置及哈希、拓扑、期望/实跑清单、seed、故障时刻、账本与数据差异、断点快照、测试 JSON/退出码、磁盘曲线和清理记录。记录复现所需配置时隐去密码和私钥。汇总表每行包含候选哈希、Redis 版本、拓扑、方向、模式、case、预期、实测、状态和证据路径。最终交付全项目矩阵、按影响排序的问题与最小复现，以及按版本和模式列出的可发布范围。

| 判定 | 处理 |
| --- | --- |
| PASS | 在冻结快照上运行，故障命中、断言通过、产物和清理可核查。预期拒绝可以通过，须证明错误可见且副作用符合预期 |
| FAIL | 业务值、顺序、断点、过滤、镜像或升级行为违反该场景契约，或应检测的反例漏报。未知结果被计为成功、持续回环、跳过未应用数据均阻断相关发布范围 |
| BLOCKED / 未执行 | 分别注明缺少的依赖、版本、设备、磁盘、场次、样本或证据。保留原因和重跑入口，不计入通过率 |
| 已知边界 | 非事务重复窗口、旧主独有写丢失、源端迁槽或不支持的降级等，记录可复现条件、影响范围、诊断和回补结果。超出已声明边界的差异转为 FAIL |

签字结论逐项给出功能正确性、故障恢复、版本兼容、性能和耐久资格。任何未解释的关键业务差异均阻断受影响范围；磁盘不足可以推迟重型场次，最终报告须保留该格的未验证状态。
