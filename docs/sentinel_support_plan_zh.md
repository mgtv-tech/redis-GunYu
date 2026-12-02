# Redis Sentinel 支持方案

## 1. 背景

Redis GunYu 当前已经定义了 `RedisTypeSentinel`，但尚未实现 Sentinel
拓扑发现和连接逻辑。现有同步数据路径为：

```text
Source Redis -> RedisInput/PSYNC -> channel/store
             -> replay -> RedisOutput -> Target Redis
```

Sentinel 支持应主要增加在连接和拓扑管理层，不重写 PSYNC、RDB/AOF、
checkpoint 或 replay 主流程。

本文方案基于现有 Redis Cluster failover 逻辑，并明确保留项目的最终一致性/
弱一致性模型，不把 Sentinel failover 描述为强一致或零数据丢失。

## 2. 对现有代码的判断

### 2.1 当前 Cluster failover 已按物理地址重建 syncer

现有 Cluster 拓扑发生主从切换时：

1. `diffTypology` 比较新旧 master 和选中节点的地址。
2. 地址变化后关闭当前 run scope。
3. `fixConfig` 重新获取拓扑。
4. `SelNodes` 根据 `syncFrom` 生成包含新物理地址的 `SyncerConfig`。
5. 创建新 syncer，并重新执行 checkpoint/channel/PSYNC 协商。

因此 Sentinel 可以沿用“发现物理节点、停止旧同步器、使用新物理地址重建”
的总体模式。

### 2.2 本地磁盘数据并不以物理 IP 为恢复身份

`NewChannel` 虽然接收 input address 作为对象 ID，但 `Storer` 的实际数据目录是：

```text
<storer.dirPath>/<redis-run-id>/
```

恢复时，新 syncer 从 Redis 获取 `master_replid` 和 `master_replid2`，再使用这些
run ID 查询：

- 本地 channel 中可用的 offset；
- 目标 Redis 中保存的 checkpoint；
- Redis 是否允许 partial resync。

因此物理地址变化不会天然导致磁盘 channel 无法复用。只要新 master 保留了
旧复制 ID 或 `master_replid2`，现有逻辑就可以尝试增量恢复；否则退化为全量同步。

内存 channel 在 topology restart 后会重新创建，这是 memory backend 的现有语义，
不是 Sentinel 地址变化单独导致的。

### 2.3 现有 HA election key 存在地址变化问题

当前 Redis Cluster HA 使用 shard 当前 master 地址构造 election key：

```text
/redis-gunyu/<group>/input-election/<master-address>/
```

Redis failover 后 master 地址变化，新旧 key 互不互斥。单个 GunYu 进程会按顺序
停止旧 syncer、resign 旧 election、再创建新 election，通常不会在本进程内重叠。

多个 GunYu 实例可能在不同时间观察到拓扑变化。一个实例可能仍持有旧 key，另一个
实例已经使用新 key 当选 leader，从而出现短暂双 leader 窗口。现有数据路径没有
fencing token，不能证明该窗口内的非幂等命令绝不重复执行。

Sentinel 提供稳定的 `masterName`，所以新模式不应继续使用当前 master 地址作为
election identity。

## 3. 目标与非目标

### 3.1 目标

- input 和 output 均支持原生 Redis Sentinel。
- 支持独立的 Sentinel 认证和数据节点认证。
- input 支持 `master`、`slave`、`prefer_slave` 三种 `syncFrom` 策略。
- output 始终写入 Sentinel 当前 master。
- failover 后复用现有 run ID、channel 和 checkpoint 恢复逻辑。
- GunYu HA election 对同一 Sentinel master group 使用稳定 key。
- 支持 standalone、cluster、sentinel 的混合源/目标组合。
- 配置、日志、测试和中英文文档完整覆盖。

### 3.2 非目标

- 不在已有 PSYNC 长连接中透明切换 Redis 节点。
- 不重写现有 replay、checkpoint 或 bisync metadata schema。
- 不承诺 Redis 异步复制 failover 下零数据丢失。
- 首版不依赖 Sentinel Pub/Sub `+switch-master` 事件。
- 不在本次 Sentinel 支持中同时重构现有 Redis Cluster election identity。
- 不支持“Sentinel 管理 Redis Cluster”这类非标准组合。

## 4. 核心设计决策

### 4.1 Sentinel 只负责发现，数据面继续使用现有 standalone 客户端

Sentinel resolver 查询当前 master 和 replicas，解析为单 shard 拓扑。选中的数据
节点使用现有 `RedisConn` 和 `StandaloneRedis`：

```text
Sentinel addresses + masterName
             |
             v
       Sentinel resolver
             |
       master / replicas
             |
             v
现有 RedisConn / StandaloneRedis / PSYNC / replay
```

不直接使用 `go-redis` 的 `FailoverClient` 承担数据面连接，因为当前实现依赖原始
`bufio.Reader/Writer`、PSYNC 流、发送/接收顺序和自定义 batcher。连接内部透明重连
可能破坏复制流、事务或 pipeline 的边界。

### 4.2 数据恢复身份继续使用 Redis run ID

首版不增加全局 `InputID`，也不修改磁盘目录格式。运行期 syncer 和 API 可以继续
展示实际 Redis 节点地址，与现有 Cluster 行为保持一致。

以下恢复语义保持不变：

```text
resolved address 变化
        |
停止旧 syncer，使用新地址重建
        |
读取 replid/replid2
        |
查找本地 channel 和目标 checkpoint
        |
尝试 partial resync，失败则 full sync
```

### 4.3 Sentinel election identity 使用 masterName

数据节点地址和选举身份必须分开：

```text
连接地址：10.0.0.12:6379
选举身份：sentinel/order-redis
```

Sentinel 的 election key 建议为：

```text
/redis-gunyu/<group>/input-election/sentinel/<escaped-master-name>/
```

`masterName` 应按 key path 规则转义或编码，避免 `/` 等字符改变层级。

`runCluster` 中需要分别保存：

- `selectedAddress`：PSYNC 实际连接地址；
- `currentMasterAddress`：角色校验使用；
- `electionIdentity`：构造稳定 election key。

不能再把一个 `shardKey` 同时当作 Redis 地址和 election identity。

### 4.4 切换通过重启同步器完成

发生以下任一情况时关闭当前 run scope：

- Sentinel resolver 发现 master 变化；
- `syncFrom` 选中的 replica 变化或下线；
- output 连接断开或收到只读错误；
- input PSYNC 连接中断，并确认拓扑已变化。

外层继续复用现有流程：

```text
close run -> wait old syncers -> fixConfig -> rebuild configs -> restart
```

首版使用“连接错误立即暴露 + 定时查询 Sentinel”即可。后续可以增加
`+switch-master` 订阅作为低延迟提示，但事件不能替代重新查询和角色验证。

## 5. 配置设计

建议配置如下：

```yaml
input:
  redis:
    type: sentinel
    addresses:
      - 10.0.0.11:26379
      - 10.0.0.12:26379
      - 10.0.0.13:26379
    userName: data-user
    password: data-password
    tlsEnable: false
    sentinelOptions:
      masterName: order-redis
      userName: sentinel-user
      password: sentinel-password
      tlsEnable: false
  syncFrom: prefer_slave

output:
  redis:
    type: sentinel
    addresses:
      - 10.1.0.11:26379
      - 10.1.0.12:26379
      - 10.1.0.13:26379
    userName: data-user
    password: data-password
    tlsEnable: false
    sentinelOptions:
      masterName: target-redis
      userName: sentinel-user
      password: sentinel-password
      tlsEnable: false
```

字段语义：

- `redis.addresses`：Sentinel 节点地址，不是数据节点地址。
- `redis.userName/password/tlsEnable`：Redis 数据节点连接参数。
- `sentinelOptions.masterName`：Sentinel monitor name，必填。
- `sentinelOptions.userName/password/tlsEnable`：Sentinel 自身连接参数。

配置校验需要覆盖：

- Sentinel 类型必须至少配置一个 address。
- `masterName` 不能为空。
- Clone 必须完整复制 Sentinel options 和运行期拓扑。
- YAML 和 CLI 解码必须有测试。
- Sentinel 类型按 standalone 数据语义处理 DB、事务和 checkpoint。

## 6. Sentinel resolver

建议在 `pkg/redis/client/` 下增加独立 resolver，避免 `pkg/redis` 和
`pkg/redis/client` 之间形成循环依赖。

### 6.1 查询流程

依次尝试配置的 Sentinel 地址：

1. 使用 Sentinel 专用 TLS 和认证建立连接。
2. 执行 `SENTINEL get-master-addr-by-name <masterName>`。
3. 执行 `SENTINEL replicas <masterName>`。
4. 解析 master 和 replica 地址。
5. 过滤包含 `s_down`、`o_down`、`disconnected`、`master_down` 等状态的 replica。
6. 使用数据节点凭证连接候选节点并执行 `INFO replication` 校验角色。
7. 返回第一个完成查询和校验的 Sentinel 结果。

所有 Sentinel 都失败时返回包含各节点错误信息的可重试错误，不能静默回退到
`addresses[0]` 直连。

### 6.2 地址处理

- 使用 `net.JoinHostPort` 组合 host/port，正确处理 IPv6。
- 接受 Sentinel 返回的 hostname，但最终连接错误必须包含原始 Sentinel 和返回地址。
- 首版要求 Sentinel announce 地址可从 GunYu 网络直接访问。
- NAT/address rewrite 可以后续单独设计，不在首版隐式猜测。

### 6.3 拓扑映射

Sentinel group 映射为一个逻辑 shard：

```text
slots: 0-16383
master: Sentinel 当前 master
slaves: 健康 replicas
```

这样可以复用现有 `RedisClusterShard.Get(syncFrom)` 的节点选择能力，但 Sentinel
不能被标记为 Redis Cluster，也不能触发 slot/MOVED/ASK 逻辑。

## 7. 代码改动范围

### 7.1 `config/`

- 新增 `RedisSentinelOptions`。
- 增加默认值、校验、Clone 和辅助判断方法。
- 明确 `RedisConfig.Otype` 保留原始类型，运行期直连配置可将 `Type` 设为
  `standalone`、`Otype` 保持 `sentinel`。
- 增加 Sentinel 配置解析和 clone 测试。

### 7.2 `pkg/redis/client/`

- 新增 Sentinel 查询、RESP 解析、认证和候选节点校验。
- `client.NewRedis` 遇到 Sentinel 类型时，每次创建新数据连接前解析当前 master。
- resolver 返回的数据连接继续实现 standalone 语义。

### 7.3 `pkg/redis/util.go`

- 实现 `FixTopology` 的 Sentinel 分支。
- 将 Sentinel 结果转换为单 shard 拓扑。
- `FixVersion` 必须从解析后的数据节点读取版本，不能向 Sentinel 读取 Redis 数据版本。
- 角色检查按原始类型分支，不能对 Sentinel 数据节点执行 `CLUSTER SHARDS/NODES`。

### 7.4 `cmd/syncer.go`

- 扩展 `syncerConfigs` 的 topology 组合判断。
- Sentinel source 始终按单 shard 选择一个 PSYNC 节点。
- Sentinel target 始终写当前 master。
- input/output 为 Sentinel 时启用 topology watcher。
- 拆分 `selectedAddress`、`currentMasterAddress` 和 `electionIdentity`。
- Sentinel election key 使用稳定 `masterName`。

### 7.5 `syncer/`

- input 使用 resolver 选出的直连节点执行现有 PSYNC。
- output 创建新连接时重新解析当前 master。
- `checkSyncDelay` 在 Sentinel source 下使用原始 Sentinel discovery 配置，不能把
  已解析的数据节点地址误当作 Sentinel 地址。
- 不修改 checkpoint 格式、run ID 判断或 channel 持久化目录。

### 7.6 API、日志与指标

首版不修改现有 API schema：

- status 中的 input 可以继续显示当前实际同步节点地址。
- 切主后地址和相关 metric label 可能变化，与现有 Cluster 行为一致。
- 日志必须同时记录 `masterName`、Sentinel 地址、旧数据节点和新数据节点。

后续如需稳定 API task ID 和指标 label，可以单独增加 logical endpoint 字段，避免
与本次数据面支持耦合。

## 8. topology 组合

需要覆盖：

| Input | Output | 处理方式 |
| --- | --- | --- |
| sentinel | standalone | 单 Sentinel shard 到单 standalone |
| standalone | sentinel | standalone source 写 Sentinel master |
| sentinel | sentinel | 两边均按 standalone 数据语义 |
| cluster | sentinel | 每个 source shard 写 Sentinel master |
| sentinel | cluster | 单 source 按现有 cluster output 路由 |

Sentinel target 支持 standalone 的 DB 和真实 `MULTI/EXEC` 语义。Sentinel 不是
Cluster，不能套用 DB 0、slot 或 MOVED/ASK 限制。

若某个组合或 bisync/replay mode 尚未通过对应故障测试，配置校验必须明确拒绝，
不能静默降级或声称已支持。

## 9. failover 恢复语义

### 9.1 input failover

```text
Sentinel master/replica 变化
        |
topology watcher 关闭当前 run
        |
resolver 选择新节点
        |
读取 replid/replid2 和目标 checkpoint
        |
优先 partial resync
        |
backlog/replid 不满足时 full sync
```

### 9.2 output failover

```text
旧 output master 断连或变为 replica
        |
当前 batch 返回错误，不提前推进 checkpoint
        |
关闭 run，重新解析 master
        |
从目标保存的 checkpoint 恢复 replay
```

必须继续遵守“对应数据被目标阶段接受后才能推进 checkpoint”的现有不变量。

### 9.3 一致性边界

Sentinel failover 建立在 Redis 异步复制之上。已被旧 master 接受但尚未复制到新
master 的写入可能丢失。GunYu 可以利用 checkpoint 和重放降低影响，但不能保证：

- 零 RPO；
- exactly-once；
- 强一致切换。

涉及 `INCR`、`LPUSH` 等非幂等命令时，必须通过业务值、checkpoint 和 metadata
验证恢复结果，不能只比较进程健康或 key 数量。

## 10. 测试方案

### 10.1 单元测试

- Sentinel 配置默认值、校验、YAML/CLI 解码和 Clone。
- Sentinel AUTH/ACL、TLS 参数选择。
- master reply 和 replicas reply 解析。
- down/disconnected flags 过滤。
- 多 Sentinel fallback 和错误聚合。
- IPv4、IPv6、hostname 地址处理。
- `syncFrom` 三种策略。
- Sentinel topology 前后 master 变化比较。
- `FixVersion` 从数据节点读取版本。
- `client.NewRedis` 只连接当前 master。
- Sentinel election key 在物理 master 切换前后保持不变。
- 物理地址变化后仍可通过 replid/replid2 找回原 channel/checkpoint。

### 10.2 集成测试

测试环境至少包含：

```text
3 Sentinel + 1 master + 2 replicas
```

场景包括：

- source Sentinel failover，持续写入并验证最终业务值。
- target Sentinel failover，验证 checkpoint 不越过未确认数据。
- `master`、`slave`、`prefer_slave` 切换。
- Sentinel 节点逐个不可用，仍可通过其他 Sentinel 解析。
- 全部 Sentinel 暂时不可用后恢复。
- 数据节点认证和 Sentinel 认证使用不同账号。
- TLS/security matrix。
- `sync`、`pipeline`、`parallel` 分别验证；未通过的模式必须拒绝。
- standalone/cluster/sentinel 混合拓扑。
- 非 bisync 运行不产生 `redis-gunyu-bisync:*` metadata。

### 10.3 HA 专项测试

启动两个 GunYu 实例，并故意配置不同 topology ticker 或注入查询延迟：

1. 两实例竞争同一 Sentinel source。
2. 对 source 执行 Sentinel failover。
3. 确认 election key 始终相同。
4. 确认任一时刻最多一个 replay leader。
5. 使用非幂等计数器验证不存在双重回放。
6. 验证旧 leader 停止、resign 和新 leader 接管过程。

该测试也可以作为后续修复 Redis Cluster election identity 的基线。

### 10.4 最低回归门禁

实现完成后至少执行：

```bash
go test ./config ./pkg/redis/... ./syncer ./cmd -count=1
go test ./... -count=1
make test-static
make test-race
make test-integration
make test-e2e-smoke
```

由于改动涉及配置、认证、TLS、Redis client、角色、拓扑、进程 restart 和 control
plane，还需要执行对应 security matrix、cluster integration、nonbisync category10、
etcd control-plane runners，以及 source/target failover 的 restart/resume E2E。

如果 Sentinel 支持 bisync，还必须补充 checkpoint/bisync 包测试和 bisync
category1/2/3/5。未在本地执行的 TLS、etcd、soak 或 benchmark 门禁需要在交付说明
中明确标记为未验证。

## 11. 实施顺序

### 阶段一：配置和 resolver

- Sentinel options、校验和 Clone。
- Sentinel 命令查询与解析。
- 数据节点角色校验。
- resolver 单元测试。

### 阶段二：拓扑和连接接入

- `FixTopology`、`FixVersion`。
- input/output 连接创建。
- topology 组合和 watcher。
- 普通单实例 failover 测试。

### 阶段三：HA election

- Sentinel 稳定 election identity。
- 多 GunYu 错峰拓扑发现测试。
- 非幂等命令和 checkpoint 验证。

### 阶段四：完整模式和文档

- sync/pipeline/parallel 和 bisync 门禁。
- 中英文配置、注意事项和测试文档。
- 发布兼容性、升级和回滚说明。

## 12. 结论

Sentinel 支持不需要重构现有同步数据路径，也不需要为了磁盘恢复引入全局稳定
`InputID`。最小且可靠的实现是：

```text
Sentinel 发现物理节点
    + 现有 standalone 数据面
    + run ID/checkpoint 恢复
    + topology 变化后重建 syncer
    + masterName 作为稳定 HA election identity
```

这样既与现有 Redis Cluster failover 行为保持一致，又避免在 Sentinel 模式中复制
现有 master-address election key 的双 leader 风险。
