# Redis-GunYu 测试体系改进方案与实施设计

> 状态：已实施，发布长稳按版本执行  
> 文档版本：v1.1  
> 基线日期：2026-08-27  
> 适用范围：Redis-GunYu 单向同步、双向同步、Redis 客户端、RDB/AOF、checkpoint、控制面及发布回归  
> 目标读者：负责实施本方案的 AI agent、代码评审者、发布负责人

## 1. 文档目的

本文将当前仓库中分散的 Go 测试、真实 Redis integration 测试、单向/双向 E2E 脚本、版本矩阵、长稳和性能测试，整理成一套可持续执行的工程门禁。

实施完成后应回答以下问题：

1. 一个普通 PR 最少必须通过哪些测试？
2. 改动 RDB、checkpoint、cluster 路由或 bisync 时，应追加哪些专项回归？
3. 如何在临时、真实 Redis 环境中安全运行测试？
4. 哪些测试进入 PR、Nightly 和 Release 门禁？
5. 如何证明测试没有因为环境缺失而被静默跳过？
6. 如何保留日志、拓扑、配置和一致性报告供失败分析？

本文是实施设计，不要求一次性重写现有测试。实施时优先复用当前脚本、helper 和比较工具。

## 2. 当前基线

### 2.1 测试资产

截至基线日期，仓库包含：

| 项目 | 数量/状态 |
| --- | ---: |
| Go package | 37 |
| `_test.go` 文件 | 48 |
| Test/Example 函数 | 249 |
| 带 `integration` build tag 的测试函数 | 17 |
| Benchmark | 4 |
| E2E shell 脚本 | 32 |
| E2E shell 代码量 | 约 9459 行 |
| 默认 Go 测试语句覆盖率 | 30.5% |

当前测试资产主要位于：

- `pkg/**`、`syncer/**`：单元测试和带 build tag 的 Redis integration 测试。
- `tests/nonbisync/**`：单向同步 E2E、failover、混合拓扑、过滤、长稳、Modules、安全和版本矩阵。
- `tests/bisync/**`：双向收敛、RDB/checkpoint、keyspec、failover、外部集群、长稳、benchmark、Modules。
- `.github/workflows/goci.yaml`：构建、默认 Go 测试和部分 Redis integration。

### 2.2 已验证结果

基线检查得到以下结果：

| 命令/场景 | 结果 |
| --- | --- |
| `go build ./...` | 通过 |
| `go test ./... -count=1` | 通过 |
| 默认测试覆盖率 | 30.5% |
| `go test -race ./... -count=1` | 失败，测试代码存在共享 `err` 变量竞态 |
| `go vet ./...` | 失败，存在 3 个标准方法签名告警和 1 个 unreachable code |
| Redis 8.6.2 standalone/cluster integration | 除 `syncer` 外通过 |
| `syncer` integration | 编译失败，调用了已删除的 `RedisOutput.checkReplies/checkTxnReplies` |
| Redis 8.6.2 standalone -> standalone 单向 E2E | `sync` 模式通过，包括全量、增量、离线写入和重启续传 |

### 2.3 当前门禁缺口

1. GitHub Actions 没有运行大型 E2E 脚本。
2. CI integration 只运行 `cmd`、`pkg/cluster`、`pkg/redis/client/cluster`、`pkg/redis/client/conn`，遗漏 `pkg/redis` 和 `syncer`。
3. integration 测试允许在 Redis 不可用时 `Skip`，CI 可能出现“任务成功但关键测试未执行”。
4. 没有 race 门禁、coverage 门禁和 Nightly/Release workflow。
5. `run_all.sh` 不是完全自包含入口：部分双向类别需要外部 cluster，Modules 需要 Docker，长稳测试需要人工分档。
6. Redis 8 支持口径不统一：`docs/test_zh.md` 声明支持 Redis 8，而 bisync durability runner 默认拒绝 Redis 8。
7. 文档中的历史“通过”记录没有统一附带版本、commit、配置和测试报告，难以重现。

## 3. 目标与非目标

### 3.1 目标

1. 建立统一、本地与 CI 一致的测试入口。
2. PR 在 15 分钟左右发现编译、单元、竞态、Redis 协议和核心同步链路回归。
3. Nightly 覆盖 failover、恢复、混合拓扑、安全、控制面和模块场景。
4. Release 使用与生产一致的 Redis 版本、拓扑、模块和 TLS 配置执行版本矩阵、长稳及性能测试。
5. 所有强制测试明确区分 PASS、FAIL、SKIP；强制测试不允许 SKIP。
6. 测试失败后保留足够证据，使问题能在本地重现。
7. 建立改动区域到回归集合的映射，避免所有 PR 都运行完整笛卡尔积。

### 3.2 非目标

1. 不在第一阶段重写现有 category 脚本。
2. 不用单一覆盖率百分比替代真实 Redis 一致性验证。
3. 不允许测试连接或清理生产 Redis。
4. 不在 PR 中执行 2h/4h/6h 长稳或完整性能扫描。
5. 不把 Redis 异步复制本身的已知数据窗口伪装成 GunYu 的强一致保证。

## 4. 设计原则

### 4.1 风险优先

测试优先级按潜在数据损失风险排序：

1. RDB 全量和 RDB/AOF 切换边界。
2. checkpoint 推进、失败恢复和非幂等命令重放。
3. cluster MOVED/ASK、failover、拓扑刷新和 slot 变化。
4. bisync 回环抑制、双写冲突和 metadata 状态。
5. 过滤投影、DB/slot 映射和事务完整性。
6. API、日志、metric 和辅助模块。

### 4.2 可丢弃环境

- 自动化创建的 Redis 必须使用临时目录和测试专用端口。
- 启动前必须探测端口，端口被占用时直接失败，不得先执行 shutdown。
- cleanup 只能操作本次运行记录的 PID、端口和临时目录。
- 外部集群 runner 在执行 `FLUSHALL` 前必须要求显式变量 `ALLOW_FLUSH_EXTERNAL_REDIS=1`。
- CI 和发布环境不得使用默认的长期运行开发集群。

### 4.3 结果可证明

同步测试不能只检查进程退出码，至少包含：

- 业务 key 最终状态比较。
- 非幂等命令结果，如 `INCR`、`LPUSH`、`XADD`，没有重复放大。
- TTL 在允许误差范围内一致。
- checkpoint、latest、frontier、commit 等 metadata 满足对应模式的不变量。
- 日志中没有 panic、fatal、unexpected EOF、持续重试或错误循环。
- restart/failover 后确实处理了故障后的新写入。

### 4.4 分层而非全量笛卡尔积

PR 只运行代表性组合；Nightly 扩大拓扑和模式；Release 才运行生产版本矩阵和长稳。

## 5. 目标测试架构

### 5.1 L0：静态与构建检查

覆盖：

- `gofmt` 差异。
- `go mod tidy` 差异。
- `go vet`。
- `go build ./...`。
- shell 脚本使用 `bash -n`；如果 CI 安装了 ShellCheck，再运行 ShellCheck。

目标耗时：2 分钟以内。

### 5.2 L1：Go 单元测试

覆盖：

- 全部不带 integration tag 的 Go 测试。
- 单元覆盖率报告。
- 重点包单独输出覆盖率，避免总体数字掩盖核心包下降。

命令基线：

```bash
go test ./... -count=1 -coverprofile=artifacts/unit.cover
go tool cover -func=artifacts/unit.cover > artifacts/unit-coverage.txt
```

目标耗时：5 分钟以内。

### 5.3 L2：Race 测试

PR 首先覆盖并发风险最高的包：

```bash
go test -race -count=1 \
  ./pkg/io/pipe \
  ./pkg/store \
  ./pkg/redis/... \
  ./syncer
```

Nightly 再运行：

```bash
go test -race ./... -count=1
```

任何 race 报告均为失败，不允许通过重跑隐藏。

### 5.4 L3：真实 Redis Go Integration

每个 job 创建：

- 1 个 standalone master。
- 1 个 3 master + 3 replica cluster。
- 动态发现一个 master 和其 replica。

需要导出：

```text
TEST_REDIS_ADDR
TEST_REDIS_CLUSTER_ADDR
TEST_REDIS_CLUSTER_MASTER_ADDR
TEST_REDIS_CLUSTER_REPLICA_ADDR
TEST_REDIS_STANDALONE_ADDR
TEST_REDIS_CLUSTER_VERSION
REQUIRE_REDIS_INTEGRATION=1
```

运行范围：

```bash
go test -tags=integration -count=1 -v \
  ./cmd \
  ./pkg/cluster \
  ./pkg/redis \
  ./pkg/redis/client/cluster \
  ./pkg/redis/client/conn \
  ./syncer
```

当 `REQUIRE_REDIS_INTEGRATION=1` 时，环境缺失必须 `t.Fatal`，不能 `t.Skip`。本地未设置该变量时仍可保留 Skip 便利性。

### 5.5 L4：E2E Smoke

PR 运行以下代表性组合：

| 路径 | Runner | 模式 | 核心断言 |
| --- | --- | --- | --- |
| standalone -> standalone 单向 | nonbisync category3 | `sync` | 全量、增量、离线写、restart、单向语义 |
| cluster -> cluster 单向 | nonbisync category1 | `pipeline` | cluster 路由、事务、业务收敛、无 bisync metadata |
| cluster <-> cluster 双向 | bisync category1 | `sync` | 双向收敛、回环抑制、非幂等命令 |
| cluster <-> cluster 恢复 | bisync category2 | `pipeline` | restart、PSYNC offset、frontier/commit |

PR 不运行 `parallel`，由 Nightly 覆盖；如果 PR 修改 `parallel` 专属代码，则路径过滤器必须追加对应 scenario。

### 5.6 L5：Nightly Regression

Nightly 应覆盖：

- nonbisync category1 到 category10。
- bisync category1 到 category5、category8。
- `sync`、`pipeline`、`parallel` 模式。
- source failover、target failover、syncer restart、离线恢复。
- standalone、cluster 和混合拓扑。
- Redis 控制面与 etcd 控制面。
- auth；TLS 单独 job。
- Modules 单独 Docker job。

category6/7 外部集群测试不得默认指向固定的 `7000-7102` 长期实例。Nightly 应由 workflow 创建专用集群，并显式传入 `LEFT_ADDRS/RIGHT_ADDRS`。

### 5.7 L6：Release Regression

Release 门禁包含：

- 目标 Redis 版本矩阵。
- 实际生产拓扑和配置的等价环境。
- 2h 长稳；涉及 RDB、checkpoint、replay、cluster 或 bisync 的重大改动追加 4h、6h。
- benchmark 和同步延迟阈值。
- Redis Modules、TLS、ACL/密码、etcd 控制面。
- 升级和回滚 checkpoint 兼容测试。

## 6. 测试矩阵

### 6.1 PR 最小矩阵

| Redis | 拓扑 | 方向 | 模式 | 触发 |
| --- | --- | --- | --- | --- |
| Redis 7 | standalone -> standalone | 单向 | sync | 所有 PR |
| Redis 7 | cluster -> cluster | 单向 | pipeline | 所有 PR |
| Redis 7 | cluster <-> cluster | 双向 | sync | 所有 PR |
| Redis 7 | cluster <-> cluster | 双向 | pipeline | 所有 PR |
| Redis 8 | standalone -> standalone | 单向 | sync | RDB/Redis 兼容相关 PR；稳定后改为所有 PR |

如果项目正式声明 Redis 8 为完整支持，应将 Redis 8 cluster smoke 加入所有 PR。

### 6.2 Nightly 矩阵

| 维度 | 值 |
| --- | --- |
| Redis | 当前最低支持版本、Redis 7 最新 patch、Redis 8 最新验证版本 |
| 拓扑 | S->S、C->C、S->C、C->S |
| 方向 | nonbisync、bisync |
| replay | sync、pipeline、parallel |
| 扰动 | source failover、target failover、restart、offline catch-up |
| 控制面 | Redis、etcd |
| 安全 | password/ACL、TLS |

为控制时间，不需要执行全部笛卡尔积。至少保证每个维度值在一个高风险组合中被覆盖。

### 6.3 Release 兼容矩阵

具体版本必须来自项目支持策略，不使用模糊的 `latest` 作为唯一门禁。

| 源端 | 目标端 | 要求 |
| --- | --- | --- |
| Redis 6 | Redis 6/7 | 支持范围内完整单向；不支持命令有明确策略 |
| Redis 7 | Redis 6/7/8 | RDB、AOF、FUNCTION 降级、failover |
| Redis 8 | Redis 8 | RDB v13、SLOT_INFO、standalone 和 cluster |
| Redis 8 | Redis 7 | 仅在声明支持降级时进入门禁 |

在 Redis 8 bisync durability 验证完成前，文档必须明确标为“实验性”或“未完成发布门禁”，不能同时出现“已完全支持”和 runner 默认拒绝两种结论。

## 7. 按改动范围选择回归

| 改动路径/领域 | 必跑单元 | 必跑 E2E/专项 |
| --- | --- | --- |
| `pkg/rdb/**`、`pkg/rdbrestore/**`、`pkg/store/**` | 对应包、`syncer` | bisync category3、nonbisync category3、版本矩阵 |
| `syncer/output*`、checkpoint/replay | `syncer`、`pkg/redis/checkpoint` | 两边 category1/2/3 |
| `pkg/redis/client/cluster/**` | cluster client + race | bisync category4/5、nonbisync category1/4/5 |
| `pkg/filter/**`、`pkg/redis/keyspec/**` | filter、keyspec、cluster route | bisync category4、nonbisync category7 |
| config、安全、TLS | `config`、Redis client | security matrix |
| `pkg/cluster/**` 控制面 | cluster integration | nonbisync category10、两个 etcd runner |
| Redis Modules | keyspec + RDB | bisync category10、nonbisync category11 |
| API/status/restart | `cmd`、`pkg/api`、`syncer` | restart/resume category + API 断言 |
| metric/性能路径 | metric、syncer | benchmark + delay threshold |

## 8. 分阶段实施方案

### 8.1 阶段 P0：恢复测试基线可信度

目标：所有基础命令可作为硬门禁。

#### P0-1 修复 `syncer` integration 编译

文件：`syncer/output_integration_test.go`

实施要求：

1. 将已不存在的 `ro.checkReplies` 替换为 `common.CheckRepliesError`。
2. 将已不存在的 `ro.checkTxnReplies` 替换为 `common.CheckTxnRepliesError`。
3. 删除不再需要的 `RedisOutput` 实例。
4. 保留 success、普通 reply error、事务 success、事务运行时 error 四类断言。
5. 运行真实 standalone Redis 验证，不允许只保证编译。

验收：

```bash
go test -tags=integration -run TestCheckRepliesWithRealRedis -v ./syncer
```

#### P0-2 修复 race 测试

文件：`pkg/redis/client/cluster/redirect_test.go`

根因：两个 server handler 使用 `_, err = conn.Write(...)`，捕获并写入测试函数外层的同一个 `err`。

实施要求：

- handler 内使用局部变量，例如 `_, writeErr := conn.Write(...)`。
- 继续等待 `sourceDone` 和 `targetDone`，不能通过删除等待绕开竞态。
- 对该包连续运行至少 10 次 race 测试，排除时序偶现。

验收：

```bash
go test -race ./pkg/redis/client/cluster -run TestTxnBatcherRetriesOnAsk -count=10
go test -race ./... -count=1
```

#### P0-3 处理 `go vet` 基线

当前问题：

- `pkg/util/slice_buffer.go` 的 `ReadByte()`、`Seek()` 名称与标准接口签名冲突。
- `pkg/store/aof_reader.go` 的 `Seek()` 名称与 `io.Seeker` 签名冲突。
- `pkg/rdb/loader_test.go` 存在 `return` 后 unreachable code。

实施要求：

1. 先用 `rg` 审计所有调用点和外部可见性。
2. unreachable test 必须决定是删除死代码还是恢复该用例，不能仅添加忽略注释。
3. 对非标准方法，优先改为表达真实语义的名字，如 `MustReadByte`、`MustSeek`、`SeekTo`，并更新全部调用方。
4. 如果方法属于外部兼容 API，先记录兼容影响；短期 CI 可使用 `go vet -stdmethods=false ./...`，但必须建立后续迁移任务，不能永久隐藏其他 vet 问题。

验收：`go vet ./...` 最终无告警。

#### P0-4 修正 integration CI 范围

修改 `.github/workflows/goci.yaml`：

- integration job 加入 `./pkg/redis` 和 `./syncer`。
- cluster 启动后动态发现 master 与 replica，写入 `GITHUB_ENV`。
- 导出 `TEST_REDIS_CLUSTER_VERSION`，值来自 `redis-server --version`。
- 设置 `REQUIRE_REDIS_INTEGRATION=1`。
- 测试前输出 `INFO server`、`ROLE`、`CLUSTER INFO`、`CLUSTER NODES`。
- cleanup 使用实际记录的端口和临时目录。

#### P0-5 统一 Redis 8 支持声明

需要同步检查：

- `docs/test_zh.md`
- `docs/test_en.md`
- `tests/bisync/README.md`
- `tests/bisync/run_category9.sh`
- release notes 和配置文档

输出一个明确状态：

- 代码解析支持。
- standalone E2E 支持。
- cluster E2E 支持。
- bisync 支持。
- 2h/4h/6h durability 是否通过。

只有全部发布门禁通过后才能标记“完整支持 Redis 8”。

### 8.2 阶段 P1：统一本地入口

#### P1-1 增加 Makefile targets

建议新增：

```text
test-unit
test-race
test-integration
test-e2e-smoke
test-nightly
test-release
test-coverage
test-clean
```

约束：

- target 只负责组合稳定脚本，不复制大段 Redis 启动逻辑。
- artifacts 默认写入 `.artifacts/tests/<run-id>/`，并加入 `.gitignore`。
- `test-clean` 只能清理本项目带 run-id 的 artifact 和已登记临时资源。
- Make target 和 CI 必须调用同一底层脚本。

#### P1-2 新增统一 integration runner

建议文件：`tests/integration/run_go_integration.sh`

职责：

1. 解析 `REDIS_SERVER_BIN` 或 `REDIS_DEPLOY_ROOT`。
2. 创建临时目录。
3. 选择/校验一组测试端口。
4. 启动 standalone 和 3 主 3 从 cluster。
5. 动态发现 master/replica。
6. 导出测试环境变量。
7. 执行带 tag 的 Go 测试。
8. 保存 Redis 日志和 topology。
9. 按实际 PID/端口 cleanup。

禁止行为：

- 启动前对固定端口执行 `shutdown`。
- 对空变量或宽泛目录执行递归删除。
- 复用开发者长期运行的 Redis。

#### P1-3 增加强制测试执行校验

建议新增一个小型 Go 工具 `tests/cmd/testjson_gate`，解析 `go test -json`，而不是 grep 文本日志。

输入：

- Go test JSONL。
- 必须执行的 test 名称或 package 列表。
- 是否允许 Skip。

输出：

- PASS/FAIL/SKIP 汇总 JSON 和 Markdown。
- 缺少预期测试或出现强制 Skip 时返回非零。

### 8.3 阶段 P2：PR CI 门禁

将 `goci.yaml` 拆成可并行 job：

1. `static-build`
2. `unit`
3. `race-core`
4. `integration-redis7`
5. `e2e-smoke-nonbisync`
6. `e2e-smoke-bisync`
7. `integration-redis8`，初期可仅在相关路径触发，稳定后改为必跑

建议超时：

| Job | timeout |
| --- | ---: |
| static-build | 5m |
| unit | 10m |
| race-core | 15m |
| integration | 15m |
| 单个 E2E smoke | 20m |

所有 job 使用 `concurrency.cancel-in-progress`，但 cleanup 必须放在 `if: always()` 中。

### 8.4 阶段 P3：Nightly

新增 `.github/workflows/nightly-regression.yaml`，支持：

- cron 每日执行。
- `workflow_dispatch` 手工触发。
- 输入 Redis 版本、scenario 和 `KEEP_TMP`。
- job 失败时上传全部 artifacts。

建议分组：

| Job | 内容 |
| --- | --- |
| nonbisync-core | category1-8 |
| nonbisync-resilience | category9-10 |
| etcd（默认禁用） | 手工启用的 nonbisync/bisync etcd 控制面测试 |
| bisync-core | category1-5、8 |
| security | auth/TLS |
| modules | bisync category10、nonbisync category11 |
| compatibility | 目标 Redis 版本 smoke |

不要在同一 job 中串行执行所有类别，否则一个环境问题会丢失其他类别结果。

### 8.5 阶段 P4：Release

新增手工触发 `.github/workflows/release-regression.yaml` 或在独立测试平台执行。

输入：

- Git commit/tag。
- Redis server binaries 或镜像 digest。
- source/target 版本。
- soak tier。
- replay modes。
- benchmark QPS 和 delay threshold。

输出：

- 每个矩阵组合的 Markdown summary。
- 原始 JSONL 指标。
- Redis 和 GunYu 配置。
- 二进制版本、commit、系统信息。
- 数据比较报告。
- 资源趋势和同步延迟 p50/p95/p99/max。

## 9. 数据一致性判定设计

### 9.1 业务数据 oracle

优先复用 `tests/bisync/cmd/bisync_compare`，并补足以下语义：

- string：二进制安全比较。
- list：顺序和重复元素一致。
- set：无序集合一致。
- hash：field/value 一致。
- zset：member/score 一致。
- stream：entry ID 和 field/value 一致。
- TTL：允许配置误差窗口，不比较绝对毫秒完全相等。
- Modules：使用模块命令读取逻辑值，不能只依赖 `TYPE`。

### 9.2 恢复不变量

restart/failover 用例至少验证：

1. 故障前写入收敛。
2. 故障窗口内写入被记录。
3. 恢复后故障窗口内写入收敛。
4. 恢复后新写入继续收敛。
5. PSYNC resume offset 非零；如果发生预期 full sync，则报告必须明确记录。
6. 非幂等计数没有重复。

### 9.3 Bisync metadata 不变量

- `sync` 模式：检查 `latest` 形态及 commit 清理。
- `pipeline/parallel`：检查 frontier 推进和 commit journal 最终清空。
- 纯 RDB 阶段：只允许设计规定的临时 marker。
- nonbisync：不得创建 `redis-gunyu-bisync:*` namespace。

具体 key 名称应从代码常量或 helper 获取，避免在多个脚本复制字符串。

## 10. Coverage 策略

覆盖率不是发布充分条件，但应防止单元保护持续下降。

### 10.1 阶段目标

| 阶段 | 总体 | 核心包要求 |
| --- | ---: | --- |
| 初始门禁 | >= 当前基线 30.5% | 改动包不得下降超过 1 个百分点 |
| 第二阶段 | >= 35% | `syncer/rdb/store/checkpoint` >= 50% |
| 第三阶段 | >= 45% | 高风险核心包 >= 60% |

不要为了数字给生成代码、简单 getter 或不可达分支编写低价值测试。

### 10.2 优先补测分支

1. checkpoint 成功、业务写失败；业务写成功、checkpoint 失败。
2. AOF 截断、半条 RESP、损坏 checksum。
3. RDB 未知 opcode、损坏 length、Redis 版本边界。
4. MOVED/ASK 连续重定向和拓扑刷新失败。
5. EXECABORT、事务运行时错误和部分 queue 错误。
6. storer 磁盘错误、文件轮转和恢复。
7. shutdown/SIGTERM/SIGKILL 边界。
8. API restart/pause/resume/fullsync 的状态机。

## 11. Artifact 与可观测性

每个 integration/E2E job 生成独立 run-id，目录至少包含：

```text
artifacts/
  manifest.json
  summary.md
  commands.log
  gunyu/
    config.yaml
    stdout.log
    status-before.json
    status-after.json
  redis/
    version.txt
    topology-before.txt
    topology-after.txt
    node-*/redis.conf
    node-*/redis.log
  compare/
    result.json
    result.md
  metrics/
    samples.jsonl
    summary.md
```

`manifest.json` 必须记录：

- Git commit、dirty 状态。
- Go version、OS、arch。
- Redis binary path、version 或镜像 digest。
- runner、scenario、mode、随机 seed。
- 端口、临时目录和开始/结束时间。

成功 job 可以只保留 summary；失败 job 必须上传完整 artifacts。

## 12. 安全约束

1. 外部地址默认只允许环回地址；使用非环回地址必须显式确认。
2. 会执行 `FLUSHALL`、failover、shutdown 或 slot 操作的 runner 必须要求：

   ```text
   ALLOW_DESTRUCTIVE_REDIS_TESTS=1
   TEST_ENVIRONMENT_ID=<非空测试环境标识>
   ```

3. runner 启动时打印目标地址并再次校验变量。
4. 禁止接受空的临时目录变量执行删除。
5. TLS 私钥和密码不得写入上传 artifact；配置归档前必须脱敏。
6. Modules 镜像必须在 Release 门禁固定 digest，不能只用 `latest`。

## 13. Agent 实施任务清单

实施 agent 应按以下顺序提交，避免把基础修复、CI 重构和大规模测试改动混在一个 PR。

### Task A：基础修复

- [x] 修复 `syncer` integration 编译。
- [x] 修复 cluster redirect race 测试。
- [x] 处理 vet 告警。
- [x] 跑默认、race、integration 测试。
- [x] 不修改行为代码，除非测试揭示真实生产缺陷。

验收：P0 所有命令通过。

### Task B：统一 Integration Runner

- [x] 新增 `tests/integration/run_go_integration.sh`。
- [x] 安全创建 standalone 和 3 主 3 从 cluster。
- [x] 动态导出 master/replica 环境变量。
- [x] 增加 required integration 模式。
- [x] 保存 artifacts 并验证 cleanup。

验收：本地 Redis 7、Redis 8 分别运行成功，且没有残留进程。

### Task C：Makefile 与报告

- [x] 新增统一 Make targets。
- [x] 新增 test JSON gate 或等价的结构化校验工具。
- [x] 生成 coverage 和 summary。
- [x] 更新测试 README。

验收：开发者只需执行 `make test-*`，CI 不再复制命令。

### Task D：PR CI

- [x] 拆分静态、unit、race、integration、E2E smoke jobs。
- [x] 加入 Redis 7/8 明确版本。
- [x] 上传失败 artifacts。
- [x] 验证测试缺失、Skip、Redis 启动失败都会使 job 失败。

验收：故意破坏一个必要环境变量时 CI 必须红；恢复后全部绿。

### Task E：Nightly

- [x] 新增 Nightly workflow。
- [x] 分开 core、resilience、security、modules、compatibility。
- [x] 为外部 cluster runner 提供专用环境和显式 destructive guard。
- [x] 增加失败重现命令。

验收：一次完整 Nightly 生成逐类别报告，不因一个类别失败丢失其他结果。

### Task F：Release Matrix

- [x] 明确 Redis 支持版本表。
- [x] 固定 Redis/Modules 版本或镜像 digest。
- [x] 实现版本矩阵、2h/4h/6h soak 和 benchmark 的人工发布门禁。
- [x] 增加升级/回滚 checkpoint 用例。
- [x] 统一 Redis 8 文档状态。

验收：发布负责人可以根据报告明确做出通过/阻断决策。

## 14. 总体验收标准

实施完成必须满足：

1. `go build ./...`、`go test ./...`、`go vet ./...`、核心 `go test -race` 全部通过。
2. 带 tag 的强制 integration 测试全部实际执行，不存在静默 Skip。
3. PR 至少覆盖一个 standalone 单向、一个 cluster 单向、一个 cluster 双向和一个恢复场景。
4. Nightly 覆盖三种 replay 模式、四种拓扑方向和 source/target failover。
5. Release 对目标生产 Redis 版本完成真实环境矩阵。
6. 每个 E2E 通过数据 oracle 和 metadata 不变量判定，而不是只检查进程状态。
7. 测试失败可以仅凭 artifacts 和 manifest 在本地复现。
8. 测试不得关闭、清空或修改未由本次运行创建/授权的 Redis。
9. Redis 8 支持声明与实际门禁一致。

## 15. 推荐执行顺序

```text
P0 基线修复
  -> P1 统一 runner 和 Makefile
  -> P2 PR CI smoke
  -> P3 Nightly 完整回归
  -> P4 Release 版本矩阵、长稳、性能、升级回滚
```

每个阶段完成后都应更新本文“当前基线”和对应 README。不要在基础 race/integration 仍失败时先增加更多脚本，否则测试数量增加但门禁可信度不会提高。

## 16. 实施结果

截至 2026-08-27，已完成：

- P0：integration 编译、race、vet、强制 Redis integration 和 Redis 8 状态统一。
- P1：`tests/integration/run_go_integration.sh`、`testjson_gate`、Makefile 统一入口和 artifacts。
- P2：PR Redis 构建、static、unit、race、Redis 7/8 integration、nonbisync/bisync E2E 门禁。
- P3：Redis 7.4.1/8.0.0 Nightly、Redis 控制面、TLS、Modules 和拥有型 external cluster；etcd 控制面为默认禁用的手工 suite。
- P4：可配置 Redis 版本、replay mode、durability tier、QPS 和同步延迟阈值的 Release workflow。

本地验收已实际完成 static、coverage、全量 race、Redis 7.4.1 与 Redis 8.6.2 强制 integration、两版本四场景 E2E smoke、拥有型双 cluster destructive 回归，以及 `v1.14 -> 当前版本 -> v1.14` checkpoint 升级/回滚。Redis 7.4.1/8.0.0 的 CI 源码构建矩阵、TLS、Modules、长稳和 benchmark 由对应 GitHub Actions 首次运行后形成最终发布证据；未生成报告前不得把自动化“已实现”等同于目标版本“已发布认证”。

`SliceBuffer.ReadByte/Seek` 和 `AofRotateReader.Seek` 为消除错误的标准接口暗示，分别改名为 `MustReadByte/MustSeek` 和 `SeekOffset`。这些导出方法不是项目承诺的稳定外部 API；如有下游直接调用，需要在升级时同步改名。
