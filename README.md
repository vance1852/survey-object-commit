# 巡测对象的断续上传与版本兑现

存储联调使用合成设备、时间轴和原始字节。设备记录由各客户端及介质的输入组成，每份记录可独立使用。

## 业务协议

设备以 `node` 标识，空间按实际字节记账。本地设备协议的写入为 `PUT /devices/{node}/parts/{part}`，请求正文为原始字节，响应里的 `state=durable` 表示写已进入非易失介质。响应丢失或 `staged` 均不能证明已持久。 `GET /devices/{node}/parts/{part}` 查询最近可证明的状态。`DELETE` 到同一路径删除该物理段，结果未知时可再查询。段的 `index` 和 `offset` 从零起，`file` 指向相应的原始字节。
`base` 是客户端见到的公共版本，0 表示从未发布该键。会话的 `size` 单位为字节，`sha256` 对应按逻辑次序拼出的字节串。材料给出每租户预留和每设备物理上限，同一租户内允许共享内容相同的段；其他租户不得消费本租户预留。读取令牌的 `until` 使用本地时轴，右端点不包含。

## 本地设备资料

运行环境为 Python 3.11.2，使用标准库。设备资料端默认仅在 127.0.0.1:8090 运行，使用 --port 可另设端口。

~~~sh
python3 device_fixture.py fixtures/parallel-commits
~~~

GET /fixture/events 返回设备参数、字节目录和按到达顺序记录的输入。同一时刻按文件先后排列。GET /fixture/objects/文件名 取原始字节。GET /fixture/journal 查看资料端已收到的设备请求，每个请求记录实际正文长度和摘要。

events.json 中的 packets 是可重放的设备响应。资料端按实际 HTTP 方法、路径和完整原始请求正文匹配第一条尚未使用的记录。没有匹配时返回 404。lag_ms 是回包延迟，drop 代表设备收到请求后直接断开连接，接收方需要以其他报告确认结果。没有 HTTP 交互的设备和客户端动作直接取 events。重新启动资料端会回到记录开头。

在项目根目录运行 python3 -m unittest -v 检查事件、对应字节、设备响应及接收日志。

## 对象存储服务

仓库现在包含一个仅使用 Python 标准库的本地对象存储实现：

- `objectstore/core.py`：持久化状态、摘要校验、版本乐观锁、读令牌、引用保护和用量对账。
- `objectstore/devices.py`：设备协议 HTTP 客户端及零配置本地设备后端。
- `objectstore/service.py`：副本放置、设备写入/查询/删除、崩溃恢复和垃圾段清理。
- `objectstore/server.py`：支持 JSON API、原始分段上传和 HTTP Range 下载的线程服务。
- `objectstore/replay.py`：按 `events.json` 时间轴驱动服务。
- `test_objectstore.py`：覆盖两个资料夹具、并行提交、超时、旧版本读令牌、回收悬而未决和 HTTP Range。

### 一键核对两个资料场景

该命令会自动启动资料端、按时间轴执行并断言所有设备报文均被正确匹配：

~~~sh
python3 -m objectstore run-scenario fixtures/parallel-commits
python3 -m objectstore run-scenario fixtures/conflicting-retransmission
~~~

并行提交场景结束时可核对到：`u14` 凭基准 `12` 发布版本 `13`，重试的 `u13` 得到
`base_conflict` 和可复用段 `shared`；设备实际占用为 `a=16、b=24、c=0`，
租户在途预留为 `8`，待确认回收为 `0`，旧令牌 `r12` 的区间读取仍与 `old.bin` 一致。

### 启动持续服务

连接已经启动的资料端：

~~~sh
python3 device_fixture.py fixtures/parallel-commits --port 8090
python3 -m objectstore serve --port 8080 \
  --data-dir /tmp/objectstore-state \
  --device-base-url http://127.0.0.1:8090
~~~

也可以让对象服务在同一进程中启动资料端，并自动载入策略和初始版本：

~~~sh
python3 -m objectstore serve --port 8080 \
  --data-dir /tmp/objectstore-state \
  --with-fixture fixtures/parallel-commits --fixture-port 8090
~~~

不传 `--device-base-url` 或 `--with-fixture` 时，服务使用 `--data-dir/devices`
下的本地设备文件，并默认提供两个持久副本。

### 常用 HTTP 流程

先声明对象、基准版本、总长度和各段 SHA-256：

~~~sh
curl -sS -X POST http://127.0.0.1:8080/v1/sessions \
  -H 'Content-Type: application/json' \
  -d '{
    "session":"u15","tenant":"ridge-team","key":"next","base":0,
    "size":8,
    "sha256":"8d5c7964e3346c20dbfba840034066f55dcf898161b5a1d9dd512d242d2d8d52ba",
    "parts":["8d5c7964e3346c20dbfba840034066f55dcf898161b5a1d9dd512d242d2d8d52ba"]
  }'
~~~

发送原始分段字节；`index`、`offset` 和物理段名均与资料事件一致：

~~~sh
curl -sS -X PUT \
  'http://127.0.0.1:8080/v1/sessions/u15/parts/0?offset=0&name=a' \
  -H 'Content-Type: application/octet-stream' \
  --data-binary @fixtures/parallel-commits/objects/a.bin
~~~

提交前会再次检查分段覆盖、拼接后的整对象摘要、持久副本数和基准版本：

~~~sh
curl -sS -X POST http://127.0.0.1:8080/v1/sessions/u15/commit -d '{}'
curl -sS http://127.0.0.1:8080/v1/sessions/u15
curl -sS 'http://127.0.0.1:8080/v1/usage?tenant=ridge-team'
curl -sS http://127.0.0.1:8080/v1/reconcile
~~~

领取并范围下载某个不可变版本：

~~~sh
curl -sS -X POST http://127.0.0.1:8080/v1/read \
  -H 'Content-Type: application/json' \
  -d '{"key":"ridge","version":12,"token":"r12","until":27}'

curl -sS -D - \
  -H 'Range: bytes=2-8' \
  http://127.0.0.1:8080/v1/read/r12
~~~

也支持 `?offset=2&length=7`。令牌未到期前，即使当前版本已经前进，读取仍由该版本
引用的分段和本地校验存储提供。

设备补报可直接提交资料事件中的 receipt：

~~~sh
curl -sS -X POST http://127.0.0.1:8080/v1/receipts \
  -H 'Content-Type: application/json' \
  -d '{"session":"u13","part":"a","node":"a","state":"deleted"}'
~~~

### 对账字段

`GET /v1/usage?tenant=...` 同时给出：

- `reserved_bytes` / `active_upload_reserved_bytes`：在途上传声明预留。
- `committed_logical_bytes`：已公布版本的逻辑长度。
- `devices.<node>.durable_bytes`、`staged_bytes`、`corrupt_bytes`。
- `uncertain_write_bytes`：PUT 结果丢失或设备回复 `unknown`、尚不能证明去向的字节。
- `pending_reclaim_bytes`：已尝试删除但未收到 `deleted/absent` 确认的回收量。
- `actual_used_bytes`：保守占用，包含暂存、已知损坏、在途写入和待确认删除。
- `available_bytes`：设备上限减去保守占用；未确认空间不会再次分配。
- `eligible_deletions`：当前没有其他上传、版本或有效读令牌依赖的可清理段。

`GET /v1/sessions/{id}` 的 `reasons` / `why_not_publishable` 会明确列出
`incomplete_object`、`part_digest_mismatch`、`insufficient_durable_copies`
或 `base_conflict`。冲突结果中的 `useful_parts` 指出哪些摘要已被胜出当前版本或
足够副本覆盖，可免重发。

### 持久化与重启

`--data-dir/state.json` 在每次状态变更后原子替换并 fsync；验证过的分段位于
`--data-dir/cas/`。重启对象服务后：

~~~sh
curl -sS -X POST http://127.0.0.1:8080/v1/restart -d '{}'
~~~

会读回未提交/未决定的提交意图和未完成设备操作，并对未知 PUT 执行设备状态查询。
实际进程重启后直接使用同一个 `--data-dir` 也可恢复。元数据、CAS 和引用扫描会阻止
清理仍被其他上传、已提交版本或未到期读令牌依赖的段；迟到的删除回执只能移除对应
设备副本，不能删除仍被引用的内容身份。

### Python 事件门面

如果驱动程序已经按 `events.json` 的动作名编程，可使用：

~~~python
from storage import EventHarness

harness = EventHarness(fixture_dir="fixtures/parallel-commits")
print(harness.handle({"action": "query_usage", "tenant": "ridge-team", "at": 15}))
~~~

需要真实设备报文时使用 `FixtureReplayer` 或 `run_fixture_scenario()`；需要直接
HTTP 接入时运行 `python3 -m objectstore serve`。
