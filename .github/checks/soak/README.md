# 独立稳定性验证

本目录只提供合成负载、采样与校验工具。正式测量前按 [#176](https://github.com/hyperf/hf/issues/176) 核对候选、登记实测预算和故障时刻。测试数据及结果保存在仓库外。命令成功仅表示对应的检查通过。

## 环境

使用无其他作业的 Linux amd64 主机，普通用户、cgroup v2、Python 3.11 以上（含 ctypes）、支持 C11 和 GNU 原子内建函数的 cc、Bash、Go 稳定版、MySQL 8.4 及客户端、Redis 8 及客户端。先在模块根目录核实完整提交与工作树，并用 `GOWORK=off GOTOOLCHAIN=local go mod download` 预热。以下命令在本目录执行。工作目录须为短绝对路径，所有符号链接均需事先排除。不要使用共享数据库账户、已有库或生产主机。

~~~bash
set -euo pipefail
umask 077
export GOWORK=off GOTOOLCHAIN=local GOMAXPROCS=1
export PYTHONDONTWRITEBYTECODE=1
export SOAK_SHA="$(git rev-parse HEAD)"
work=$(mktemp -d "$HOME/soak.XXXXXXXX")
export SOAK_DIR="$work/db"
./build.sh "$work/bin"
(cd "$work/bin" && sha256sum -c SHA256SUMS)
./check-dependencies.sh "$work"
./dependencies.sh start "$SOAK_DIR"
./dependencies.sh restart "$SOAK_DIR"
python3 -B -m unittest -v test_plan tasks.test_retention test_watch test_timing
go test -race -count=1 ./order ./tasks ./rpc
~~~

`dependencies.sh` 创建 0700 目录、独占 MySQL 和 Redis。MySQL 关闭网络、X 协议及 binlog，在私有套接字上使用无密码的本地 root。Redis 只开放 0600 的 Unix 套接字，开启 AOF 并逐次同步。使用的回环端口为 18781–18787。先通过 `status` 核对归属。停止只操作已验证的实例，目录会保留。Linux 的 PID 1 必须能回收子进程。

启动前冻结 `GOMAXPROCS` 和 CPU 分配，随实测参数一起登记。默认应用使用一个 Go 逻辑处理器，继承负载进程允许的 CPU 集合。可选 `export GOMAXPROCS=2 SOAK_RPC_CPUS=0,1` 使用 Linux 的 `taskset` 将对照网关与下游固定在 CPU 0，故障网关与下游固定在 CPU 1。两者必须不同且可用。慢于 50 毫秒的网关、传输与下游处理分别写入 `stderr.log`。异常停压时，尚未结算的已完成请求另存为 `inflight.csv`。

## 短跑与反例

每次使用全新 SOAK_RUN 和新输出目录，名称限 1 至 24 位小写字母和数字。若某条命令失败，保存该目录，查清原因后使用新名称从头运行相应验证。完整输出含订单、任务和时间线，仅使用合成字段。

~~~bash
SOAK_RUN=smoke1 python3 -B run.py smoke "$work/bin" "$work/smoke1"
python3 -B verify.py "$work/smoke1" > "$work/smoke1.json"
python3 -B negatives.py "$work/smoke1"
SOAK_RUN=negative1 "$work/bin/order" negative > "$work/negative.jsonl"
SOAK_RUN=orders1 "$work/bin/order" drill > "$work/orders.jsonl"
for i in 1 2 3; do
  SOAK_RUN="recovery$i" "$work/bin/tasks" drill > "$work/recovery$i.jsonl"
done
SOAK_RUN=steps1 python3 -B run.py steps "$work/bin" "$work/steps1"
python3 -B verify.py "$work/steps1" > "$work/steps1.json"
SOAK_RUN=pilot1 python3 -B run.py pilot "$work/bin" "$work/pilot1"
python3 -B verify.py "$work/pilot1" > "$work/pilot1.json"
~~~

`order negative` 在独立新库的事务内制造漏单、重复通知和字段错误，逐项回滚并检查正常对照。`negatives.py` 仅更改冒烟证据的独立副本。订单故障命令按三笔订单分别触发死锁、成功提交后断开回执、发布进程退出、死信记录失败、重投、旧代票据、消费提交后退出和接管。预期客户端可报告 EOF。Redis 恢复命令在结果首次写入后退出子进程，核查重试和第二消费组的未确认票据。

验证清理权限时，使用另一对新建依赖，先核对实例。命令只在显式开启时创建临时的单流用户。撤销 XDEL 权限时必须保持票据待确认。另在接收后撤销 DELCONSUMER，已确认的票据应已清除，消费者应保留，退出错误必须同时保留取消和清理失败。检查三次，任一非预期结果立即中止。

~~~bash
./dependencies.sh start "$work/acl"
for i in 1 2 3; do
  SOAK_DIR="$work/acl" SOAK_RUN="acl$i" SOAK_TASK_ACL=1 \
    go test -race -count=1 -run '^TestStreamCleanupPermission$' -v ./tasks
done
./dependencies.sh stop "$work/acl"
~~~

## 负载和判定

- `workload.py` 提供按秒的开环计划。阶梯每档 15 秒，HTTP 两组各 5、10、15、20 次/秒，订单和任务各 1、1、1、2 次/秒。预演持续 1800 秒，HTTP 两组各 10 次/秒，订单和任务各 1 次/秒。每 300 秒最后 30 秒升至 16、16、2、2。故障探针每 150 秒一次，首次在第 60 秒，四类各三轮。探针独占故障组的 4 秒窗口，其他链继续。
- 外部负载进程的在途上限为 32 件。提前 250 毫秒分配，每个时隙由最多四个 CPU 分别等待唤醒。只有一个线程能取得该时隙，发送出错也不重新分派。起发迟到上限 100 毫秒。每 100 个 HTTP 请求预期一个 422，其余常规响应全部要求 200 和原 ID。RPC 最多两次尝试，总限时 200 毫秒，冷却 250 毫秒。依据 HTTP 终止事件和对端独立日志核对实收和重试。
- 从计划起发到读完按最近秩计算 p95 和 p99，HTTP 为 100/250 毫秒，订单 150/300 毫秒，任务 200/500 毫秒。运行中核对每组 100 件批次、尾批及完整阶梯档位。每次轮询按入队顺序检查，跳过尚未完成的请求。同次已完成的请求按入队顺序结算。离线按 `requests.csv` 原始行序分角色复算百件批次和尾批，另按计划小时、阶段和链路重算。不得按 ID 或响应时间重新排序后分批。
- 恢复时间上限 2 秒，停止施压后 5 秒内排空。故障注入包含真实 HTTP 503、超时、空池、在途请求摘流及下游重启。错误告警只统计本夹具的 HF 终止事件。
- 每秒采集进程、Go、数据库、任务及磁盘指标。样本最大间隔 1.75 秒。监控实施的阈值见 `monitor.py`，包括剩余空间 5 GiB、工作内存 12 GiB、单个应用 RSS 256 MiB、goroutine 256 和 FD 1024。稳定进程前后静置增量上限为 32 MiB、12 和 16。
- 每 10 秒以独立连接核对已发订单，保留最近 5 件的异步处理余量。排空后核查全部订单、账本、通知、Outbox、处理尝试、票据、待确认集合及任务实际字段。任务端使用独占入口的空保留配置，成功和结果默认期限分别为 24 和 48 小时。测试不会提前清除结果。预演仅检查完整记录存续期。

## 起发与停止

协议 4 的 `build.sh` 将 `launch.c` 构建为 `launch.so`。请使用本次构建的独立绝对路径，核验编译器、编译选项与四个制品的摘要。缺少动态库、时间上限或时间戳结构不匹配时停止。不要加载外部提供的动态库。运行目录和工具目录须只允许本次普通用户写入。

常规请求仍由 Python 按计划提前 250 毫秒分配。线程通过 ctypes 释放解释器锁，在同一进程中等待绝对单调时刻。每个时隙只有一次原子获权，获权后才向原回环端口连接并写入一次相同的无正文 HTTP/1.1 GET。连接错误、短写或越线都触发停压，不重连或转派。Python 接管已连接的描述符读取响应，等待解释器锁的时间仍计入端到端延迟。故障探针和逐笔核验路径继续由 Python 执行。

原生路径在连接前和写入前检查进程内停止标志与当前运行目录的 `STOP`，写入完成后重新核对 100 毫秒上限。已经通过写前检查的请求可能仍在途，必须继续核实实际效果。机外监视触发停压时应由受托管联动直接在本轮目录写入 `STOP`。仅向 Python 发送信号时，处理可能因调度或解释器锁推迟。

## 失败取证

协议 3 和 4 在进入 HTTP 调用和连接后首次写入前均按单调时钟纳秒值检查 100 毫秒上限。请求表的迟到列使用写完时刻计算保守上界，无法代表内核实际发包时刻。写完时间越线时无法证明及时起发，按失败处理，保留已写入状态。排空的 5 秒从计划结束时刻算起，包含等待在途客户端和校验的时间。采样行的时间对应本轮采集开始，单个服务读数以该服务的 `scrape_start_ns` 和 `scrape_end_ns` 为界。

负载失败先触发停止信号，再保存 `first-error.json`。线程退出后，`last-slots.json` 保留最近 96 个时隙及首错和未结算时隙的排队、各计时线程进入和唤醒、取得发送权、连接、写前检查、写完、收到头和读完时间。协议 4 的 `python_return_ns` 表示原生调用返回后在 Python 再次读钟的时刻。除 `utc_ns` 外均使用同机单调时钟。发送状态依次为 `unsent`、`unknown`、`written`、`reply`。写入结果不明时须用下游记录和独立对账判断实际效果。进程被强杀或写盘失败时可能缺失现场。

按组别、合成 ID 和 16 位尝试跨度 ID 配对 `stderr.log` 中的 H、P 行。起点使用 Unix 纳秒，偏移量使用单调时钟微秒，缺失的偏移记为 -1。P 行的处理结束时刻在响应刷出前。H 行在 RPC 决策结束后打印，异步回调可能尚未发生。不能以日志行的先后推断跨进程因果。

~~~text
H role id span attempt start_ns remaining_us conn_us reused wrote_us write_failed first_byte_us headers_us HTTP_status terminal_us stage outcome context
P role id span start_ns dispatch_us deadline_ms quote_in_us quote_out_us handler_end_us span_result ctx
~~~

H 记录取得连接、写请求、首字节、响应头和传输或读体终点。P 记录对端 HTTP 入口、服务端跨度起点、传播的 Unix 毫秒截止时间、业务入口和出口。若仅看到 504，先查对应尝试是否收齐响应头、下游是否进入业务，再对照调度和资源读数。存储预算须包含每次尝试的两端日志，按新主机预演时的实际增长率外推。

## 长时间观测

在满足连续运行、独立机外监控、持久存储、候选版本及预算登记条件以后，才可在受托管的进程组中执行下列命令。锁定工具、应用和依赖版本，按数据增长留足空间。单独监督负载进程、采样进程、`heartbeat.json`、磁盘及日志写入。同步原始文件和校验值到经授权的持久位置，按小时保存只读快照。不要截断运行中的文件。

~~~bash
SOAK_RUN=long1 python3 -B run.py long "$work/bin" "$work/long1" --duration 352800
python3 -B verify.py "$work/long1" > "$work/long1.json"
~~~

长时间模式默认观察 98 小时，每 6 小时最后 10 分钟为峰值，四类 HTTP 故障在前 96 小时按 8 小时间隔轮转三次。另行按登记的时间线逐个运行数据库和队列故障命令并核对独立日志。长时间模式不会自动发布进度或批准版本。TTL 观察从真实写入时间跟踪两个 ID 的同值及异值重用，等待两轮结果自然消失后再次写入。必要时继续等待，超过 15 秒的 TTL 观测缺口会失败。

在 UTC 同步、只读挂载实时输出目录的另一台机器上，首次看到 `heartbeat.json` 即运行 `python3 -B watch.py /mnt/readonly/long1 long1`。监视器每 200 毫秒轮询，要求文件原子可见，心跳年龄小于 2 秒，时钟超前不超过 0.5 秒。缺序、迟发、全局请求进度落后 5 秒或停止标志都会报错。结束阶段最多允许 75 秒写完退出记录。由独立托管服务对异常退出、读挂载阻塞或监视器自身失联告警并触发停压。监视器只读，晚接入仅检查请求文件尾部和后续记录。退出码 0 仅表示收尾标志正常。

恢复会话先执行 `python3 -B status.py "$work/long1"` 核对存活、启动标识及心跳，再复核已采集的负载与业务数据。停止可在运行目录创建 `STOP`。有缺口的轮次须单独保留，禁止拼接。结束后核实 `exit.json` 和端口，再执行 `./dependencies.sh stop "$SOAK_DIR"`。本工具未提供机外托管、制品归档服务或正式准入自动审批。
