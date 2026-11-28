# data-qd-239 · SQLite 封存分片查询剪枝与热区压整

`Shards(directory).seal(rows)` 接收一次性 `(整数键, 文本)` 行流，写独立 SQLite
分片，并从已写数据计算精确最小、最大键；失败或空批不发布分片。
`read(start, stop)` 用封存元数据跳过不相交的文件，在相交文件里运行真实 SQL
做精确半开区间过滤；返回结果和实际打开的分片名。结果按分片发布顺序、分片内
按插入顺序。相交分片打不开时明确报数据库错误，不把损坏伪装为空结果。

`compact(start, stop, sources, *, min_retired, move_limit)` 把所选活动分片在一个
非空半开区间里的全部活动记录合并进一个新的热包文件；需要退役的、带区间外冷尾
的来源，其整条冷尾可全部搬进一个共享冷包。写入行数（热包加冷包）不超过
`move_limit`，退役来源数不少于 `min_retired`；无可行分配时抛
`CompactionBudgetError`，不改动路由、原件或目录。成功返回 `hot`、`cold`
（可为 `None`）、按 `sources` 顺序的 `retired` 与 `rows_written`。已迁出的旧行
不再从原文件读出，后续压整也不会让其复活；原件永不自动改写或删除，退役文件可
立即由维护方移走。热包/冷包各带 `records(key, value)` 供核对。压整只搬运当时仍
在线的记录，已淘汰的行不会进入新的在线分片。

## 按票准备、按受理顺序发布

慢批次可以先受理、先分块写好私有 SQLite，但可见性仍按 `begin_ingest` 的受理
顺序提交：

- `ticket = store.begin_ingest(max_rows)`：`max_rows` 必须是 `1..100_000` 的
  精确整数（布尔值拒绝），限制该票所有成功分块的合计行数。参数非法，或同一实例
  已有 8 张未发布/未放弃的票时抛 `ValueError`，且不占用受理队列。
- `ticket.append(rows)`：沿用 `seal` 的口径，即键为有符号 64 位整数、值为
  `str`。行流逐行消费，不预读成 list；空块合法。每个分块是一个原子事务：迭代、
  校验或 SQLite 写入失败时，该块已写入的行全部回滚，之前成功的块保留，之后可
  补交同一分块。记录/参数/行数问题抛 `ValueError`；上游迭代异常和
  `sqlite3.Error` 保持原异常类型。
- `ticket.finish()`：在准备阶段建好 `records(key, value)`、键索引并关闭写句柄，
  返回私有 `Path`。空票结束抛 `ValueError`，之后仍可追加或放弃；成功结束后不能
  再追加或重复结束。申请、追加、结束都不推进 `store.watermark`，也不进入读、导出、
  压整或淘汰路由。
- `ticket.publish()`：只对已 `finish()` 的票有效。若存在更早受理且仍未发布/未
  放弃的票，抛 `IngestOrderError`；该检查不访问数据文件。没有前序阻塞但票尚未
  准备好，或票已终结，抛 `ValueError`。
- `ticket.abort()`：放弃仍在追加或已准备好的票，关闭句柄、删除私有临时目录并释放
  队列位置。已发布或已放弃的票再调用任何终结/追加操作均抛 `ValueError`。

受理时会按 `max_rows` 为该票预留一段全局 `rowid`/发布序号，因此后受理的 B 即使先
写完，其行身份也不会插到 A 前面；未用满或放弃的预留序号形成允许的水位空洞。发布
成功时水位才变成该票最后一条实收行的序号，并把正式分片加入在线清单。

发布是短的目录项提交：实现用 `os.link(private, public)` 暴露已经完整构建并关闭的
数据库，不在发布调用里 `sqlite3.connect`、读数据页、重写或复制数据文件；正式库与
`finish()` 时的私有库逐字节一致。若公开文件创建抛出 `OSError`，路由和水位不变，
票仍处于 prepared 状态，排除故障后可用同一张票重试。成功发布或放弃后，原私有
`Path` 不再保证有效。

只要 `store` 中还有未解决票，旧的 `store.seal(rows)` 会在调用 `iter(rows)`/消费
输入前抛 `IngestOrderError`，不能从旁路插队；票全部发布或放弃后，`seal` 恢复原
行为。未发布票没有公开路径，因此发布前创建的导出仍以当时水位为快照，压整和淘汰也
看不到私有数据。

下面的真实调用结果展示阻塞水位、顺序发布，以及按 A 的真实水位淘汰前后的读取/导出
（完整可重跑场景见 `test_ingest.py`）：

```python
import sqlite3
import tempfile
from shards import IngestOrderError, Shards

def pairs(path):
    with sqlite3.connect(path) as db:
        return tuple(db.execute(
            "SELECT key, value FROM records ORDER BY rowid"
        ))

with tempfile.TemporaryDirectory() as tmp:
    store = Shards(tmp)
    store.seal([(12, "seed"), (7, "seed-cold")])
    wm0 = store.watermark            # 2

    a = store.begin_ingest(3)
    b = store.begin_ingest(3)
    a.append([(8, "A-cold")])
    b.append([(12, "dup"), (12, "dup"), (15, "B-cold")])
    b_private = b.finish()

    print(pairs(b_private))
    # ((12, 'dup'), (12, 'dup'), (15, 'B-cold'))
    print(store.watermark, store.read(10, 14).rows)
    # 2 ((12, 'seed'),)
    try:
        b.publish()
    except IngestOrderError:
        print("blocked by ticket A")  # blocked by ticket A

    def failed_a_chunk():
        yield (12, "A-ghost")         # 随整个分块回滚
        yield ("bad-key", "bad")

    try:
        a.append(failed_a_chunk())
    except ValueError:
        pass
    a.append([(12, "A-one"), (12, "A-two")])
    a.finish()
    part_a = a.publish()
    wm_a = store.watermark            # 5
    part_b = b.publish()
    wm_b = store.watermark            # 8

    print(wm0, wm_a, wm_b)            # 2 5 8
    print(store.read(10, 14).rows)
    # ((12, 'seed'), (12, 'A-one'), (12, 'A-two'),
    #  (12, 'dup'), (12, 'dup'))

    view = store.export(10, 14)
    print(view.next_page(1))          # ((12, 'seed'),)
    done = store.compact(
        10, 14, [part_a.name, part_b.name],
        min_retired=2, move_limit=6,
    )
    store.expire_through(wm_a, keep_files=1, save_rows=0)

    print(store.read(10, 14).rows)
    # ((12, 'dup'), (12, 'dup'))
    print(store.read(15, 16).rows)
    # ((15, 'B-cold'),)
    # 淘汰前打开的 view 仍按顺序交付：
    # A-one, A-two, dup, dup
```

放弃 A 后，B 的前序阻塞立即消失，不需要重传 B；若此时注入一次
`os.link`/公开文件创建 `OSError`，B 的私有文件、水位 0 和在线读均不变，取消故障
后重试只产生一个正式分片。新的 `seal` 会排在 B 之后；A 已预留但未使用的序号是合法
空洞。

## 水位、固定视图与滚动保留

`store.watermark` 初始为 0；每次成功的非空 `seal` 或票据 `publish` 后变为该批
最后一行的正整数发布序号。空批、失败封存/分块、`finish`、放弃、压整和淘汰都不推进
水位，序号严格递增（允许空洞，票据会按 `max_rows` 预留区间）。每条记录即使键值完全
相同也有各自的顺序身份。

`store.export(start, stop)` 在同一实例上返回可逐页交付的固定视图，区间口径与
`read` 一致。创建时只确定视图边界（当时水位与区间），不读取、复制或缓存任何
匹配数据；之后封存的行不会加入，已淘汰的历史也不会因新导出而复活。视图对象的
`next_page(limit)` 返回至多 `limit` 条 `(key, value)`（页大小 1–1024 的整数，
布尔等非法值抛 `ValueError`），除末页外填满，读完返回空元组；取页成功才推进
位置，所需数据不可读时保留数据库错误、不交付部分页，恢复后从同一行重试。每个
物理文件每页至多打开一次，每文件为合并暂存的候选行数受页大小约束，不会把整段
未读记录先载入内存。`close()` 幂等，关闭后再取页抛 `ValueError`。之后的物理压整
与逻辑淘汰都不改变已创建视图的应交付集合。

`store.expire_through(cutoff, *, keep_files, save_rows)` 单调推进在线保留边界。
`cutoff` 只能是 0 或本实例成功发布过的水位（不接受布尔值），不超过当前边界的调用
是空操作；两项额度都是非负整数且不接受布尔值。成功后，当前 `read`、以后创建的
导出和 `compact` 都不再看到序号不大于该边界的记录；仍有较新在线行的文件保留在
路由中，已无在线记录的文件退出开库与合法压整来源。淘汰不重写、不删除原件，也不
新建在线数据分片。

只有“本次刚从在线集合移除、且至少一个未关闭固定视图还未交付”的记录才占用保留
资源，同一顺序身份被多个视图需要时只计一次。本实现同时支持两种保留方式，可组合：

- **原文件保留（`keep_files`）**：在目录下的 `.hold/` 中为依赖的原件建立独立硬
  链接路径，指向同一 inode（可用设备号与 inode 号核实是同一文件实体，而非全文件
  复制）。按本次新过期记录实际依赖的不同原始文件计数，复用既有保留引用也计数。
- **按行另存（`save_rows`）**：把仍被需要的过期行写入目录下 `.replay/` 内的回放
  分片，按实际新存行数计数，不会顺带保存仍在线、已过期或没有导出需要的行；按行
  保留后不再依赖该行的旧原件。

保留资源只是旧导出的私有来源，普通查询、压整和新导出永不使用它。只要未读的过期
记录能被给定额度覆盖就必须淘汰，覆盖不了时抛 `ReplayCapacityError`，不会悄悄截断
导出；没有这类记录时即使两项额度都为零也允许淘汰。过期数据保留到最后一个需要它
的导出越过该行或关闭为止，不再被需要的副本会被及时清除（即使别的导出仍开着）。
成功返回 `retired`（本次下线的在线文件名元组）、`held`（为本次新过期记录保留的
原始文件名元组）和 `saved_rows`（实际另存行数）；空操作对应 `()`、`()`、0。维护
方可立即移走 `retired` 中的公开文件名；若该文件同时在 `held` 中，旧导出仍通过私有
保留路径读取，但不会再访问公开路径。准备保留资源失败时淘汰整体不生效，并清理本次
新产生的资源，排除故障后可用相同参数重试。

## 区间保护读与派生结果激活

`scan, guard = store.guarded_read(start, stop)` 在返回与同一时刻
`read(start, stop)` 完全相同的 `Scan` 的同时，注册一个属于本实例的区间保护对象。
键与半开区间口径、查询顺序、重复记录、所需文件读取失败时的异常都与 `read` 一致；
读取失败不留下保护对象。区间里当前没有行也会保护将来可能上线的匹配行；零宽区间
不与任何变更相交。同一实例最多 32 个尚未结束的保护对象，超限抛 `ValueError`。

保护对象只记录区间和有效性，不长期开着数据连接、不私存返回的行值、也不复制分片；
`commit` 的校验是纯内存操作，不打开 SQLite、不回读数据文件。

下游完成计算后调用 `guard.commit(activate)`，`activate` 是调用者提供的无参函数：

- 输入仍有效时，库调用它一次并返回其返回值；
- 输入失效时抛从 `shards` 导入的 `StaleRange`，绝不调用 `activate`。

校验与调用属于同一次同步操作；调用者不在回调里重入分片库。回调异常原样传出，
库不重试也不回滚调用者的动作。有效的提交尝试（成功、失效或回调失败）都会结束该
保护对象。`guard.close()` 可主动放弃且可重复调用；结束后再提交抛 `ValueError`。
`activate` 非可调用时抛 `ValueError`，不调用也不结束保护。

### 冲突时机：写者优先

实现选择“写者优先”：真实的在线变更成功后会使其区间相交的保护对象失效，旧计算
的 `commit` 随即抛 `StaleRange`。因此不需要向已存在的 `seal`/`publish` 调用抛
`GuardWriteConflict` 去拒绝写入；`GuardWriteConflict` 类型仍然导出，供下游区分
冲突语义。相交判定基于**实际在线键**：

- 某条键落在区间内的行成功公开（`seal`、`ticket.publish()`），或此前在线的匹配
  行被 `expire_through` 成功淘汰，都使相交的保护失效；
- 完全相同键值再次公开也算变化；即使之后行集合又变回原样，中间发生的变化已经
  记录，不能抹去；
- 只动区间外的行、单纯压整改动分片路由（文件名/包络变化）、准备未公开的批次，
  以及未提交的操作，都不算相交变更，不会让保护失效。

为不触碰 `publish` 的“短提交”契约（不打开 SQLite、不读数据页、不复制或重写备好
的库），票在 `append` 时把已接受行的精确键记在内存里，`publish` 成功后据此在
内存中失效相交保护。`seal` 同理基于实际写入键判定。`expire_through` 在真正提交
前只按保护区间读取将被淘汰的键，成功后失效覆盖这些键的保护；若淘汰空操作或失败，
保护不受影响。

| 调用 | 相交的保护 |
| --- | --- |
| 相交 `seal` / `publish` 成功 | 失效 |
| 区间外 `seal` / `publish` | 保留 |
| 相交 `expire_through` 成功 | 失效 |
| 淘汰空操作 / 参数非法 / 失败 | 保留 |
| `compact`（含搬动相交行） | 保留（输入键集合未变） |
| 准备或追加未公开的批次 | 保留 |

无保护时所有原调用照常工作，普通查询、导出、压整和恢复窗口的规则不变。

```python
scan, guard = store.guarded_read(10, 20)
index = build_index(scan.rows)           # 下游自行计算
try:
    guard.commit(lambda: publish_index(index))   # 输入有效才切版本
except StaleRange:
    ...                                  # 输入已变，丢弃这份派生结果
```


## 镜像订阅：把在线变更持续交付给区间索引器

`mirror = store.open_mirror(start, stop, *, max_pending)` 在一个**尚未发布过
记录、没有未解决入库票**的实例上打开镜像，键与半开区间口径同 `read`，允许零宽
区间（零宽区间永不相交任何变更）。`max_pending` 是 1–1,000,000 的精确整数
（拒绝布尔值）；同一实例至多一个活动镜像，不符合条件抛 `ValueError`，区间创建
后不变。下游从空索引开始，不补历史快照。

一次成功非空的 `seal` 或 `ticket.publish()`，为每条落在区间内且新上线的行产生
一条 `add`；一次真正推进边界的 `expire_through`，为每条本次离开在线集合且落在
区间内的行产生一条 `remove`。变更按提交先后交付，同次提交内按原逻辑行次序交付。
准备票、压整、物理接管/回切、淘汰空操作和任何失败操作都不产生变更。一条行即使
在下游下次取页前就被淘汰，也一定先收到它的 `add` 再收到它的 `remove`，且删除
复用上线时的同一 `row_id`——完全相同的两行身份也不同，不能用键、内容或文件
位置代替身份。

- `mirror.peek(limit)`：返回至多 `limit` 条**尚未确认**变更组成的元组，从最早
  未确认变更开始；不足一页返回现有变更，没有则返回空元组。页大小为 1–1024 的
  精确整数（拒绝布尔值），非法抛 `ValueError`。每条变更为
  `(seq, op, row_id, key, value)`：`seq` 从 1 起逐条连续递增；`op` 为
  `"add"`/`"remove"`；`row_id` 是稳定的原发布顺序身份（正整数，允许空洞）；
  `key` 是业务键；`value` 在新增时为原文本、删除时为 `None`。`peek` 不确认
  任何变更，重取未确认旧页前缀必须逐字节一致；一页所需载荷读不出来时直接报读取
  失败，不返回半页、不把未交付部分变成可确认。
- `mirror.ack(seq)`：累计确认到该序号（含）。传入当前确认位置（初始 0）是无
  副作用重试；更小位置、超过已成功交付给本镜像的最高序号、非整数和布尔值都抛
  `ValueError`。确认后才归还相应积压额度，并立即释放只服务已确认变更的镜像
  专属载荷。
- `mirror.close()`：幂等，表示下游放弃镜像，释放全部积压与仅为该镜像保留的
  数据；关闭后再取页或确认抛 `ValueError`。

### 积压与背压

`max_pending` 按**未确认变更条数**计算，已取页未确认也算；新增、删除和内容
相同的多条行分别计数。一次合法操作若本会产生变更、且现有积压加上这一整次新增
将超出额度，该操作抛从 `shards` 导入的 `MirrorBackpressure`：没有部分上线/
下线，不推进水位或淘汰边界，不留新公开文件或半次变更；不产生区间内变更的操作
不能仅因积压被拒绝。拒绝或失败后，原有读、已开导出、可取变更和可确认位置都保持
原状。原本非法或前票阻塞的调用不会被改报成镜像积压；淘汰仍须独立满足旧导出的
保留条件，两种额度都不足时允许先报任一种容量错误，但都不会部分生效。

合法的划区间压整不会被镜像挡住，也不产生任何变更；维护方可立即移走返回的退役
原件。原件退役（压整或淘汰）时若仍背着未确认新增，库会先把这些行复制到目录下
`.mirror/replay.sqlite` 这一镜像私有回放库，再切换路由，因此移走/删除原件后
排队的新增仍可交付；仍通过在线路径服务未确认新增的同一不可变文件不会为个别
已确认行重写。恢复窗口的接管/回切只改物理路径，镜像按同一不可变文件跟随，不
产生回放副本。票因积压被挡或公开文件创建失败时，已准备好的票、私有库和受理队次
都保留，排除故障后用同一票重试即可；`publish()` 仍是短目录项提交，不打开
SQLite、不读数据页、不复制载荷，公开库与 `finish()` 时逐字节相同。没有活动镜像
时所有调用沿用原行为。

镜像只在内存里保留有界的身份、路由和进度信息，绝不在两次调用之间用 Python
容器留存积压文本，取一页也不会把整段积压读进内存：`add` 的文本只在组装该页时
从对应不可变文件（或镜像私有回放库）按需流式读取，页对象释放后文本即不再被库
引用。

### 最小可运行示例

```python
from tempfile import TemporaryDirectory
from shards import Shards, MirrorBackpressure

with TemporaryDirectory() as tmp:
    store = Shards(tmp)
    mirror = store.open_mirror(10, 20, max_pending=4)
    store.seal([(12, "a"), (12, "a")])

    index = {}  # 下游索引：row_id -> (key, value)
    while True:
        page = mirror.peek(1024)          # 取页不确认
        if not page:
            break
        for seq, op, row_id, key, value in page:
            if op == "add":
                index[row_id] = (key, value)
            else:
                index.pop(row_id)         # 用上线时的同一身份删除
        mirror.ack(page[-1][0])           # 落地后再确认，归还额度

    # 积压满时，真正会加重积压的在线操作必须明确等待而不是丢变更：
    ticket = store.begin_ingest(3)
    ticket.append([(12, "b"), (12, "b"), (12, "b")])
    ticket.finish()
    try:
        ticket.publish()
    except MirrorBackpressure:
        pass                              # 先继续取页/确认，再用同一票重试
    # 区间外封存不占镜像额度，任何时候都成功：
    store.seal([(40, "outside")])
    mirror.close()
```

本实现是单进程、单所有者、本次运行内的内存订阅：**不提供跨进程或重启恢复**。
镜像的队列、确认位置和 `.mirror/` 回放材料只活在当前 `Shards` 实例的运行期，
进程退出后不重开、不重建；持久化的只有仓库原有的封存分片与保留资源。


## 单文件恢复窗口

`arm_recovery(names, recovery_dir, *, reserve_bytes)` 为 2–8 个不同的当前活动
分片或压整包建立一个显式、每实例至多一个的恢复窗口。`names` 与 `compact` 的来源名
口径相同，只接受主目录中的 plain basename。`recovery_dir` 必须是已存在的空目录，
且与主目录互不包含。启用时会分块流式复制每个成员并记录逻辑长度与 SHA-256 摘要，
不会把整个 64 MiB 文件读入 Python 内存，也不会切换路由。

本实现只支持一种直接服务方案，空间口径如下：

- **为一组文件启用**：`reserve_bytes` 至少等于全部受保护成员当前逻辑长度之和
  `sum(size_i)`。恢复目录中为每个成员保存一个独立的完整字节副本，文件名（basename）
  与原文件相同；复制期间的临时文件在同目录 `rename` 为正式副本，因此准备峰值也不
  超过该总和。摘要等身份信息只保存在实例内存中，不占用也不能充当恢复数据。
- **接管单个成员**：因为启用时的常驻副本已经是可直接以只读方式服务的 SQLite 文件，
  `takeover(name, *, scratch_bytes)` 所需的额外 `scratch_bytes` 为 **0**；零额度
  即可接管，接管后也不产生第二个服务文件。已计入 `reserve_bytes` 的副本不重复扣除。
- **是否依赖其余主文件**：接管校验和路径切换本身不读取目标主文件，也不依赖其他成员
  的主文件。接管后，普通区间读取仍按元数据剪枝；只有查询/导出实际相交的其他成员才会
  按当前路由打开。

`takeover` 成功返回恢复盘上当前服务文件的绝对 `Path`；该文件与启用时的目标长度、
SHA-256 完全一致，且是独立 inode/文件实体，不是原文件硬链接。一个窗口同时至多有一个
接管目标；已有接管时再次调用 `takeover`、未启用窗口调用接管/回切/解除，均抛
`ValueError`。字节额度必须是非负整数且不接受布尔值；额度不足抛
`RecoveryCapacityError`，恢复数据缺失、不可读、摘要不符或准备 I/O 失败抛
`RecoveryDataError`。

接管只把该逻辑分片的物理路径改到恢复副本，仍沿用原来的 live spans、过期水位和发布
顺序元数据，所以已迁走/已过期行不会复活，切换后新封存也不会进入旧导出快照。接管或
回切时会关闭已有导出的旧物理句柄；下一页从最后成功交付的顺序位置之后恢复：已交付页不
重放，失败页不推进位置、不交付半页，也不会跳过未交付行。接管后即使同名主文件重新出现，
在 `failback()` 成功前也不会自行切回；恢复副本消失时，相交的新读取和旧导出取页按普通
SQLite 数据文件错误失败，不回退主文件。

`failback()` 会流式校验维护方放回原路径的候选文件：长度和 SHA-256 必须与启用时身份
完全一致；同名、等长且能被 SQLite 打开并不足够。校验失败抛 `RecoveryDataError`，
路由继续使用接管副本。校验通过后才把在线路径切回原路径，不修改维护方放回的文件；本
方案没有额外 scratch 文件需要释放，窗口继续保留以便下次演练。`disarm_recovery()`
只允许在没有接管目标时调用，会清空恢复目录中本窗口产生的材料，但不触碰主目录。

窗口启用期间，任何来源包含受保护成员的 `compact`，以及任何会实际推进保留边界的
`expire_through`，都抛 `ValueError` 且无副作用；边界未变化的淘汰空操作、继续
`seal`、只涉及组外文件的压整和查询仍正常运行。未调用 `arm_recovery` 时，所有原有
行为不变。


Python 3.9+，标准库。需要支持同目录硬链接的本地文件系统；调用方提供可信、独占、
初始为空的目录，不得修改已封存分片或票据私有文件。仅支持单进程、单目录所有者和
本次运行内的清单/票队列；不要让第二个 `Shards` 实例同时充当同一目录的所有者，
不自动发现历史文件或票据、不重开清单、不做并发发布或掉电恢复。私有准备票不提供
物理接管；已发布分片仍适用上文的单文件恢复窗口。
键及查询端点为有符号 64 位整数；查询上界另允许最大键加一，以包含最大键。

```sh
python3 -m unittest -v
python3 demo.py
```

临时目录里的三个自制分片中，查询 `[12,14)` 只打开 `part-0001.sqlite`，
且只返回 `((12, 'match'),)`。
