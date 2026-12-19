# hot-crawler

把采集作业写进一个 JSON 文件，让 OpenCLI 去跑，结果落成一个本地 Parquet 行库。

热榜、公告、股东、日线、资金流、北向、滚动新闻——每个作业是一条 OpenCLI 命令加一张字段映射表。改完 `crawlers.json` 就能换站点、加关键词或改字段，不用改代码。

OpenCLI 自带站点适配器、登录处理和反爬处理，所以这个包不需要知道任何站点怎么工作。东方财富快讯的 `code` 和新浪快讯的 `url` 上游 2.0.2 本来就有，不需要额外安装任何适配器。

## 安装

需要 Python 3.13+、`pyarrow`，以及 Node 侧的 OpenCLI：

```powershell
npm install -g @jackwener/opencli
```

从源码安装这个包：

```powershell
uv pip install -e .
```

要跑开发检查（测试、边界扫描、示例、基准）还需要开发依赖：

```powershell
uv sync --extra dev
```

## 五分钟跑通

```powershell
hot-crawler list                    # 看有哪些作业
hot-crawler run eastmoney-kuaixun   # 跑一个
hot-crawler run-all --market china  # 跑一类
hot-crawler boards                  # 看库里有什么
hot-crawler rows --board cn-eastmoney-kuaixun
```

默认输出是可读的表格；加 `--json` 得到机器可读的 JSON。

OpenCLI 不在 `PATH` 上时，用 `--opencli` 指定它：

```powershell
hot-crawler --opencli C:\tools\opencli.cmd run eastmoney-kuaixun
```

想看完整的「加一个自己的站点」流程，`examples/add_a_job.py` 会现场写一份配置、跑起来、把行读回来——不需要联网，也不需要装 OpenCLI。

## 作业定义

一个作业就是一个 JSON 对象：

```json
{
  "id": "eastmoney-kuaixun",
  "argv": ["eastmoney", "kuaixun", "--column", "102", "--limit", "50"],
  "board": "cn-eastmoney-kuaixun",
  "fields": {
    "title": "title",
    "text": "summary",
    "date": "time",
    "uid": "code"
  },
  "key": "title",
  "date": "source",
  "market": "china"
}
```

| 字段 | 作用 |
|---|---|
| `id` | 作业名，`hot-crawler run <id>` 用它 |
| `argv` | OpenCLI 命令。`{keyword}`、`{today}`、`{today8}`、`{last_trading_day}` 会被替换 |
| `board` | 落盘板名。同一板共用一个 Parquet 文件 |
| `fields` | 上游字段到本仓字段的映射，值是点分路径 |
| `records` | 上游列表在载荷里的路径，默认 `data` |
| `key` | 文档身份。字符串或字符串数组；数组时按日期加各部分组成联合键 |
| `date` | `now` 用采样时间，`source` 用上游时间 |
| `kind` | `market` 日行情、`post` 帖子、`snapshot` 默认 |
| `market` | `china`、`global`、`unscoped`，用于分组筛选 |
| `keywords` | 关键词列表。给了就把作业拆成多个关键词分别跑 |
| `date_in_url` | 上游没给日期时，从 URL 里的 `YYYY-MM-DD` 取 |
| `timeout` | 单次 OpenCLI 调用超时秒数，默认 180 |

配置写错时立刻报错：未知 `kind`、未知 `market`、缺字段、空 `argv` 都在加载时被拒绝，不会带着坏配置跑到一半。

完整字段表、可用的 `fields` 键和每种作业类型的落盘规则见 [`docs/behavior.md`](docs/behavior.md)。

## 行库

每板一个 `data/hot/<board>/rows.parquet`。同一文档只有一份，重跑会合并更新。写入在板级跨进程锁里进行：持锁读旧文件、合并、原子替换。发布失败时旧文件不变。

字段规则：

- `market` 作业必须映射到源日期和收盘价，收盘价须为有限正数；坏行不落盘。同日更正可以更新价格并保留已知成交量，初次未知的量留 `null`，显式零会更新旧值。
- `post` 作业只有映射到有效来源日期才写 `source_at`；刷新时上游缺失的来源时间和互动计数保留旧值。
- `snapshot` 是新闻、公告、股东、资金流、榜单这类，一次采样就是一次快照。

## 数据集板

两个公开 HTTP 数据源直接落板，不经 OpenCLI：

```powershell
$env:OPENROUTER_API_KEY = "<your key>"
hot-crawler fetch-tokens --days 30   # OpenRouter 每日 top50+other，按厂商聚合 token 量
hot-crawler fetch-prices             # LLM 价格历史全量快照 (CC BY 4.0)
hot-crawler boards
```

`fetch-tokens` 需要 key 在环境变量里，缺失时报错退出、不写板。口径与限制见 `docs/behavior.md` 的“公开数据集板”一节。

## 并发

```powershell
hot-crawler run-all --seats 4 --keyword-workers 8 --job-workers 2
```

`--seats` 是同时进行的 OpenCLI 调用上限（守护进程和目标站点都吃这个限制），`--keyword-workers` 是单个作业内并发跑的关键词数，`--job-workers` 是并发跑的作业数。三个值都是显式参数，不是藏在模块里的全局状态。

## 性能

映射和落盘是毫秒级的，墙钟几乎全在等 OpenCLI 回答。实测（`bench/bench_live.py`，27 次真实调用）：

| 阶段 | 中位数 |
|---|---|
| opencli 调用（网络） | 625.9ms |
| 映射成行（本地） | 0.6ms |

网络占 99.9%，本地占 0.1%。把本地映射快 100 倍只省 0.2ms。有效的杠杆是同时在飞的调用数：

```powershell
hot-crawler run-all --seats 8 --keyword-workers 8 --job-workers 8
```

`--seats` 是 OpenCLI 调用的并发上限。`bench/bench_seats.py` 在真实公开端点上测量不同席位数的墙钟，`bench/bench_crawler.py` 测量纯本地的映射与落盘。

`bench/bench_crawler.py` 回放录好的载荷，里面没有网络等待，所以关键词并发在那个脚本里只会更慢（约 0.84x）。线程开销要靠真实等待才能被抵消——所以别拿回放数字判断并发有没有用，去看 `bench/bench_seats.py`。

实测（11 个公开作业，每档跑 2 次取中位数，两次独立测量）：

| 席位 | 墙钟 | 相对 1 席位 |
|---|---|---|
| 1 | 41.33s / 36.27s | 1.00x |
| 2 | 22.64s / 18.15s | 1.83x / 2.00x |
| 4 | 11.64s / 9.84s | 3.55x / 3.69x |
| 8 | 6.34s / 5.72s | 6.52x / 6.34x |

倍数小于席位数，因为上游站点和 OpenCLI 守护进程都有各自的延迟上限。想更快就加席位，但别把目标站点的压力也一起放大。

## 只读看板

```powershell
hot-crawler dashboard --port 8787
```

浏览器打开 `http://127.0.0.1:8787`。看板只读：它列出作业、板汇总和最近记录，但**不会触发任何抓取**。POST 一律返回 405。它只监听回环地址，不需要登录。

## 边界

- 只包含公开端点的作业。需要登录态的站点不在这份配置里，也不应由本包驱动。
- `{last_trading_day}` 需要交易日历。没有配置日历时使用该占位符的作业会直接失败，不会猜一个日期。
- 上游决定它们的内容能不能被抓取、存储和转发。开源许可不替你决定这件事。

## 开发

一条命令跑完全部检查：

```powershell
python tools/verify.py
```

它依次跑离线测试、公开边界扫描、加作业示例和基准。单独跑也可以：

```powershell
python -m pytest tests -q
python tools/check_public_boundary.py
python examples/add_a_job.py
python bench/bench_crawler.py
```

测试不联网，也不需要装 OpenCLI：传输层在测试里被替换掉，`src` 加进 `PYTHONPATH` 就能跑，不必先安装这个包。

边界扫描查两类东西。一类是形态规则，写死在 `tools/check_public_boundary.py` 里：私网地址、本机绝对路径、凭证赋值、会话驱动标志。另一类是具体值——私有主机、私有仓库名、操作者账号——放在本机的 `boundary-values.local.json`，那个文件不进公开仓；没有它时扫描器会说明哪些规则没加载。`tests/test_public_boundary.py` 对每条规则植入一个已知字符串，确认扫描器确实会拒绝，证明这个门禁不是永远绿灯。

`.github/workflows/tests.yml` 跑同一套检查。

## 许可

Apache-2.0，见 `LICENSE` 和 `NOTICE`。

## 平台

Windows 和 Linux 都跑过：板级跨进程锁在 Windows 上走 `msvcrt`，在 Linux 上走 `fcntl`，两条路径都有跨进程排他性测试。CI 在两个平台上跑同一套检查。

OpenCLI 本身是 Node 包，两个平台都需要单独安装。
