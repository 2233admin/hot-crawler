# 行为契约

这份文件写明这个包对使用者承诺的行为。测试对着这些承诺写。

## 作业定义

配置在加载时解析成 `Job`。

| 字段 | 类型 | 默认 | 作用 |
|---|---|---|---|
| `id` | string | 必填 | 作业名，`hot-crawler run <id>` 用它 |
| `argv` | string[] | 必填 | OpenCLI 命令 |
| `board` | string | 必填 | 落盘板名。同一板共用一个 Parquet 文件 |
| `records` | string | `data` | 上游列表在载荷里的路径 |
| `fields` | object | `{}` | 上游字段到本仓字段的映射，值是点分路径 |
| `key` | string \| string[] | `title` | 文档身份。数组时按日期加各部分组成联合键 |
| `date` | `now` \| `source` | `now` | `now` 用采样时间，`source` 用上游时间 |
| `timeout` | int | `180` | 单次 OpenCLI 调用超时秒数 |
| `keywords` | string[] | `[]` | 关键词列表。给了就把作业拆成多个关键词分别跑 |
| `date_in_url` | bool | `false` | 上游没给日期时，从 URL 里的 `YYYY-MM-DD` 取 |
| `kind` | `market` \| `post` \| `snapshot` | `snapshot` | 作业类型，决定落盘规则 |
| `market` | `china` \| `global` \| `unscoped` | `unscoped` | 分组筛选用 |

`argv` 里的占位符会被替换：`{keyword}` 是当前关键词，`{today}` 是 `YYYY-MM-DD`，`{today8}` 是 `YYYYMMDD`，`{last_trading_day}` 是最近交易日。

`fields` 可用的键：`title`、`text`、`url`、`date`、`date_hint`、`uid`、`author`、`likes`、`comments`、`shares`、`plays`、`close`、`volume`、`amount`、`hold_num`、`ratio`、`change`。

以下情况直接报错，不带着坏配置往下跑：

- 未知 `kind`（只允许 `market`、`post`、`snapshot`）
- 未知 `market`（只允许 `china`、`global`、`unscoped`）
- 未知 `date` 策略（只允许 `now`、`source`）
- 缺 `id`、`argv` 或 `board`
- `argv` 为空或含非字符串
- `key` 既不是字符串也不是非空字符串数组
- `timeout` 不是正整数

配置文件不存在时作业列表为空，不报错。

## 作业类型

- `market` 表示日行情。作业必须映射到源日期与收盘价；收盘价须为有限正数。坏行不参加合并。键以板、关键词和交易日为范围；合法同日更正可以更新价格而保留已知成交量。初次未知量为 `null`，显式零会更新旧值。没有类型标记的旧零可能是历史缺失占位，不继承为有效零。
- `post` 表示帖子。只有映射到有效来源日期的记录才写 `source_at`。刷新时上游缺失的来源时间和互动计数保留旧值；上游显式给的零会覆盖旧值。
- `snapshot` 是默认类型，包括新闻、公告、股东、资金流、榜单和话题。即使有源日期也不计为社交发帖。

股东观测以证券、报告期、排名为键；龙虎榜以交易日、证券代码、入榜理由为键。两者缺可验证日期或键字段时拒收。遇到旧键，只替换同时符合旧哈希、证券范围和源日期的那一槽；龙虎榜还须匹配原理由。无法辨识的旧行保留。

## 运行结果

每个关键词有 `success`（有可用行）、`empty`（非行情作业确认返回空列表）或 `failed`。`errors` 列出失败；行情作业返回空列表报 `MissingMarketData`；坏 JSON、错误结构、上游报错和非空结果全坏也报失败。`rejected` 统计非空结果中被丢弃的记录。一条坏结果不阻断后续关键词。

`status` 由关键词结果推导，不会和逐关键词状态互相矛盾：

| status | 含义 |
|---|---|
| `failed` | 全部关键词失败 |
| `partial` | 有关键词完成，但也有失败或拒收 |
| `empty` | 全部成功但没有可用行 |
| `success` | 全部成功且有可用行 |

整个作业全失败时 CLI 退出 1；`run-all` 仅当没有作业或全部失败时退出 1。

## 文件和并发

板目录下的 `rows.lock` 是稳定的跨进程锁。写入者持锁读取旧文件、合并行并原子替换 `rows.parquet`；不得清理仍可能被写入者使用的锁文件。没有可用行时不写文件。写入或发布失败时旧文件不变，其他板不共用锁。

同一板的两个写入者串行，其他板互不等待。

## 状态

这个包没有模块级可变状态。并发上限、关键词扇出宽度、作业并发宽度和交易日历都是 `Runner` 的字段或构造参数。两个 `Runner` 实例互不影响。传输层的可执行文件路径在 `OpenCliRunner` 实例上，不是模块全局。

## 看板

看板只读。它列出作业、板汇总和最近记录，不触发抓取。`POST` 返回 405。它只监听 `127.0.0.1`。

## 公开数据集板

两个板不经 OpenCLI，由 `datasets.py` 直接发 HTTP 请求，写进同一个 store，同样按行 `code` 合并：

- `hot-crawler fetch-tokens [--days N | --start YYYY-MM-DD --end YYYY-MM-DD]` 抓 OpenRouter `rankings-daily`：每日按 token 量排前 50 的模型加一行 `other`，本工具按厂商（`model_permaslug` 第一段）聚合为一行/厂商/日，量为 `prompt_tokens + completion_tokens`。接口需要环境变量 `OPENROUTER_API_KEY`（任意有效 key）；缺失时命令以退出码 2 报错，不写板。跨厂商 tokenizer 不同，token 量不可直接比；`other` 是尾部全部模型的合计，只给量级。
- `hot-crawler fetch-prices` 下载 Hugging Face `modelpricewatch/llm-token-price-history` 的 `price_history.csv` 全量每日快照（无需 key），落 `llm-prices` 板：每行一个模型一天的输入/输出/缓存价（美元/百万 token）与上下文长度。数据集为 CC BY 4.0，每行 `source` 列带归属串；相邻快照差分即降价/涨价事件。

这两块的新列（`total_tokens`、`input_price`、`output_price`、`cached_price`、`context_window`）只追加在 `schema.py` 末尾，OpenCLI 作业的行在新列为 `null`，旧 Parquet 文件读出同样为 `null`。

## 离线复验

`python -m pytest tests -q`。测试替换外部传输，实际执行 CLI、环回 HTTP、两个独立进程和临时 Parquet，不联网也不需要装 OpenCLI。

边界扫描 `python tools/check_public_boundary.py` 检查整棵树里的私有主机、绝对路径、凭证和会话作业标志。`tests/test_public_boundary.py` 对每条规则植入一个已知字符串，确认扫描器确实会拒绝，证明这个门禁不是永远绿灯。
