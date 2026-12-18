# CommerceMart · 电商交易与退款离线数仓

如果 5 月支付的订单在 6 月退了两次款，其中一条退款消息又发了一次，月报应该怎么变？

这个本地 PySpark 项目用同一份交易数据回答两个问题。5 月有多少笔支付订单后来退款，6 月实际退了多少钱。直接打开 [离线核对报告](reports/index.html)，可查看补录前后的数据、两家店的月报和 20 条 Spark SQL 的结果。

## 跑通第一笔对账

使用 Python 3.12、JDK 17、PySpark 4.0.1。以下命令在解压后的 CommerceMart 目录执行。macOS 如果默认 Java 版本不同，先用 `export JAVA_HOME="$(/usr/libexec/java_home -v 17)"` 选择已安装的 JDK 17。另一种做法是直接把 JAVA_HOME 设为本机 JDK 17 的 Contents/Home 目录。

```bash
uv venv --python 3.12
uv pip install -r requirements.txt
.venv/bin/python run.py --check
```

也可以用 `python3.12 -m venv .venv` 和 `.venv/bin/python -m pip install -r requirements.txt` 完成安装。首次安装需要下载 PySpark，运行时使用本地 CSV 和内嵌的 Spark SQL 引擎。

看到 `20/20 queries matched` 后，打开 `warehouse/CURRENT` 指向的目录。每次运行会创建新目录，包含 Parquet 表、统计清单 `manifest.json` 和开启对账后生成的 `checks.json`。脚本在质量校验和可选的逐题核对通过后切换 CURRENT。运行多个批次时使用同一个输出目录并按顺序执行。

| 想验证的内容 | 命令 |
| --- | --- |
| 同一输入重跑，查看 dws_recomputed 是否为空 | `.venv/bin/python run.py --incremental --check` |
| 重演重复退款、跨月补录、删除、超额退款拦截 | `.venv/bin/python verify.py --reports reports-small` |
| 全部测试和 2,000 倍数据量验证，重新生成 reports/index.html | `.venv/bin/python verify.py --copies 2000` |
| 将扩增样本留在本地供探索 | `.venv/bin/python run.py --copies 2000 --out warehouse-large` |
| 仅重新渲染已有报告 | `.venv/bin/python report.py` |

## 先看一笔订单

打开 [verify.py](verify.py)。店铺 1 的订单 2 有一条 24.50 元的已支付明细，明细编号为 3。测试使用独立临时目录，依次补入 3.25 元退款、同一退款的重复记录和 2.00 元的另一笔退款。

1. 在 [去重模块](src/transformations/bronze.py) 中按店铺、明细和外部退款单号分组，按入库 ID 倒序选一行。3 条流水对应 2 笔成功退款。
2. 在 [月度汇总](sql/dws_month.sql) 中，先取得发生过退款的明细集合，再关联支付表。同一条 24.50 元明细只进入销售额一次。按支付月去重统计订单，5 月有过退款的支付订单从 8 笔变为 9 笔。
3. 按退款成功月累加金额，6 月退款额从 662.26 元变为 667.51 元。月度净销售额减少 5.25 元。
4. 继续模拟重复执行、撤回补录和 25 元超额退款。核对重跑结果、删除后的恢复情况，以及拒绝异常批次时 CURRENT 是否保持原值。

## 从原始表到经营月报

| 层次 | 表和粒度 | 关键逻辑 |
| --- | --- | --- |
| ODS | shops、products、orders、order_items、refunds 五张源表 | 指定字段类型读取 CSV，校验空值、主键、跨表关联和金额 |
| DWD | [dwd_pay](sql/dwd_pay.sql) 每条已支付明细一行，[dwd_refund](sql/dwd_refund.sql) 每条明细的每笔成功退款一行 | 只保留分析截止时间前的记录。退款同时保留支付月和退款月 |
| DWS | [dws_month](sql/dws_month.sql) 每个店铺、月份、品类一行，另计店铺小计 | GROUPING SETS 在两个粒度分别去重计数。店铺总计用 NULL 品类表示，补齐无销售品类 |
| ADS | [ads_kpi](sql/ads_kpi.sql) 月报和 [ads_product](sql/ads_product.sql) 商品销售排名 | 用 LAG 计算月环比，用 ROW_NUMBER 确定排名。分母为零时，客单价和退款率返回 NULL |

分析窗口为 2026 年 5 月 1 日至 11 月 13 日，时区为 Asia/Shanghai。日期上界采用 11 月 14 日零点开区间。离线页面只展示 5 至 10 月的完整自然月。金额按 MySQL 的 DECIMAL(12,2) 处理，例如 25.875 元入库时舍入为 25.88 元。

[作业入口](src/warehouse.py) 每次全量读取 ODS 并构建 DWD。增量模式下用双向 EXCEPT ALL 比较两次明细快照，找出新增、删除或修改记录涉及的月份。DWS 只重新聚合这些月份，复用其他月份的结果并写入新版本。维度文件变化时重算全部月份。ADS 全量刷新，让月环比同时反映上月修订。

## 查看证据

- [逐题核对](reports/checks.json) 对比 [Spark 查询](src/validate.py) 和 CommerceInsight 留存的 MySQL 标准结果。逐行核对字段和值，排名题额外检查顺序。例题 Q01、Q05、Q11 可以串起来看，杭州旗舰店 10 月销售额 8,441.50 元，减去当月退款 598.26 元，净销售额为 7,843.24 元。
- [验证记录](reports/verification.json) 里的 baseline、late、full、repeat 和 reverted 分别对应原始数据、增量补录、全量对照、重复运行和删除补录后的结果。scaled 记录扩增验证。每份交易复制后分配独立编号，保留相同的商品、店铺和交易分布。
- [原始月报](reports/sample_kpi.json) 包含两家店、四个品类和店铺总计。跨品类订单可同时计入两个品类，店铺订单数须独立去重。
- [数据转换脚本](prepare_data.py) 可从 CommerceInsight 项目目录重新提取样本和预期结果，例如 `.venv/bin/python prepare_data.py ../CommerceInsight/commerce data-copy`。

## 开源来源与改动

- [igorzaichka/pyspark-template](https://github.com/igorzaichka/pyspark-template/tree/8d38fd923708827d71a759998cdca7ca69265c1e) 发布于 2026-11-29，使用 [MIT License](licenses/pyspark-template-MIT.txt)。保留原项目的 CSV 读取、列名规范化和窗口去重代码，改写 SparkSession 工厂以支持本地 Parquet。当前实现无需 Databricks 或云账户。
- [Yuuze2/CommerceInsight](https://github.com/Yuuze2/CommerceInsight/tree/8c9103090ca832fa037c82c0f5e2484b9bc26072/commerce) 使用 [Apache License 2.0](licenses/CommerceInsight-Apache-2.0.txt)。data 下的 CSV 是对 database/02-seed.sql 模拟记录的格式转换，expected.json 从 evaluation/final-results.json 提取题号、题目和预期值。
- 本次借助 Codex 增加电商分层模型、双时间口径、按月重算、数据质量校验、回归场景和离线核对报告。
