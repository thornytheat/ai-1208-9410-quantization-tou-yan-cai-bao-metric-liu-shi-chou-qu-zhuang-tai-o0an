> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# filing_metric_stream

量化投研上市公司财报附注流式指标抽取状态机与币种单位一致校验服务（Python 3.11 纯标准库实现）。

## 核心能力

- **任意切分流式解析**：支持 1-byte、随机切分与整包输入等价解析，正确处理跨分片多字节 UTF-8 字符（`¥`、`€`、`万`、`亿`）与 UTF-8 BOM。
- **结构化财报标签与数值词法**：增量解析 `<table_row period="..." section="...">` 与 `<metric code="..." currency="CNY|USD|HKD" scale="unit|thousand|million|billion">`，支持会计负数括号 `(1,234.50)`、千分位逗号、转义属性与币种符号。
- **确定性精度换算与勾稽校验**：使用 `decimal.Decimal` 进行跨币种（`CNY`/`USD`/`HKD`）与量级（`unit`/`thousand`/`million`/`billion`）换算；对行内多指标进行整行缓冲与会计恒等式校验（如资产=负债+权益、收入-成本=毛利），对行外叙述指标支持即时输出。
- **版本化汇率与重述失效传播**：SQLite WAL 持久化汇率及会计校验规则版本，支持乐观锁修订号与幂等指标写入；当汇率或规则版本升级时，自动识别并隔离旧版本在途会话。
- **勾稽单与披露证据核验（reconciliation）**：以 `(filing_id, period, section)` 为严格证据作用域生成版本化勾稽单；跨章节/跨期的金额凑平一律不得作证，晚到的补充披露以原子批次推进 `sheet_version`，已核实结论照常可查、缺证结论显示 `待核`。并发查询在单个 SQLite 一致读快照内取单，单上结论与披露依据必属同一版；结论发布闸门同时要求勾稽通过（含正常舍入容差与负税额 `abs(TAX)` 约定）与同范围附注依据齐备。
- **异常隔离与同步恢复**：对嵌套超限、标签未闭合、币种量级不匹配、勾稽失衡与截断 EOF 进行分类隔离，并在下一个合法边界恢复后续解析。

## 模块架构

```text
src/filing_metric_stream/
├── report_feeder/    # 多财报会话入队、字节配额与背压跟踪
├── unicode_join/     # 增量 UTF-8/BOM 解码与字节/码点偏移跟踪
├── figure_lexer/     # 增量标签、转义属性与财务数值词法分析
├── metric_fsm/       # 财报章节、会计期间、行与嵌套指标状态机
├── fx_unit_guard/    # 即时输出/整行缓冲仲裁、Decimal 币种量级换算与勾稽校验
├── anomalous_rows/   # 异常隔离仓与流式边界重同步恢复
├── research_db/      # SQLite WAL 汇率规则版本、乐观锁与幂等指标存储
├── reconciliation/  # 版本化勾稽单、披露证据作用域核验、证据充分性发布闸门与并发一致快照
├── reconciliation_sheet/  # reconciliation 的模块路径别名（ReconciliationSheetBuilder 等）
├── evidence_ledger/  # reconciliation 的证据台账模块路径别名（EvidenceLedger 等）
├── slice_bench/      # 1-byte/随机切分/整包等价校验（含勾稽单摘要）、性能基准与畸形输入模糊测试
├── pipeline.py       # 端到端流式处理编排器
├── cli.py            # CLI 入口（demo / sheet / bench / fuzz / serve）
└── server.py         # 标准库 ThreadingHTTPServer REST API
```

## 快速开始

```bash
# 运行单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 端到端演示
PYTHONPATH=src python3 -m filing_metric_stream.cli demo

# 勾稽单：待核 -> 补充披露 -> 已核实（含跨范围拒证、舍入误差与负税额）
PYTHONPATH=src python3 -m filing_metric_stream.cli sheet

# 吞吐、P95 延迟与内存峰值基准测试
PYTHONPATH=src python3 -m filing_metric_stream.cli bench --items 1500

# 任意切分等价性与畸形财报流模糊测试
PYTHONPATH=src python3 -m filing_metric_stream.cli fuzz

# 启动 HTTP API 服务
PYTHONPATH=src python3 -m filing_metric_stream.cli serve --host 0.0.0.0 --port 8000
```

## HTTP 接口

- `GET /healthz`：服务健康检查与当前活跃汇率版本
- `GET /routes`：列出所有已注册路由
- `POST /api/v1/filings`：创建财报流式解析会话
- `POST /api/v1/filings/<id>/chunks`：追加流式分片（支持 `eof=true` 结束流）
- `GET /api/v1/filings/<id>/metrics`：查询已落库结构化指标与隔离异常记录（响应内嵌 `reconciliation_sheet` 勾稽单）
- `GET /api/v1/filings/<id>/reconciliation`（别名 `/sheet`、`/reconciliation-sheet`）：查询版本化勾稽单，`?version=N` 钉住历史快照；结论状态 `VERIFIED/已核实` 可发布，`PENDING/待核` 缺证
- `GET /api/v1/filings/<id>/evidence`：按版本列出已入库披露依据
- `POST /api/v1/filings/<id>/evidence`（别名 `/disclosures`、`/supplements`、`/reconciliation/evidence`）：提交晚到的补充披露，支持单条对象、对象数组或 `{"evidence": [...]}` 批次；每批原子推进一个 `sheet_version`
- `POST /api/v1/filings/<id>/supplement-chunks`：以分片字节流（`chunk`/`chunk_base64` + `eof`）追加补充披露标签
- `POST /api/v1/filings/<id>/reconciliation/publish`：发布指定版本勾稽单快照并记录摘要
- `POST /api/v1/fx-versions`：发布新汇率与量级规则版本（触发旧版本会话失效校验）

### 勾稽单证据规则

- 证据作用域严格为 `(filing_id, period, section)`；只有同范围且指向结论所需指标编码（`code`）或勾稽规则（`rule`）的披露才能成为依据。跨章节（如资产负债表 vs 利润表）或跨期（如 `2025Q3` vs `2025Q4`）的金额即使相等，也只进入 `cross_scope_evidence`（原因 `CROSS_SCOPE_NOT_EVIDENCE`），不能作证。
- 发布闸门：勾稽差异在「配置容差 + 各参与项末位半个最小刻度的本币舍入宽度」内即通过；`TAX`/`COST`/`CAPEX` 的会计负数按绝对值参与恒等式，负税额不挡合规报表。所有必需编码均有同范围依据（或存在规则级依据）时结论才为 `VERIFIED/已核实`，否则为 `PENDING/待核` 并列出 `missing_codes`。
- 并发一致性：证据批次在单个 SQLite 事务内写入并分配单调 `sheet_version`；勾稽单读取在单个只读快照事务内完成，响应顶层、每条结论均盖同一 `sheet_version`，每条依据携带其入库版本 `evidence_version`，并发补证与查询不会出现结论与依据跨版拼合。

## 容器运行

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18309/healthz
```
