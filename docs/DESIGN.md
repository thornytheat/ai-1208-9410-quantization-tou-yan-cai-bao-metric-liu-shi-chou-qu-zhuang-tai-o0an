# 系统架构设计 (DESIGN)

## 1. 数据流与分层依赖

`filing_metric_stream` 采用严格的单向有向无环图（DAG）模块组织，确保各子包边界清晰、可独立测试且无循环引用：

```text
Layer 0 (基础能力层):
  report_feeder     unicode_join     research_db

Layer 1 (词法与异常隔离层):
  figure_lexer  ──▶ unicode_join.contracts
  anomalous_rows ─▶ research_db.contracts

Layer 2 (财报状态机层):
  metric_fsm    ──▶ figure_lexer.contracts, research_db.contracts

Layer 3 (换算与勾稽校验层):
  fx_unit_guard ──▶ metric_fsm.contracts, research_db.contracts, anomalous_rows.contracts

Layer 4 (验证与基准层):
  slice_bench   ──▶ unicode_join, figure_lexer, metric_fsm,
                    fx_unit_guard, anomalous_rows, research_db

Orchestration & Transport:
  pipeline.py / cli.py / server.py
```

## 2. 跨分片状态机一致性

为保证网络分包或流式模型输出在任意字节边界切分后产生完全一致的结果，系统在三个层次维持显式增量状态：

1. **字节到字符层 (`unicode_join`)**：维护未完成多字节 UTF-8 尾字节缓冲区及 BOM 检测标志，严格区分累计字节偏移（`byte_offset`）与字符码点偏移（`codepoint_offset`）。
2. **字符到词元层 (`figure_lexer`)**：使用显式词法状态（`TEXT`, `TAG_OPEN`, `ATTR_NAME`, `ATTR_EQ`, `ATTR_VAL_QUOTED`, `ATTR_VAL_UNQUOTED`, `TAG_CLOSE`），处理跨分片标签名、转义引号、千分位数值与会计负数括号。
3. **词元到语义事件层 (`metric_fsm`)**：维护标签栈、深度计数、当前表格行上下文与绑定汇率版本号，遇到未闭合标签或超深嵌套时触发错误事件并等待重同步锚点。

## 3. 即时输出与整行缓冲仲裁

`fx_unit_guard` 区分两类财务指标的提交时机：

- **独立叙述指标**：位于 `<table_row>` 之外的 `<metric>`，在标签闭合且币种/量级换算完成后即可立即提交，降低端到端延迟。
- **表格行内指标**：位于 `<table_row>` 内部的 `<metric>`，先在行缓冲区暂存，待 `</table_row>` 闭合时统一执行：
  - 行级报表币种与指标币种兼容性核对；
  - `Decimal` 精确换算到基准币种（默认 `CNY`）；
  - 会计勾稽恒等式检验（如资产负债表 `ASSETS = LIABILITIES + EQUITY`、利润表 `REVENUE - COST = GROSS_PROFIT`、现金流量表 `OPERATING_CASH - CAPEX = FREE_CASH_FLOW`）。
  校验通过则整行原子写入 `research_db`；任一指标失配或勾稽不平则整行转入 `anomalous_rows`，避免脏数据部分入库。

## 4. 跨模块版本传播与持久化

`research_db` 使用 SQLite WAL 模式存储：

- `fx_rule_versions`：版本化的汇率表、量级换算因子、容差阈值及乐观锁 `revision`；
- `filing_sessions`：财报流会话元数据、绑定 `fx_version`、处理字节/字符检查点与状态（`ACTIVE`/`COMPLETED`/`INVALIDATED`）；
- `committed_metrics`：以 `(filing_id, row_seq, metric_code, fx_version)` 为幂等唯一键的标准化财务指标；
- `quarantined_anomalies`：按会话记录的隔离异常及错误码。

当新汇率或会计重述版本写入 `research_db` 后，`metric_fsm` 与 `fx_unit_guard` 在处理后续分片时比对会话绑定版本与当前活跃版本；若发现版本过期，则拒绝提交，将受影响行写入 `anomalous_rows` 并将该会话标记为 `INVALIDATED`。
