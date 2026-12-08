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

Layer 3.5 (勾稽单与证据核验层):
  reconciliation ──▶ fx_unit_guard.identity, research_db.contracts/service,
                      figure_lexer, unicode_join
  (reconciliation_sheet / evidence_ledger 为同实现的模块路径别名)

Layer 4 (验证与基准层):
  slice_bench   ──▶ unicode_join, figure_lexer, metric_fsm,
                    fx_unit_guard, anomalous_rows, research_db, reconciliation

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

## 5. 勾稽单与披露证据核验（reconciliation）

`reconciliation` 子系统在不破坏既有 DAG 的前提下，把「行内勾稽通过」提升为「带披露依据的可发布结论」：

1. **共享纯规则核**：`fx_unit_guard.identity` 以声明式 `IdentityRuleSpec` 实现四条恒等式与舍入宽度计算；流式守卫与勾稽单建单共用同一判定，避免两处语义漂移。容差 = 汇率版本 `identity_tolerance` + 各参与项输入字面量末位半宽（经 `scale_factor × fx_rate` 换算到基准币），真实大额凑平仍远超信封而被隔离。
2. **证据增量解析**：`EvidenceStreamExtractor` 是消费 `FigureToken` 的独立状态机，识别 `evidence/disclosure/supplement` 等标签族；主财报流在 `pipeline.ingest_chunk` 中把同一批 tokens 扇出给它，晚到补证则由 `SupplementStreamParser`（自带 joiner/lexer/extractor）走独立字节流。二者都建立在已证明切分等价的底层原语上。
3. **版本化存储**：`disclosure_evidence`（`(filing_id, evidence_id)` 幂等）与 `reconciliation_sheet_versions`（每批一个单调版本）在同一写事务提交；`load_reconciliation_snapshot` 在单个只读事务内装载指标与证据。
4. **纯函数建单**：`build_reconciliation_sheet` 按 `(row_seq, period, section)` 分组已提交指标，复用共享规则生成结论；证据链接严格要求同 scope 且目标匹配，输出 `basis / missing_codes / blockers / status / publishable` 与确定性摘要；跨 scope 的疑似凑平进入 `cross_scope_evidence`。
5. **并发一致性**：进程内所有 SQLite 访问经 `ResearchDatabase` 的 RLock 串行化，读快照为单事务；HTTP 多线程下每个勾稽单响应的结论与依据都来自同一版本坐标。`pipeline` 的写路径额外持有编排锁，锁序固定为「pipeline 锁 → db 锁」，读路径只取 db 锁，无死锁环。
6. **内存边界**：入库仍为逐分片流式；勾稽单按单个 filing 从 SQLite 读入并派生，不在基准热路径累积全量载荷；`slice_bench` 的切分签名把结论投影纳入 SHA-256 摘要，保证任意切分下勾稽单逐字节语义一致。
