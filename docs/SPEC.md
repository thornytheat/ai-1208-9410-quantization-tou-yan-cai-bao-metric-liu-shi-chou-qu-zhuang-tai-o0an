# 协议与校验规范 (SPEC)

## 1. 输入流标记格式

财报附注流支持中英文自然语言叙述与结构化财务标签混排：

```xml
<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">
  <metric code="ASSETS" currency="CNY" scale="million">¥125,400.50</metric>
  <metric code="LIABILITIES" currency="CNY" scale="million">¥42,150.25</metric>
  <metric code="EQUITY" currency="CNY" scale="million">¥83,250.25</metric>
</table_row>
```

### 支持属性

- `<table_row>`：`period`（会计期间，必填）、`section`（报表类型：`balance_sheet` / `income_statement` / `cash_flow` / `footnote`）、`currency`（可选默认报表币种）、`scale`（可选默认计量单位）。
- `<metric>`：`code`（指标编码，必填）、`currency`（`CNY` / `USD` / `HKD`，缺省时继承行设置）、`scale`（`unit` / `thousand` / `million` / `billion`，缺省时继承行设置）。

### 数值语法

- 币种前缀符号：`¥`、`$`、`€`、`HK$`、`US$`、`RMB`。
- 千分位分隔符：标准三位分组逗号，如 `1,234,567.89`。
- 会计负数表示：标准负号 `-123.45` 或会计括号 `(1,234.50)`。
- 中文数量后缀：支持 `万`（`10^4`）与 `亿`（`10^8`）在 `scale="unit"` 时解析。

## 2. 币种与量级换算规则

所有金额换算均使用 `decimal.Decimal` 与 `ROUND_HALF_EVEN` 舍入至 4 位小数（内部校验）与 2 位小数（报表展示）：

- `normalized_amount = raw_amount * scale_multiplier * fx_rate_to_base`
- 负成本约定：在利润表中若 `COST` 以会计负数 `(3,650.00)` 表示，勾稽校验取其绝对值参与 `REVENUE - |COST| = GROSS_PROFIT`；在现金流量表中 `CAPEX` 同理参与 `OPERATING_CASH - |CAPEX| = FREE_CASH_FLOW`。

## 3. 错误码定义

| 错误码 | 触发模块 | 含义 |
| --- | --- | --- |
| `BACKPRESSURE_QUEUE_FULL` | `report_feeder` | 会话待处理字节队列超出上限 |
| `CHUNK_TOO_LARGE` | `report_feeder` | 单个分片超过最大字节限制 |
| `INVALID_UTF8_SEQUENCE` | `unicode_join` | 出现无法解码的非法 UTF-8 字节序列 |
| `TOKEN_BUFFER_OVERFLOW` | `figure_lexer` | 单个标签或属性超过最大允许字节长度 |
| `NESTING_LIMIT_EXCEEDED` | `metric_fsm` | 标签嵌套深度超出上限 |
| `UNCLOSED_TAG` | `metric_fsm` | 行闭合或新标签开启时存在未关闭标签 |
| `MISMATCHED_CLOSE_TAG` | `metric_fsm` | 闭合标签与栈顶开启标签不匹配 |
| `TRUNCATED_EOF` | `metric_fsm` | 流结束时仍存在未闭合的行或指标 |
| `UNSUPPORTED_CURRENCY` | `fx_unit_guard` | 未在当前汇率版本中定义的币种 |
| `UNSUPPORTED_SCALE` | `fx_unit_guard` | 未知的计量单位量级 |
| `CURRENCY_MISMATCH` | `fx_unit_guard` | 币种前缀符号与声明的 `currency` 属性冲突 |
| `INVALID_NUMERIC_VALUE` | `fx_unit_guard` | 无法解析为合法财务十进制数的指标正文 |
| `IDENTITY_MISMATCH` | `fx_unit_guard` | 表格行内指标违反会计勾稽恒等式 |
| `STALE_FX_VERSION` | `fx_unit_guard` | 会话绑定的汇率版本已落后于当前活跃版本 |
| `OPTIMISTIC_LOCK_CONFLICT` | `research_db` | 并发更新汇率版本或检查点时修订号冲突 |

## 4. 勾稽单与补充披露证据协议

### 4.1 证据输入

补充披露可经 JSON 接口或流式标签进入系统，二者产出同构的 `DisclosureEvidenceRecord`：

- JSON：`POST /api/v1/filings/<id>/evidence`，请求体可为单条对象、对象数组，或 `{"evidence": [...]} / {"records": [...]} / {"supplements": [...]}` 批次。
- 流式标签（与财报流共用 UTF-8 拼接 + 词法分析，任意切分等价）：

```xml
<evidence evidence_id="EV-01" period="2025Q4" section="balance_sheet"
          code="ASSETS" source="附注五：资产明细" amount="¥125,400.50"
          currency="CNY" scale="million">¥125,400.50</evidence>
<supplement evidence_id="EV-02" period="2025Q4" section="balance_sheet"
            rule="BALANCE_SHEET_EQUATION" source="附注八：勾稽说明"/>
```

识别标签名包括 `evidence` / `disclosure` / `supplement` / `supplementary_disclosure` / `evidence_record` / `disclosure_evidence` / `note_evidence` 等；属性支持 `evidence_id|id|basis_id`、`period`、`section|statement`、`code|metric_code`、`rule|rule_name|conclusion`、`source|ref`、`amount|value`、`currency`、`scale` 等别名。晚到的补充披露走 `/supplement-chunks`（或 `/chunks` 之外的独立补证流），不受财报流 `EOF` 后队列关闭限制。

### 4.2 作用域与作证规则

- 证据作用域键为 `(filing_id, period, section)`，三者必须与结论所在表格行完全一致（期间比较对大小写不敏感，如 `2025q4` 等价 `2025Q4`，但 `2025Q3` 不等价）。
- 证据以 `code` 指向恒等式中的某个必需指标，或以 `rule` 指向整条勾稽规则（规则级依据覆盖全部必需编码）。
- **跨章节或跨期的金额凑平不能作证**：作用域不匹配的证据即使金额完全相等，也不会进入任何结论的 `basis`，而是列入勾稽单 `cross_scope_evidence`，原因码 `CROSS_SCOPE_NOT_EVIDENCE`。
- 证据携带可解析金额时，按结论所用汇率版本与量级因子归一化，并在「配置容差 + 双方末位舍入半宽」内比对；明显矛盾的金额不予采信（列入 `unlinked_evidence`）。无金额的附注引用为定性依据。

### 4.3 发布闸门与状态

每条已入库表格行按会计恒等式生成一个结论（`conclusion_id = <filing_id>:row<row_seq>:<RULE_NAME>`），状态只有两值：

| 状态码 | 中文显示 | 含义 | 可发布 |
| --- | --- | --- | --- |
| `VERIFIED` | `已核实` | 勾稽在舍入容差内成立，且全部必需编码（或规则级依据）均有同范围披露 | 是（`publishable=true`） |
| `PENDING` | `待核` | 勾稽未决，或缺同范围附注依据（`missing_codes` / `blockers` 列明） | 否 |

舍入容差为 `identity_tolerance`（基准币）叠加每个参与项输入字面量末位半个最小刻度经量级与汇率换算后的宽度；正常舍入差异不再挡下合规报表。`TAX` 行与 `COST`/`CAPEX` 一样按会计负数约定取绝对值参与恒等式，负税额（税收抵免等）不触发 `IDENTITY_MISMATCH`。

### 4.4 版本化与并发一致读

- 每个补证批次在一个 `BEGIN IMMEDIATE` 事务内写入 `disclosure_evidence` 并在 `reconciliation_sheet_versions` 分配该财报内单调递增的 `sheet_version`；同批证据共享同一版本坐标；`evidence_id` 在 `(filing_id, evidence_id)` 上幂等。
- 勾稽单读取在单个 SQLite 只读快照事务内装载会话、指标、证据与版本，随后纯函数派生结论；响应顶层 `sheet_version`、每条结论的 `sheet_version/conclusion_version/version` 同为该快照版本，每条依据带 `evidence_version`（其入库批次版本，≤ 快照版本）。
- `GET /api/v1/filings/<id>/reconciliation?version=N` 可钉住历史快照：补充披露晚到时，已核实结论在其历史版本中照常可查，缺证项目在补齐前始终显示 `待核`；并发补证与查询不会读到结论与依据分属不同版本的拼合结果。
- 勾稽单内容含确定性 `digest_sha256`（剔除时间戳），1-byte、随机切分与整包输入经同一套解析与建单管线后摘要必须一致；流式建单不缓存全量载荷，峰值内存维持在原流式基准的两倍以内。
