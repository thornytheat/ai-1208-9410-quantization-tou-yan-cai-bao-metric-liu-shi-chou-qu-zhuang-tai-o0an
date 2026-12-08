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
