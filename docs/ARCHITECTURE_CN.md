# 系统架构说明

## 设计理念
**Binance Agent Desk** 将**概率推理（AI Agent）**与**确定性风控和实盘执行（本地 Python 运行底座）**彻底解耦：

1. **纯客观事实层（Facts Layer）**：`facts.py` 与 `research.py` 只向模型提供原始多周期 OHLCV、EMA/ATR 结构、盘口点差、持仓量（OI）变动与真实资金费率，剥离隐性方向打分与偏置引导。
2. **决策前记录卡（Pre-Decision Cards）**：`decision_store.py` 在开仓、改单或观望前锁定不可篡改的 `LONG / SHORT / WAIT` 三假设记录卡，并绑定持久化快照 `snapshot_id`。下单前自动重算统一口径手数与风险，出现参数漂移可直接拦截（`--on-card-mismatch reject`）。
3. **代码层物理硬护栏**：即便模型输出超额手数或漏挂止损，`planner.py` 与 `sizing.py` 仍在底层强制拦截：`ALLOW_TRADING` 总闸门、`MAX_SINGLE_ORDER_USDT` 单笔名义上限、`MAX_FUTURES_LEVERAGE` 杠杆硬顶、日回撤硬熔断、板块相关性互斥，以及强制交易所端硬止损（`STOP_MARKET closePosition=True`）。
4. **单进程本地实时驾驶舱（`:8890`）**：`cockpit.py` 与 `ws_hub.py` 维护币安用户数据与标记价 WebSocket 长连接，托管内置保本/4 态 `M2_Champ` 退出策略、OCO 互斥撤单组，并定时执行 SQLite WAL 校验备份（`desk_backup.py`）。

## 系统数据流

```mermaid
flowchart LR
    subgraph Agents["AI Agent 运行端"]
        A1["Claude Code / Desktop"]
        A2["Cursor"]
        A3["Codex / Antigravity"]
    end

    subgraph Interface["适配与协议层"]
        MCP["MCP 服务 (desk-mcp)"]
        CLI["命令行 (desk)"]
    end

    subgraph Core["确定性风控与执行内核"]
        FACTS["客观事实与按需研究 (facts.py / research.py)"]
        CARDS["决策前记录卡账本 (decision_store.py)"]
        RISK["物理硬风控护栏 (planner.py / sizing.py)"]
        COCKPIT["8890 WS 驾驶舱与 M2 退出引擎"]
    end

    subgraph External["交易所与本地存储"]
        BN["Binance USDT-M API / WebSocket"]
        DB["SQLite WAL + 自动校验备份"]
    end

    A1 & A2 & A3 --> MCP & CLI
    MCP & CLI --> FACTS & CARDS & RISK
    RISK -->|"受控纯 Maker GTX + 硬止损"| BN
    COCKPIT <-->|"实时 WS 与退出策略托管"| BN
    FACTS & CARDS & COCKPIT --> DB
```

## 核心模块索引
- `src/binance_assistant/config.py`：Pydantic 配置加载、多代理自动切换、主网/测试网端点路由。
- `src/binance_assistant/setup_wizard.py`：交互式 `.env` 初始化向导与代理/连通性探测（`desk setup`）。
- `src/binance_assistant/mcp_server.py`：零外部重依赖的 JSON-RPC 2.0 stdio MCP 服务器（`desk-mcp`）。
- `src/binance_assistant/agent_adapters.py`：多 Agent 规则与 MCP 配置一键生成器（`desk agent-init`）。
- `src/binance_assistant/client.py`：币安现货与 U 本位合约签名客户端，内置限流退避。
- `src/binance_assistant/ws_hub.py`：断线自动重连的账户与标记价 WebSocket 中心。
- `src/binance_assistant/cockpit.py` + `static/index.html`：本地实时 Web 驾驶舱（`http://127.0.0.1:8890`）。
- `src/binance_assistant/planner.py` + `sizing.py`：下单前校验、步进定仓、全套自主风控护栏。
- `src/binance_assistant/guard_manager.py` + `exit_engine.py`：3 秒成交守护、OCO 撤单与 M2 四态退出状态机。
- `src/binance_assistant/state_store.py` + `desk_backup.py`：SQLite WAL 优先级事件队列与自动备份/恢复演练。
- `src/binance_assistant/attribution.py` + `forward_eval.py`：成交级 `AI / USER / MIXED` 归因分账与前向验证评估。
