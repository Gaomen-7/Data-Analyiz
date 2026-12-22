# Git 仓库初始化指令与双 Agent 协同规范

**项目名称**：BigData-Governance-AI-Ops  
**文档编号**：DOC-06-GIT-WORKFLOW  
**总设计师 / 指挥**：项目总设计师 Agent  
**代码执行端**：`dsv4.1-1214`  

## 1. 本地仓库初始化与首次 Push 指令

请在执行端 `dsv4.1-1214` 所在工作目录依次执行以下命令（将 `<YOUR_GITHUB_REPO_URL>` 替换为你实际创建的空 GitHub 仓库地址）：

```bash
# 1. 创建项目根目录与标准目录骨架
mkdir -p bigdata-governance-ai-ops
cd bigdata-governance-ai-ops

mkdir -p docs data/sample etl/ingestion etl/spark etl/quality etl/scheduler \
         mage_project ai-rca-service/ml ai-rca-service/rag web-dashboard tests logs

# 2. 初始化 Git（默认主分支设为 main）
git init -b main

# 3. 创建 .gitignore（严禁提交密钥、原始大数据集与本地 Parquet/日志）
cat << 'EOF' > .gitignore
# Secrets & Env
.env
*.pem
*.key

# Python
__pycache__/
*.py[cod]
.venv/
venv/
.pytest_cache/

# Data & Warehouse (大文件与临时产物不入库)
data/raw/
warehouse_hdfs/
logs/*.log
chroma_db/

# Node / Vue3
web-dashboard/node_modules/
web-dashboard/dist/

# OS & IDE
.DS_Store
.vscode/
.idea/
EOF

# 4. 创建 .env.example（密钥模板）
cat << 'EOF' > .env.example
MSSQL_PASSWORD=StrongPass123!
PG_USER=dataops
PG_PASSWORD=dataops123
LLM_API_BASE=https://api.openai.com/v1
LLM_API_KEY=your_api_key_here
LLM_MODEL=gpt-4o-mini
LLM_TIMEOUT_SEC=8
EOF

# 5. 创建 Apache-2.0 开源致谢文件 NOTICE
cat << 'EOF' > NOTICE
BigData-Governance-AI-Ops
Copyright 2026 [Your Name]

This product includes software and design patterns adapted from:
- Mage OSS (https://github.com/mage-ai/mage-ai), licensed under the Apache License, Version 2.0.
EOF

# 6. 放置占位文件确保空目录可追踪
touch data/sample/.gitkeep logs/.gitkeep

# 7. 首次提交并推送至远程仓库
git add .
git commit -m "chore(init): initialize project scaffold, gitignore, env template and Apache-2.0 NOTICE [T0]"
git remote add origin <YOUR_GITHUB_REPO_URL>
git push -u origin main
```

## 2. 执行端 `dsv4.1-1214` 强制 Git 协同规范

为了确保总设计师能够实时审阅每一次代码改动并把控 7 天冲刺质量，执行端必须严格遵守以下 5 条铁律：

1. **原子提交，改完即 Push**：每完成一个 DAG 节点（或节点内一个独立可运行子任务），必须立刻执行 `git add` → `git commit` → `git push`，严禁攒一整天代码不推送。
2. **统一 Commit Message 格式（带 DAG 节点号）**：
   - 格式：`<type>(<scope>): <concise summary> [<DAG_ID>]`
   - 允许的 `type`：`feat`、`fix`、`docs`、`test`、`perf`、`chore`、`refactor`
   - 示例：
     - `feat(infra): add docker-compose for mssql, mongo, pg and mage-ai [T1]`
     - `perf(spark): add broadcast join and salting skew benchmark [T5]`
     - `feat(rag): implement sqlglot readonly guardrail and timeout fallback [T9]`
3. **分支策略（7 天冲刺轻量模式）**：
   - 主干为 `main`（始终保持可运行状态）。
   - 每个 DAG 节点可在短生命周期分支（如 `feat/t1-docker-infra`）开发，自测通过后合并回 `main` 并立即 `git push origin main`；若单人单 Agent 推进，亦可在 `main` 上执行小步快跑原子提交，但**禁止推送无法运行的半成品代码破坏 `main`**。
4. **每次 Push 后的标准汇报模板（发回总设计师验收）**：
   - 执行端每次 `push` 完成后，向你或总设计师回传以下 4 行回执：
     - **完成节点**：`[T?]`
     - **Commit Hash / 分支**：`<short_sha> on main`
     - **自测命令与实测输出摘要**：（贴真实终端退出码与关键实测数字）
     - **风险或卡点**：（无则填“无”，超 90 分钟卡点立即上报触发降级）
5. **敏感信息红线**：每次 `git add` 前必须运行 `git status` 检查，严禁将真实 `.env`、`API_KEY`、数据库密码或超过 10MB 的原始数据集推送到公开 GitHub 仓库。

## 3. 交给执行端 `dsv4.1-1214` 的首条启动指令（可直接复制转发）

```text
你是本项目的代码执行端（dsv4.1-1214）。请严格按照仓库 `docs/` 目录下的 6 份总设计师文档（01_fsr.md、02_srs.md、03_functional_design.md、04_hld.md、05_task_dag.md、06_git_init_and_workflow.md）推进开发。

硬性纪律：
1. 严格按 DAG 拓扑顺序从 T0 -> T1 -> T2 依次执行，P0 未全部通过前禁止开发 OPT 可选目标。
2. 所有代码与配置必须严格遵守 24GB 内存 Docker 限额与 HLD 接口契约，禁止私自更换核心技术栈。
3. 每完成一个任务节点，必须本地自测通过、立刻 git commit（附 [T?] 标签）并 git push，随后按汇报模板输出 Commit Hash 与真实运行日志供总设计师验收。
4. 现在请先执行 T0（仓库初始化与目录搭建）并回报结果，随后立刻进入 T1（docker-compose.yml 拉起异构源库与 Mage OSS）。
```
