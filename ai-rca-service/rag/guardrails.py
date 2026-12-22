"""T9 安全护栏：sqlglot SQL 只读门禁 + 数值子集核验 + 引用编号核验。

对应 docs/srs.md FR-05.2 与 FR-05.3：
  - SQL 安全门禁（sqlglot 解析 AST，禁止正则猜测）：
      * 仅放行单条只读 SELECT（可带 CTE / UNION），一律拦截 DROP/DELETE/UPDATE/INSERT/ALTER/
        TRUNCATE/EXEC/COPY/GRANT 等写操作与命令语句；
      * 拦截多语句分号注入与 SQL 注释（-- / /* */）绕过；
      * 仅允许白名单表访问，拒绝非白名单表与系统表；
      * 自动补齐 LIMIT 并封顶 MAX_LIMIT（默认 100）。
  - 数值子集核验：提取摘要中的百分比/数值，校验全部可溯源到输入证据包或检索片段，否则降级。
  - 引用编号核验：LLM 输出中的 [CASE-xxx]/[SOP-xxx]/[DOC-xxx] 必须是本次 RAG 命中片段，杜绝编造引用。
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError

MAX_LIMIT = 100

# 仅允许访问的只读白名单表（ODS/DWD/DWS/ADS/元数据表与源库只读表，禁止系统表与任意其他表）
ALLOWED_TABLES: frozenset[str] = frozenset({
    "ods_orders",
    "ods_order_items",
    "ods_order_payments",
    "ods_order_reviews",
    "ods_customers",
    "ods_sellers",
    "ods_products",
    "dwd_order_wide",
    "dws_seller_daily",
    "ads_order_daily",
    "ads_payment_daily",
    "gov_etl_runs",
    "gov_quality_results",
    "gov_rca_reports",
})
ALLOWED_SCHEMAS: frozenset[str] = frozenset({"public", "ods", "dwd", "dws", "ads", "bigdata_gov"})

# 明确拒绝的危险函数（阻止读文件、休眠、连外库、操作系统命令等）
BLOCKED_FUNCTIONS: frozenset[str] = frozenset({
    "pg_sleep", "pg_read_file", "pg_read_binary_file", "pg_ls_dir", "pg_stat_file",
    "pg_terminate_backend", "pg_cancel_backend", "pg_reload_conf", "pg_rotate_logfile",
    "dblink", "dblink_exec", "lo_import", "lo_export", "copy",
    "xp_cmdshell", "sp_executesql", "openrowset", "opendatasource",
    "load_file", "sleep", "benchmark",
})

_FORBIDDEN_NODE_NAMES: tuple[str, ...] = (
    "Insert", "Update", "Delete", "Drop", "Alter", "Create", "TruncateTable", "Command",
    "Merge", "Grant", "Revoke", "Set", "Transaction", "Commit", "Rollback", "Copy",
    "Into", "Execute", "LoadData", "Use", "Attach", "Detach", "Analyze", "Pragma",
)


@dataclass
class SqlGuardResult:
    passed: bool
    status: str
    reason: str
    sql: Optional[str]
    original_sql: str
    checks: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "status": self.status,
            "reason": self.reason,
            "sql": self.sql,
            "original_sql": self.original_sql,
            "checks": list(self.checks),
        }


def _mask_single_quoted(sql: str) -> str:
    """把单引号字符串字面量内容替换为空格（保留引号），避免误判字符串内的分号/注释。"""
    out: list[str] = []
    in_str = False
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if in_str:
            if ch == "'":
                if i + 1 < n and sql[i + 1] == "'":
                    out.append("  ")
                    i += 2
                    continue
                in_str = False
                out.append("'")
            else:
                out.append(" ")
        else:
            if ch == "'":
                in_str = True
                out.append("'")
            else:
                out.append(ch)
        i += 1
    return "".join(out)


def _blocked(msg: str, original_sql: str, checks: list[str]) -> SqlGuardResult:
    checks.append(f"BLOCKED:{msg}")
    return SqlGuardResult(
        passed=False, status="BLOCKED_SQL", reason=msg, sql=None, original_sql=original_sql, checks=checks,
    )


def validate_sql(sql: Optional[str], max_limit: int = MAX_LIMIT) -> SqlGuardResult:
    """sqlglot AST 级只读校验；通过则返回补齐/封顶 LIMIT 的安全 SQL。"""
    checks: list[str] = []
    original = "" if sql is None else str(sql)
    if not original.strip():
        return _blocked("empty_sql", original, checks)

    raw = original.strip()
    masked = _mask_single_quoted(raw)
    # 1) 注释绕过：原文（字符串外）出现 -- 或 /* */ 一律拒绝
    if "--" in masked:
        return _blocked("comment_bypass", original, checks)
    if "/*" in masked or "*/" in masked:
        return _blocked("comment_bypass", original, checks)
    checks.append("no_comments")

    # 2) 多语句 / 分号注入：仅允许至多一个结尾分号
    body = raw
    if body.endswith(";"):
        body = body[:-1].rstrip()
    masked_body = _mask_single_quoted(body)
    if ";" in masked_body:
        return _blocked("multiple_statements", original, checks)
    checks.append("single_statement")

    # 3) 语句类型：仅允许单条 SELECT（含 CTE / UNION 只读查询）
    try:
        statements = sqlglot.parse(body, read="postgres")
    except ParseError as exc:
        return _blocked(f"parse_error:{type(exc).__name__}", original, checks)
    statements = [s for s in statements if s is not None]
    if len(statements) != 1:
        return _blocked("multiple_statements", original, checks)
    stmt = statements[0]
    if not isinstance(stmt, (exp.Select, exp.Union)):
        checks.append(f"statement_type:{type(stmt).__name__}")
        return _blocked(f"non_select_statement:{type(stmt).__name__}", original, checks)
    checks.append("select_only")

    # 4) 拒绝任何写操作 / 管理命令节点（SELECT ... INTO、CTE 内 DML 等）
    forbidden_nodes = tuple(
        getattr(exp, name) for name in _FORBIDDEN_NODE_NAMES
        if getattr(exp, name, None) is not None and isinstance(getattr(exp, name), type)
    )
    for node in stmt.walk():
        if isinstance(node, forbidden_nodes):
            checks.append(f"forbidden_node:{type(node).__name__}")
            return _blocked(f"forbidden_operation:{type(node).__name__}", original, checks)
    if stmt.args.get("into") is not None:
        return _blocked("forbidden_operation:SELECT_INTO", original, checks)
    checks.append("no_write_operation")

    # 5) 危险函数拦截
    for func in stmt.find_all(exp.Func):
        if isinstance(func, exp.Anonymous):
            fname = (func.name or "").lower()
        else:
            fname = (func.sql_name() or "").lower()
        fname = fname.split(".")[-1]
        if fname in BLOCKED_FUNCTIONS or fname.startswith("pg_"):
            return _blocked(f"function_not_allowed:{fname}", original, checks)
    checks.append("functions_allowed")

    # 6) 表白名单 + schema 白名单（CTE 别名不算物理表，但其底层表仍会被 find_all(exp.Table) 校验）
    cte_names = {(cte.alias_or_name or "").lower() for cte in stmt.find_all(exp.CTE)}
    table_names: list[str] = []
    for table in stmt.find_all(exp.Table):
        name = (table.name or "").lower()
        if name in cte_names:
            continue
        db = (table.db or "").lower()
        catalog = (getattr(table, "catalog", "") or "").lower()
        if not name:
            return _blocked("empty_table_name", original, checks)
        if db and db not in ALLOWED_SCHEMAS:
            return _blocked(f"schema_not_allowed:{db}", original, checks)
        if catalog:
            return _blocked(f"catalog_not_allowed:{catalog}", original, checks)
        if name not in ALLOWED_TABLES:
            return _blocked(f"table_not_allowed:{name}", original, checks)
        table_names.append(name)
    if not table_names:
        return _blocked("no_table_reference", original, checks)
    checks.append("tables_whitelisted:" + ",".join(sorted(set(table_names))))

    # 7) LIMIT 强制补齐 / 封顶
    limit_node = stmt.args.get("limit")
    need_cap = True
    if limit_node is not None:
        limit_expr = limit_node.expression
        if isinstance(limit_expr, exp.Literal) and limit_expr.is_number:
            try:
                value = int(float(limit_expr.this))
            except (TypeError, ValueError):
                value = None
            if value is not None and 0 <= value <= max_limit:
                need_cap = False
            elif value is not None and value > max_limit:
                need_cap = True
        else:
            need_cap = True
    if need_cap:
        stmt = stmt.limit(max_limit)
        checks.append(f"limit_enforced:{max_limit}")
    else:
        checks.append("limit_ok")

    safe_sql = stmt.sql(dialect="postgres")
    return SqlGuardResult(
        passed=True, status="PASS", reason="ok", sql=safe_sql, original_sql=original, checks=checks,
    )


# ---------------------------------------------------------------------------
# 数值子集核验与引用编号核验（post-generation guardrail）
# ---------------------------------------------------------------------------
_CITATION_BRACKET_RE = re.compile(r"\[((?:CASE|SOP)-\d{3}|DOC-[A-Z]+-\d{2,3})\]")
_CITATION_BARE_RE = re.compile(r"\b((?:CASE|SOP)-\d{3}|DOC-[A-Z]+-\d{2,3})\b")
_DATE_RE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")
_IDENT_TAIL_RE = re.compile(r"\bQ-[A-Z]+-\d{2}\b|\bDOC-[A-Z]+-\d{2,3}\b|\b(?:CASE|SOP)-\d{3}\b")
_WORD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# 行首列表序号（"1. " / "2) " / "3、"）；点号后必须跟空白，避免把行首小数（如 "99.9%"）误当序号吞掉
_LIST_MARKER_RE = re.compile(r"(?m)^\s*\d+(?:[.)](?=\s)|、)")
_NUMBER_TOKEN_RE = re.compile(r"(?<![A-Za-z0-9_])-?\d+(?:\.\d+)?%?")
_PLAIN_NUMBER_RE = re.compile(r"-?\d+(?:\.\d+)?")


def extract_citations(text: str) -> list[str]:
    found: list[str] = []
    if not text:
        return found
    for m in _CITATION_BRACKET_RE.findall(text):
        if m not in found:
            found.append(m)
    for m in _CITATION_BARE_RE.findall(text):
        if m not in found:
            found.append(m)
    return found


def validate_citations(
    text: str,
    allowed_citations: Iterable[str],
    require_at_least_one: bool = True,
) -> dict[str, Any]:
    allowed = {str(c).strip() for c in allowed_citations if str(c).strip()}
    used = extract_citations(text or "")
    unknown = [c for c in used if c not in allowed]
    passed = not unknown and (bool(used) or not require_at_least_one)
    return {
        "passed": passed,
        "used": used,
        "unknown": unknown,
        "allowed": sorted(allowed),
        "reason": "ok" if passed else ("unknown_citation:" + ",".join(unknown) if unknown else "missing_citation"),
    }


def _mask_non_numeric(text: str) -> str:
    # Markdown 代码块（如 ```sql ... ```）由 SQL 门禁单独校验，不参与摘要数值提取
    masked = re.sub(r"```.*?```", " ", text or "", flags=re.S)
    masked = _CITATION_BRACKET_RE.sub(" ", masked)
    masked = _DATE_RE.sub(" ", masked)
    masked = _IDENT_TAIL_RE.sub(" ", masked)
    masked = _WORD_RE.sub(" ", masked)
    masked = _LIST_MARKER_RE.sub("", masked)
    return masked


def extract_numeric_claims(text: str) -> list[dict[str, Any]]:
    """提取文本中的百分比/数值声明（屏蔽引用编号、规则编号、日期、标识符与列表序号）。"""
    masked = _mask_non_numeric(text or "")
    claims: list[dict[str, Any]] = []
    for m in _NUMBER_TOKEN_RE.finditer(masked):
        token = m.group(0)
        is_percent = token.endswith("%")
        raw = token[:-1] if is_percent else token
        try:
            value = float(raw)
        except ValueError:
            continue
        decimals = len(raw.split(".")[1]) if "." in raw else 0
        claims.append({"token": token, "value": value, "is_percent": is_percent, "decimals": decimals})
    return claims


def collect_allowed_numbers(*sources: Any) -> list[float]:
    """递归收集证据包 / 检索片段中出现的所有数值，作为摘要数值核验的白名单。"""
    values: list[float] = []

    def add_number(v: Any) -> None:
        if isinstance(v, bool):
            return
        if isinstance(v, (int, float)):
            fv = float(v)
            if fv == fv and abs(fv) != float("inf"):
                values.append(fv)
        elif isinstance(v, str):
            masked = _DATE_RE.sub(" ", v)
            masked = _IDENT_TAIL_RE.sub(" ", masked)
            masked = _WORD_RE.sub(" ", masked)
            for m in _PLAIN_NUMBER_RE.findall(masked):
                try:
                    values.append(float(m))
                except ValueError:
                    pass
        elif isinstance(v, dict):
            for item in v.values():
                add_number(item)
        elif isinstance(v, (list, tuple, set)):
            for item in v:
                add_number(item)

    for src in sources:
        add_number(src)
    return values


def _canonical_forms(values: Iterable[float]) -> list[float]:
    forms: list[float] = []
    for v in values:
        for f in (v, v * 100.0, v / 100.0):
            if abs(f) <= 1e15:
                forms.append(f)
    return forms


def validate_numeric_claims(
    text: str,
    allowed_numbers: Iterable[float],
    rel_tol: float = 2e-4,
    abs_tol: float = 1e-4,
) -> dict[str, Any]:
    claims = extract_numeric_claims(text)
    forms = _canonical_forms(allowed_numbers)
    unsupported: list[str] = []
    for claim in claims:
        val = abs(float(claim["value"]))
        tokens_dec = int(claim["decimals"])
        matched = False
        for a in forms:
            target = abs(a)
            # 百分比数值与证据小数互相换算（如 3.42% ↔ 0.0342）已由 canonical forms 覆盖
            tol = max(abs_tol, rel_tol * max(val, target), 0.5 * (10 ** (-tokens_dec)) + 1e-9)
            if abs(val - target) <= tol:
                matched = True
                break
        if not matched:
            unsupported.append(claim["token"])
    return {
        "passed": len(unsupported) == 0,
        "checked": len(claims),
        "unsupported": unsupported,
        "reason": "ok" if not unsupported else "unsupported_numbers:" + ",".join(unsupported),
    }