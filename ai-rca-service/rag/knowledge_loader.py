"""T9 限源 RAG 知识库加载器：文档切块（保留引用锚点元数据）+ 离线确定性 Embedding + ChromaDB 持久化。

设计约束（docs/srs.md FR-05.1、docs/functional_design.md M5、docs/metrics_dictionary.md §7）：
  - 仅索引 3 份约定知识文档：docs/metrics_dictionary.md、docs/fault_cases.md、docs/governance_sop.md；
  - 每个切块保留原始引用锚点（`[CASE-001]`~`[CASE-006]`、`[SOP-001]`~`[SOP-008]`、
    `[DOC-METRIC-01]`~`[DOC-METRIC-07]`、`[DOC-QUAL-01]`~`[DOC-QUAL-19]`、`[DOC-SEC-01]`~`[DOC-SEC-05]`），
    检索结果可直接溯源引用，杜绝无来源片段；
  - **离线确定性 Embedding**：1024 维特征哈希向量（字符 2/3-gram + 标识符 token + 领域概念词表），
    向量完全由 hashlib.md5 确定性生成，不下载任何模型权重、不调用外部 API，无外网 100% 可复现；
    ChromaDB 始终显式传入 embeddings / query_embeddings，绝不触发默认 ONNX EmbeddingFunction 下载模型；
  - 持久化目录 `chroma_db/` 受 .gitignore 管控，不提交二进制索引；支持幂等一键重建（内容指纹一致则跳过）。

命令行（仓库根目录或容器 /app 下，PYTHONPATH=ai-rca-service）：
  python -m rag.knowledge_loader --docs-dir docs --persist-dir chroma_db
  python -m rag.knowledge_loader --docs-dir docs --persist-dir chroma_db --force
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sys
import time
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Optional

KNOWLEDGE_DOCS: tuple[str, ...] = (
    "metrics_dictionary.md",
    "fault_cases.md",
    "governance_sop.md",
)
COLLECTION_NAME = "gov_knowledge_base"
EMBEDDING_DIM = 1024
EMBEDDING_METHOD = "deterministic_hash_char_ngram_lexicon_v1"
MANIFEST_NAME = "knowledge_manifest.json"
MANIFEST_VERSION = 1

ANCHOR_RE = re.compile(r"\[((?:CASE|SOP)-\d{3}|DOC-[A-Z]+-\d{2,3})\]")
RULE_ID_RE = re.compile(r"\bQ-[A-Z]+-\d{2}\b")
DOC_ID_RE = re.compile(r"\*\*文档编号\*\*[：:]\s*([A-Z0-9\-]+)")

# ---------------------------------------------------------------------------
# 离线确定性 Embedding：特征哈希（字符 n-gram + 标识符 + 领域概念词表）
# ---------------------------------------------------------------------------
_CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff]+")
_SNAKE_RE = re.compile(r"[a-z][a-z0-9]*(?:_[a-z0-9]+)+")
_RULE_TOKEN_RE = re.compile(r"(?:q-[a-z]+-\d{2}|case-\d{3}|sop-\d{3}|doc-[a-z]+-\d{2,3})")
_LATIN_RE = re.compile(r"[a-z][a-z0-9]{1,}")
_STOP_CHARS = set("的了是在和与或及为对将把被就都也等个有于之其这那并但而即从到以由着不很更最再又还由")

# 领域概念词表：将不同口语表述映射到同一确定性概念维度（离线、可解释、无模型权重）。
# 仅保留具备明确故障/指标语义的概念，避免「规则/阻断/分区」这类文档通用词造成的相似度稀释。
CONCEPT_PATTERNS: dict[str, tuple[str, ...]] = {
    "dup_pk": ("主键重复", "重复主键", "重复率", "dup_pk", "order_id 重复", "order_id重复", "重复订单", "重复行",
               "主键冲突", "幂等去重", "被计数两次", "计数两次", "重复 order_id", "重复order_id"),
    "null_col": ("空值", "置空", "null_col", "null_rate", "空值率", "字段为空", "缺失值", "customer_id 空",
                 "为 null", "置空率"),
    "amt_mismatch": ("金额篡改", "amt_mismatch", "pay_diff_rate", "对账差异", "差异率", "锚点", "payment_value",
                     "对账不平", "对账失败", "支付总额", "跨库对账", "对账"),
    "mongo_missing": ("mongo", "mongodb", "payload_json", "review_score", "评论", "评分", "schema 漂移", "漂移",
                      "mongo_missing", "解析失败", "json 解析", "半结构化"),
    "row_drop": ("行数骤降", "行数下降", "行数减少", "row_drop", "row_surge", "行数骤减", "行数少了",
                 "数据量骤降", "骤降", "行数骤增", "行数激增", "行数飙升", "波动率", "行数守恒"),
    "delay_spike": ("履约延迟", "延迟率", "delay_spike", "delay_rate", "延迟签收", "签收", "预计送达", "履约", "晚到"),
    "etl_slow": ("etl_duration_sec", "etl_slow", "etl 耗时", "全链路耗时", "1800 秒"),
    "gmv": ("gmv", "成交总额", "销售额"),
    "retention": ("留存", "复购"),
    "conversion": ("转化", "漏斗", "支付成功率"),
    "quality_score": ("六维", "健康度", "质量得分", "评分卡"),
    "data_source": ("数据来源", "脱敏仿真", "synthetic_olist_schema", "olist_raw_csv"),
}
CONCEPT_KEYS: tuple[str, ...] = tuple(CONCEPT_PATTERNS.keys())
CONCEPT_DIM = len(CONCEPT_KEYS)
CONCEPT_WEIGHT = 25.0
LEX_WEIGHT = 0.5
BODY_CONCEPT_WEIGHT = 0.5


def _normalize_text(text: str) -> str:
    return unicodedata.normalize("NFKC", text or "").lower()


def _concept_hits(normalized_text: str) -> dict[str, int]:
    hits: dict[str, int] = {}
    for concept, patterns in CONCEPT_PATTERNS.items():
        n = 0
        for pat in patterns:
            p = _normalize_text(pat)
            if p and p in normalized_text:
                n += normalized_text.count(p)
        if n > 0:
            hits[concept] = n
    return hits


class DeterministicHashEmbedder:
    """轻量离线 Embedding（1024 维）：前缀维度为领域概念独热权重，其余为词面特征哈希 + L2 归一化。

    - 完全确定性（hashlib.md5，不依赖 PYTHONHASHSEED / 第三方模型 / 外网），跨机器、跨进程可复现；
    - 概念维度不参与哈希，避免高权重概念与词面特征碰撞产生虚假相似度；
    - 文档向量只嵌入标题/引用锚点/规则编号/故障类型与概念维度；正文仍原文入库供溯源引用。
    """

    def __init__(self, dim: int = EMBEDDING_DIM):
        if dim < 64:
            raise ValueError("embedding dim 过小")
        self.dim = int(dim)

    def _lexical_features(self, text: str, weight: float) -> dict[str, float]:
        norm = _normalize_text(text)
        feats: dict[str, float] = {}

        def add(key: str, value: float) -> None:
            if value > 0:
                feats[key] = feats.get(key, 0.0) + value

        for m in _RULE_TOKEN_RE.findall(norm):
            add(f"id:{m}", 3.0 * weight)
        for m in _SNAKE_RE.findall(norm):
            add(f"id:{m}", 2.2 * weight)
            for part in m.split("_"):
                if len(part) >= 2:
                    add(f"w:{part}", 0.5 * weight)
        for tok in _LATIN_RE.findall(norm):
            if tok not in ("the", "and", "for", "with", "from", "that", "this"):
                add(f"w:{tok}", 0.9 * weight)
        for run in _CJK_RUN_RE.findall(norm):
            n = len(run)
            for i, ch in enumerate(run):
                if ch not in _STOP_CHARS:
                    add(f"c1:{ch}", 0.35 * weight)
                if i + 1 < n:
                    add(f"c2:{run[i:i + 2]}", 1.35 * weight)
                if i + 2 < n:
                    add(f"c3:{run[i:i + 3]}", 0.75 * weight)
        return feats

    def _hash_index(self, key: str) -> int:
        digest = hashlib.md5(key.encode("utf-8")).digest()
        span = self.dim - CONCEPT_DIM
        return CONCEPT_DIM + int.from_bytes(digest[:4], "big") % span

    def _vectorize(self, concepts: dict[str, float], lexical: dict[str, float]) -> list[float]:
        vec = [0.0] * self.dim
        for name, value in concepts.items():
            if name in CONCEPT_PATTERNS:
                vec[CONCEPT_KEYS.index(name)] += float(value)
        for key, value in lexical.items():
            vec[self._hash_index(key)] += float(value)
        norm = math.sqrt(sum(v * v for v in vec))
        if norm <= 0:
            return vec
        return [round(v / norm, 8) for v in vec]

    def embed_query(self, query: str) -> list[float]:
        norm = _normalize_text(query)
        concepts = {c: CONCEPT_WEIGHT + 0.4 * min(h, 3) for c, h in _concept_hits(norm).items()}
        lexical = self._lexical_features(query, LEX_WEIGHT)
        return self._vectorize(concepts, lexical)

    def embed_document(self, citation: str, title: str, keywords: str, body: str) -> list[float]:
        header = f"{citation} {title} {keywords}"
        header_hits = _concept_hits(_normalize_text(header))
        body_hits = _concept_hits(_normalize_text(body))
        concepts: dict[str, float] = {c: CONCEPT_WEIGHT + 0.4 * min(h, 3) for c, h in header_hits.items()}
        for c, h in body_hits.items():
            if c not in concepts:
                concepts[c] = BODY_CONCEPT_WEIGHT + 0.1 * min(h, 3)
        lexical = self._lexical_features(header, LEX_WEIGHT)
        return self._vectorize(concepts, lexical)

    def embed_documents(self, texts: Iterable[str]) -> list[list[float]]:
        return [self.embed_query(t) for t in texts]


# ---------------------------------------------------------------------------
# 切块解析（保留原始锚点元数据）
# ---------------------------------------------------------------------------
@dataclass
class KnowledgeChunk:
    chunk_id: str
    citation: str          # 不带方括号，如 CASE-001 / SOP-002 / DOC-METRIC-01 / DOC-QUAL-03
    anchor: str            # 原始锚点，如 [CASE-001]
    title: str
    doc_id: str            # 文档编号，如 DOC-08-CASES
    source_file: str       # docs/fault_cases.md
    chunk_type: str        # fault_case / sop / metric / quality_rule / section
    text: str              # 供 Prompt 与溯源的原文片段
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_chroma_metadata(self) -> dict[str, Any]:
        meta: dict[str, Any] = {
            "chunk_id": self.chunk_id,
            "citation": self.citation,
            "anchor": self.anchor,
            "title": self.title,
            "doc_id": self.doc_id,
            "source_file": self.source_file,
            "chunk_type": self.chunk_type,
        }
        for k, v in self.metadata.items():
            if isinstance(v, (str, int, float, bool)):
                meta[k] = v
            elif v is not None:
                meta[k] = str(v)
        return meta


def _read_doc_id(text: str, fallback: str) -> str:
    m = DOC_ID_RE.search(text)
    return m.group(1) if m else fallback


def _split_h2_sections(text: str) -> list[tuple[str, str]]:
    """按 `## ` 二级标题切段，返回 [(heading, body)]。"""
    lines = text.splitlines()
    sections: list[tuple[str, list[str]]] = []
    current_heading: Optional[str] = None
    buf: list[str] = []
    for line in lines:
        if line.startswith("## "):
            if current_heading is not None:
                sections.append((current_heading, buf))
            current_heading = line[3:].strip()
            buf = []
        elif current_heading is not None:
            buf.append(line)
    if current_heading is not None:
        sections.append((current_heading, buf))
    return [(h, "\n".join(b).strip().strip("-").strip()) for h, b in sections]


def _clean_body(body: str) -> str:
    lines = [ln.rstrip() for ln in body.splitlines()]
    while lines and (not lines[-1].strip() or set(lines[-1].strip()) <= {"-"}):
        lines.pop()
    return "\n".join(lines).strip()


def _rule_ids_in(text: str) -> list[str]:
    return list(dict.fromkeys(RULE_ID_RE.findall(text)))


def parse_fault_cases(text: str, source_file: str = "docs/fault_cases.md") -> list[KnowledgeChunk]:
    doc_id = _read_doc_id(text, "DOC-08-CASES")
    chunks: list[KnowledgeChunk] = []
    for heading, raw_body in _split_h2_sections(text):
        m = re.match(r"^`\[CASE-(\d{3})\]\`\s*(.+)$", heading)
        if not m:
            continue
        num, title = m.group(1), m.group(2).strip()
        body = _clean_body(raw_body)
        citation = f"CASE-{num}"
        fault_m = re.search(r"`([a-z_]+)`", title)
        fault_type = fault_m.group(1) if fault_m else ""
        chunks.append(KnowledgeChunk(
            chunk_id=f"case:{citation}",
            citation=citation,
            anchor=f"[{citation}]",
            title=title,
            doc_id=doc_id,
            source_file=source_file,
            chunk_type="fault_case",
            text=f"## [{citation}] {title}\n{body}",
            metadata={
                "fault_type": fault_type,
                "rule_ids": ",".join(_rule_ids_in(body)),
            },
        ))
    return chunks


def parse_governance_sop(text: str, source_file: str = "docs/governance_sop.md") -> list[KnowledgeChunk]:
    doc_id = _read_doc_id(text, "DOC-09-SOP")
    chunks: list[KnowledgeChunk] = []
    for heading, raw_body in _split_h2_sections(text):
        m = re.match(r"^`\[SOP-(\d{3})\]\`\s*(.+)$", heading)
        if not m:
            continue
        num, title = m.group(1), m.group(2).strip()
        body = _clean_body(raw_body)
        citation = f"SOP-{num}"
        related_cases = list(dict.fromkeys(re.findall(r"CASE-\d{3}", body)))
        chunks.append(KnowledgeChunk(
            chunk_id=f"sop:{citation}",
            citation=citation,
            anchor=f"[{citation}]",
            title=title,
            doc_id=doc_id,
            source_file=source_file,
            chunk_type="sop",
            text=f"## [{citation}] {title}\n{body}",
            metadata={
                "rule_ids": ",".join(_rule_ids_in(body)),
                "related_case": ",".join(related_cases),
            },
        ))
    return chunks


def _parse_table_rows(section_body: str, first_cell_prefix: str) -> list[list[str]]:
    rows: list[list[str]] = []
    for line in section_body.splitlines():
        s = line.strip()
        if not s.startswith("|"):
            continue
        cells = [c.strip() for c in s.strip("|").split("|")]
        if cells and cells[0].strip("`").startswith(first_cell_prefix):
            rows.append(cells)
    return rows


def _strip_md_cell(cell: str) -> str:
    return cell.replace("`", "").strip()


def parse_metrics_dictionary(text: str, source_file: str = "docs/metrics_dictionary.md") -> list[KnowledgeChunk]:
    doc_id = _read_doc_id(text, "DOC-07-METRICS")
    chunks: list[KnowledgeChunk] = []
    sections = _split_h2_sections(text)

    # §5 核心指标（DOC-METRIC-01 ~ 07）
    for heading, body in sections:
        if heading.startswith("5."):
            for cells in _parse_table_rows(body, "DOC-METRIC-"):
                metric_id = _strip_md_cell(cells[0])
                name = _strip_md_cell(cells[1])
                formula = _strip_md_cell(cells[2])
                source = _strip_md_cell(cells[3])
                note = _strip_md_cell(cells[4]) if len(cells) > 4 else ""
                chunk_text = (
                    f"[{metric_id}] 指标：{name}；口径公式：{formula}；数据来源/归属层：{source}；备注：{note}"
                )
                chunks.append(KnowledgeChunk(
                    chunk_id=f"metric:{metric_id}",
                    citation=metric_id,
                    anchor=f"[{metric_id}]",
                    title=name,
                    doc_id=doc_id,
                    source_file=source_file,
                    chunk_type="metric",
                    text=chunk_text,
                    metadata={"metric_name": name},
                ))
            break

    # §6.2 规则清单（DOC-QUAL-01 ~ 19）
    rule_idx = 0
    for heading, body in sections:
        if not heading.startswith("6."):
            continue
        for sub_heading, sub_body in _split_h3_sections(body):
            if not sub_heading.startswith("6.2"):
                continue
            for cells in _parse_table_rows(sub_body, "Q-"):
                rule_idx += 1
                rule_id = _strip_md_cell(cells[0])
                dimension_raw = _strip_md_cell(cells[1])
                dim_en_m = re.search(r"[A-Z]+", dimension_raw)
                dimension = dim_en_m.group(0) if dim_en_m else dimension_raw
                target = _strip_md_cell(cells[2])
                formula = _strip_md_cell(cells[3])
                threshold = _strip_md_cell(cells[4])
                severity = _strip_md_cell(cells[5]) if len(cells) > 5 else ""
                owner = _strip_md_cell(cells[6]) if len(cells) > 6 else ""
                citation = f"DOC-QUAL-{rule_idx:02d}"
                chunk_text = (
                    f"[{citation}] 规则 {rule_id}（维度 {dimension_raw}，级别 {severity}，目标表 {target}，"
                    f"阈值 {threshold}，归属 {owner}）：{formula}"
                )
                chunks.append(KnowledgeChunk(
                    chunk_id=f"quality_rule:{citation}",
                    citation=citation,
                    anchor=f"[{citation}]",
                    title=f"{rule_id} {dimension} {severity}".strip(),
                    doc_id=doc_id,
                    source_file=source_file,
                    chunk_type="quality_rule",
                    text=chunk_text,
                    metadata={
                        "rule_id": rule_id,
                        "dimension": dimension,
                        "severity": severity,
                        "threshold_expr": threshold,
                        "target_table": target,
                    },
                ))

    # 其余关键章节（DOC-SEC-01 ~ 05）：数据来源 / 分区口径 / 基线分布 / 基础指标定义 / 六维得分
    section_map: dict[str, tuple[str, str]] = {
        "1.": ("DOC-SEC-01", "数据来源标注（强制）"),
        "3.": ("DOC-SEC-02", "分区与时间口径"),
        "4.": ("DOC-SEC-03", "仿真分布基线"),
    }
    for heading, body in sections:
        for prefix, (citation, title) in section_map.items():
            if heading.startswith(prefix):
                chunks.append(KnowledgeChunk(
                    chunk_id=f"section:{citation}",
                    citation=citation,
                    anchor=f"[{citation}]",
                    title=title,
                    doc_id=doc_id,
                    source_file=source_file,
                    chunk_type="section",
                    text=f"[{citation}] {title}\n{_clean_body(body)}",
                    metadata={"section_heading": heading},
                ))
    sub_map: dict[str, tuple[str, str]] = {
        "6.1": ("DOC-SEC-04", "六维规则基础指标定义"),
        "6.3": ("DOC-SEC-05", "六维得分计算与结果落库"),
    }
    for heading, body in sections:
        if not heading.startswith("6."):
            continue
        for sub_heading, sub_body in _split_h3_sections(body):
            for prefix, (citation, title) in sub_map.items():
                if sub_heading.startswith(prefix):
                    chunks.append(KnowledgeChunk(
                        chunk_id=f"section:{citation}",
                        citation=citation,
                        anchor=f"[{citation}]",
                        title=title,
                        doc_id=doc_id,
                        source_file=source_file,
                        chunk_type="section",
                        text=f"[{citation}] {title}\n{_clean_body(sub_body)}",
                        metadata={"section_heading": sub_heading},
                    ))
    return chunks


def _split_h3_sections(body: str) -> list[tuple[str, str]]:
    lines = body.splitlines()
    sections: list[tuple[str, list[str]]] = []
    current: Optional[str] = None
    buf: list[str] = []
    for line in lines:
        if line.startswith("### "):
            if current is not None:
                sections.append((current, buf))
            current = line[4:].strip()
            buf = []
        elif current is not None:
            buf.append(line)
    if current is not None:
        sections.append((current, buf))
    return [(h, "\n".join(b).strip()) for h, b in sections]


def parse_document(path: Path) -> list[KnowledgeChunk]:
    if not path.exists():
        raise FileNotFoundError(f"知识文档不存在：{path}")
    text = path.read_text(encoding="utf-8")
    source_file = f"docs/{path.name}"
    if path.name == "fault_cases.md":
        return parse_fault_cases(text, source_file)
    if path.name == "governance_sop.md":
        return parse_governance_sop(text, source_file)
    if path.name == "metrics_dictionary.md":
        return parse_metrics_dictionary(text, source_file)
    raise ValueError(f"未登记的知识文档：{path.name}")


def load_chunks(docs_dir: str | Path, doc_names: Iterable[str] = KNOWLEDGE_DOCS) -> list[KnowledgeChunk]:
    docs_path = Path(docs_dir)
    chunks: list[KnowledgeChunk] = []
    for name in doc_names:
        chunks.extend(parse_document(docs_path / name))
    return chunks


def corpus_fingerprint(chunks: list[KnowledgeChunk]) -> str:
    h = hashlib.sha256()
    for chunk in chunks:
        h.update(f"{chunk.source_file}::{chunk.citation}::{chunk.text}\n".encode("utf-8"))
    return h.hexdigest()


def _chunk_keywords(chunk: KnowledgeChunk) -> str:
    parts = [chunk.anchor, chunk.citation, chunk.title]
    for key in ("fault_type", "rule_ids", "dimension", "severity", "related_case"):
        value = chunk.metadata.get(key)
        if value:
            parts.append(str(value).replace(",", " "))
    return " ".join(parts)


# ---------------------------------------------------------------------------
# ChromaDB 持久化与幂等重建
# ---------------------------------------------------------------------------
def _chroma_client(persist_dir: str | Path):
    import chromadb
    from chromadb.config import Settings

    persist_path = Path(persist_dir)
    persist_path.mkdir(parents=True, exist_ok=True)
    return chromadb.PersistentClient(
        path=str(persist_path),
        settings=Settings(anonymized_telemetry=False, allow_reset=False),
    )


def read_manifest(persist_dir: str | Path) -> Optional[dict[str, Any]]:
    path = Path(persist_dir) / MANIFEST_NAME
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def build_knowledge_base(
    docs_dir: str | Path,
    persist_dir: str | Path,
    force: bool = False,
    dim: int = EMBEDDING_DIM,
) -> dict[str, Any]:
    """构建/复用 ChromaDB 知识库（幂等：内容指纹一致且集合完整时跳过重建）。"""
    started = time.time()
    chunks = load_chunks(docs_dir)
    if not chunks:
        raise RuntimeError(f"未从 {docs_dir} 解析到任何知识切块")
    citation_set = [c.citation for c in chunks]
    if len(set(citation_set)) != len(citation_set):
        raise RuntimeError("知识切块引用编号出现重复")
    fingerprint = corpus_fingerprint(chunks)

    persist_path = Path(persist_dir)
    manifest = read_manifest(persist_path)
    client = _chroma_client(persist_path)
    existing_count = 0
    try:
        existing = client.get_collection(COLLECTION_NAME)
        existing_count = int(existing.count())
    except Exception:
        existing = None

    reuse = bool(
        not force
        and manifest
        and existing is not None
        and manifest.get("corpus_fingerprint") == fingerprint
        and manifest.get("embedding_method") == EMBEDDING_METHOD
        and manifest.get("embedding_dim") == int(dim)
        and existing_count == len(chunks)
    )
    if reuse:
        stats = {
            "built": False,
            "reused": True,
            "collection": COLLECTION_NAME,
            "chunk_count": len(chunks),
            "chunks_by_doc": _count_by(chunks, "source_file"),
            "chunks_by_type": _count_by(chunks, "chunk_type"),
            "citations": citation_set,
            "embedding_method": EMBEDDING_METHOD,
            "embedding_dim": int(dim),
            "corpus_fingerprint": fingerprint,
            "persist_dir": str(persist_path),
            "build_sec": round(time.time() - started, 3),
        }
        return stats

    if existing is not None:
        client.delete_collection(COLLECTION_NAME)
    collection = client.create_collection(
        name=COLLECTION_NAME,
        metadata={"hnsw:space": "cosine", "embedding_method": EMBEDDING_METHOD},
        embedding_function=None,
    )
    embedder = DeterministicHashEmbedder(dim=dim)
    ids: list[str] = []
    embeddings: list[list[float]] = []
    documents: list[str] = []
    metadatas: list[dict[str, Any]] = []
    for chunk in chunks:
        ids.append(chunk.chunk_id)
        embeddings.append(embedder.embed_document(
            citation=chunk.anchor, title=chunk.title, keywords=_chunk_keywords(chunk), body=chunk.text,
        ))
        documents.append(chunk.text)
        metadatas.append(chunk.to_chroma_metadata())
    collection.add(ids=ids, embeddings=embeddings, documents=documents, metadatas=metadatas)

    manifest_payload = {
        "manifest_version": MANIFEST_VERSION,
        "collection": COLLECTION_NAME,
        "embedding_method": EMBEDDING_METHOD,
        "embedding_dim": int(dim),
        "corpus_fingerprint": fingerprint,
        "chunk_count": len(chunks),
        "chunks_by_doc": _count_by(chunks, "source_file"),
        "chunks_by_type": _count_by(chunks, "chunk_type"),
        "citations": citation_set,
        "docs_dir": str(Path(docs_dir)),
        "built_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }
    persist_path.mkdir(parents=True, exist_ok=True)
    (persist_path / MANIFEST_NAME).write_text(
        json.dumps(manifest_payload, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    stats = {
        "built": True,
        "reused": False,
        **{k: manifest_payload[k] for k in (
            "collection", "embedding_method", "embedding_dim", "corpus_fingerprint",
            "chunk_count", "chunks_by_doc", "chunks_by_type", "citations",
        )},
        "persist_dir": str(persist_path),
        "build_sec": round(time.time() - started, 3),
    }
    return stats


def _count_by(chunks: list[KnowledgeChunk], attr: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for chunk in chunks:
        key = str(getattr(chunk, attr))
        counts[key] = counts.get(key, 0) + 1
    return counts


def _json_safe(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {str(k): _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_json_safe(v) for v in obj]
    return obj


class KnowledgeStore:
    """ChromaDB 知识库检索入口：启动时幂等构建，按 Cosine ≥ min_similarity 门槛过滤。"""

    def __init__(
        self,
        docs_dir: Optional[str | Path] = None,
        persist_dir: Optional[str | Path] = None,
        dim: int = EMBEDDING_DIM,
        ensure: bool = True,
    ):
        self.docs_dir = Path(docs_dir) if docs_dir else default_docs_dir()
        self.persist_dir = Path(persist_dir) if persist_dir else default_persist_dir()
        self.dim = int(dim)
        self.embedder = DeterministicHashEmbedder(dim=self.dim)
        self._client = None
        self._collection = None
        self.build_stats: dict[str, Any] = {}
        if ensure:
            self.ensure_index()

    def ensure_index(self, force: bool = False) -> dict[str, Any]:
        self.build_stats = build_knowledge_base(self.docs_dir, self.persist_dir, force=force, dim=self.dim)
        self._client = None
        self._collection = None
        return self.build_stats

    def _get_collection(self):
        if self._collection is None:
            self._client = _chroma_client(self.persist_dir)
            self._collection = self._client.get_collection(COLLECTION_NAME)
        return self._collection

    def count(self) -> int:
        return int(self._get_collection().count())

    def search(self, query: str, top_k: int = 5, min_similarity: float = 0.72) -> list[dict[str, Any]]:
        if not query or not str(query).strip():
            return []
        collection = self._get_collection()
        total = int(collection.count())
        if total <= 0:
            return []
        n_results = min(max(int(top_k), 1), total)
        query_vec = self.embedder.embed_query(str(query))
        res = collection.query(
            query_embeddings=[query_vec],
            n_results=n_results,
            include=["documents", "metadatas", "distances"],
        )
        results: list[dict[str, Any]] = []
        ids = res.get("ids", [[]])[0]
        docs = res.get("documents", [[]])[0]
        metas = res.get("metadatas", [[]])[0]
        dists = res.get("distances", [[]])[0]
        for i, chunk_id in enumerate(ids):
            meta = metas[i] or {}
            similarity = round(1.0 - float(dists[i]), 6)
            if similarity < float(min_similarity):
                continue
            results.append({
                "chunk_id": chunk_id,
                "citation": str(meta.get("citation", "")),
                "anchor": str(meta.get("anchor", "")),
                "title": str(meta.get("title", "")),
                "source_file": str(meta.get("source_file", "")),
                "chunk_type": str(meta.get("chunk_type", "")),
                "similarity": round(similarity, 4),
                "text": docs[i],
            })
        return results


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="T9 限源 RAG 知识库构建（ChromaDB + 离线确定性 Embedding）")
    parser.add_argument("--docs-dir", default=None, help="docs 目录（默认仓库/容器内 docs）")
    parser.add_argument("--persist-dir", default=None, help="ChromaDB 持久化目录（默认 chroma_db）")
    parser.add_argument("--force", action="store_true", help="忽略内容指纹强制重建")
    parser.add_argument("--stats-out", default=None, help="可选：输出构建统计 JSON")
    return parser


def default_docs_dir() -> Path:
    env_dir = os.getenv("DOCS_DIR")
    if env_dir:
        return Path(env_dir)
    candidates = [
        Path("/app/docs"),
        Path(__file__).resolve().parents[2] / "docs",
        Path.cwd() / "docs",
    ]
    for cand in candidates:
        if (cand / "fault_cases.md").exists():
            return cand
    return candidates[1]


def default_persist_dir() -> Path:
    env_dir = os.getenv("CHROMA_DB_DIR")
    if env_dir:
        return Path(env_dir)
    return Path(__file__).resolve().parents[2] / "chroma_db"


def main(argv: Optional[list[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    docs_dir = Path(args.docs_dir) if args.docs_dir else default_docs_dir()
    persist_dir = Path(args.persist_dir) if args.persist_dir else default_persist_dir()
    stats = build_knowledge_base(docs_dir, persist_dir, force=args.force)
    if args.stats_out:
        out_path = Path(args.stats_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(_json_safe(stats), ensure_ascii=False, indent=2), encoding="utf-8")
    summary = {k: stats[k] for k in ("built", "reused", "collection", "chunk_count", "chunks_by_doc",
                                     "embedding_method", "embedding_dim", "corpus_fingerprint", "build_sec")}
    print("[T9][KB] " + json.dumps(_json_safe(summary), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())