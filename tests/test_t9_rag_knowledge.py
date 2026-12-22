"""T9 限源 RAG 知识库单测：切块锚点元数据、离线确定性 Embedding、ChromaDB 幂等重建、6 类故障 Top-3 检索与门槛过滤。"""
from __future__ import annotations

import json
import math
import sys
from pathlib import Path

import pytest

_REPO_ROOT = next(
    (cand for cand in (Path.cwd(), Path(__file__).resolve().parents[1])
     if (cand / "ai-rca-service" / "rag" / "knowledge_loader.py").exists()),
    Path.cwd(),
)
_RCA_ROOT = str(_REPO_ROOT / "ai-rca-service")
if _RCA_ROOT not in sys.path:
    sys.path.insert(0, _RCA_ROOT)

from rag import knowledge_loader as kl  # noqa: E402
from rag.knowledge_loader import (  # noqa: E402
    COLLECTION_NAME,
    EMBEDDING_DIM,
    DeterministicHashEmbedder,
    KnowledgeStore,
    build_knowledge_base,
    load_chunks,
)

DOCS_DIR = _REPO_ROOT / "docs"

FAULT_QUERIES = [
    ("dup_pk", "dwd_order_wide 出现重复 order_id，主键重复率超标，订单数被重复计算", "CASE-001", "SOP-002"),
    ("null_col", "customer_id 核心字段出现大量空值，空值率超过 0.5%", "CASE-002", "SOP-003"),
    ("amt_mismatch", "payment_value 金额被篡改，跨库对账差异率超标，支付总额锚点对不上", "CASE-003", "SOP-004"),
    ("mongo_missing", "MongoDB 评论 payload_json 缺失导致 review_score 解析失败兜底 -1，评分违规率升高", "CASE-004", "SOP-005"),
    ("row_drop", "dwd_order_wide 分区行数骤降 40%，相对前 7 日均值波动率超过 -20%", "CASE-005", "SOP-006"),
    ("delay_spike", "履约延迟率飙升到 33.9%，超过 25% 红线，大量订单延迟签收", "CASE-006", "SOP-007"),
]


@pytest.fixture(scope="module")
def kb_dir(tmp_path_factory) -> Path:
    return tmp_path_factory.mktemp("t9_chroma_kb")


@pytest.fixture(scope="module")
def store(kb_dir: Path) -> KnowledgeStore:
    return KnowledgeStore(docs_dir=DOCS_DIR, persist_dir=kb_dir, ensure=True)


def test_chunk_counts_and_anchor_metadata():
    chunks = load_chunks(DOCS_DIR)
    assert len(chunks) == 45
    by_type = {}
    for c in chunks:
        by_type[c.chunk_type] = by_type.get(c.chunk_type, 0) + 1
    assert by_type == {"fault_case": 6, "sop": 8, "metric": 7, "quality_rule": 19, "section": 5}

    citations = {c.citation for c in chunks}
    for i in range(1, 7):
        assert f"CASE-{i:03d}" in citations
    for i in range(1, 9):
        assert f"SOP-{i:03d}" in citations
    for i in range(1, 8):
        assert f"DOC-METRIC-{i:02d}" in citations
    for i in range(1, 20):
        assert f"DOC-QUAL-{i:02d}" in citations
    for i in range(1, 6):
        assert f"DOC-SEC-{i:02d}" in citations
    # 唯一性
    assert len(citations) == len(chunks)

    # 每个切块保留原始锚点、来源文件、文本含锚点，可直接溯源引用
    for c in chunks:
        assert c.anchor == f"[{c.citation}]"
        assert c.anchor in c.text or c.citation in c.text
        assert c.source_file.startswith("docs/")
        meta = c.to_chroma_metadata()
        assert meta["citation"] == c.citation and meta["anchor"] == c.anchor
        assert meta["chunk_type"] == c.chunk_type

    case1 = next(c for c in chunks if c.citation == "CASE-001")
    assert case1.metadata["fault_type"] == "dup_pk"
    assert "Q-UNIQ-01" in case1.metadata["rule_ids"]
    rule_chunk = next(c for c in chunks if c.citation == "DOC-QUAL-01")
    assert rule_chunk.metadata["rule_id"] == "Q-COMP-01"
    assert rule_chunk.metadata["dimension"] == "COMPLETENESS"


def test_embedding_is_deterministic_and_normalized():
    emb_a = DeterministicHashEmbedder(dim=EMBEDDING_DIM)
    emb_b = DeterministicHashEmbedder(dim=EMBEDDING_DIM)
    text = "dwd_order_wide 出现重复 order_id，主键重复率超标"
    va, vb = emb_a.embed_query(text), emb_b.embed_query(text)
    assert va == vb
    assert len(va) == EMBEDDING_DIM
    assert math.isclose(math.sqrt(sum(x * x for x in va)), 1.0, rel_tol=1e-5)
    # 不同文本产生不同向量
    assert emb_a.embed_query("完全无关的天气问题") != va


def test_kb_build_idempotent_and_manifest(kb_dir: Path):
    stats1 = build_knowledge_base(DOCS_DIR, kb_dir, force=True)
    assert stats1["built"] is True and stats1["reused"] is False
    assert stats1["chunk_count"] == 45
    assert stats1["embedding_dim"] == EMBEDDING_DIM
    assert stats1["collection"] == COLLECTION_NAME
    manifest_path = kb_dir / kl.MANIFEST_NAME
    assert manifest_path.exists()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["corpus_fingerprint"] == stats1["corpus_fingerprint"]
    assert manifest["chunk_count"] == 45

    stats2 = build_knowledge_base(DOCS_DIR, kb_dir)
    assert stats2["built"] is False and stats2["reused"] is True
    assert stats2["corpus_fingerprint"] == stats1["corpus_fingerprint"]

    stats3 = build_knowledge_base(DOCS_DIR, kb_dir, force=True)
    assert stats3["built"] is True


def test_six_fault_queries_top3_hit_and_threshold(store: KnowledgeStore):
    hits_report = []
    for fault, query, expected_case, expected_sop in FAULT_QUERIES:
        hits = store.search(query, top_k=5, min_similarity=0.72)
        assert hits, f"{fault} 未检索到任何片段"
        assert all(h["similarity"] >= 0.72 for h in hits)
        # Chroma 返回按相似度降序
        sims = [h["similarity"] for h in hits]
        assert sims == sorted(sims, reverse=True)
        top3_cits = [h["citation"] for h in hits[:3]]
        assert expected_case in top3_cits, f"{fault}: {expected_case} 未进 Top3 -> {top3_cits}"
        assert expected_sop in top3_cits, f"{fault}: {expected_sop} 未进 Top3 -> {top3_cits}"
        hits_report.append((fault, top3_cits))
    assert len(hits_report) == 6


def test_low_similarity_query_declares_no_match(store: KnowledgeStore):
    hits = store.search("今天天气怎么样，周末去哪里玩比较好", top_k=5, min_similarity=0.72)
    assert hits == []
    hits2 = store.search("请帮我写一首关于春天的诗", top_k=5, min_similarity=0.72)
    assert hits2 == []


def test_store_search_empty_query_returns_empty(store: KnowledgeStore):
    assert store.search("", top_k=5) == []
    assert store.count() == 45