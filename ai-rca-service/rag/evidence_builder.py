"""T9 证据包组装：只读复用 T8 产物（TreeSHAP 归因）与数仓/元数据，不重训模型、不写数仓。

evidence 数据来源优先级：
  1) logs/t8_shap_validation.json 的 anomaly_explanations（T8 注入的 15 个异常日：直接复用 XGBoost 概率与
     TreeSHAP Top-3 / 业务维度贡献，零重算、零漂移）；
  2) 其他 dt：只读数仓分区 + PG ETL 耗时做确定性巡检（静态规则 + 历史包络偏离度），不冒充模型 SHAP，
     在 evidence 中用 anomaly_score_source / attribution_source 明确标注来源。
"""
from __future__ import annotations

import datetime as _dt
import json
import math
import os
from pathlib import Path
from typing import Any, Optional

# 错因类型 → (故障类别, 故障案例引用, 处置 SOP 引用, 检索 query)
FAULT_PROFILES: dict[str, dict[str, str]] = {
    "dup_pk": {
        "fault_type": "dup_pk", "fault_label": "主键重复", "related_case": "CASE-001", "related_sop": "SOP-002",
        "retrieval_query": "dwd_order_wide 出现重复 order_id，主键重复率超标，订单数被重复计算",
    },
    "null_col": {
        "fault_type": "null_col", "fault_label": "核心字段置空", "related_case": "CASE-002", "related_sop": "SOP-003",
        "retrieval_query": "customer_id 核心字段出现大量空值，空值率超过 0.5%",
    },
    "amt_mismatch": {
        "fault_type": "amt_mismatch", "fault_label": "金额篡改/对账失衡", "related_case": "CASE-003", "related_sop": "SOP-004",
        "retrieval_query": "payment_value 金额被篡改，跨库对账差异率超标，支付总额锚点对不上",
    },
    "mongo_missing": {
        "fault_type": "mongo_missing", "fault_label": "MongoDB 字段缺失/解析降级", "related_case": "CASE-004",
        "related_sop": "SOP-005", "retrieval_query": "MongoDB 评论 payload_json 缺失导致 review_score 解析失败兜底 -1，评分违规率升高",
    },
    "row_drop": {
        "fault_type": "row_drop", "fault_label": "分区行数骤降", "related_case": "CASE-005", "related_sop": "SOP-006",
        "retrieval_query": "dwd_order_wide 分区行数骤降 40%，相对前 7 日均值波动率超过 -20%",
    },
    "row_surge": {
        "fault_type": "row_drop", "fault_label": "分区行数异常波动", "related_case": "CASE-005", "related_sop": "SOP-006",
        "retrieval_query": "dwd_order_wide 分区行数骤增，相对前 7 日均值波动率超过 +20%",
    },
    "delay_spike": {
        "fault_type": "delay_spike", "fault_label": "履约延迟率飙升", "related_case": "CASE-006", "related_sop": "SOP-007",
        "retrieval_query": "履约延迟率飙升到 33.9%，超过 25% 红线，大量订单延迟签收",
    },
    "etl_slow": {
        "fault_type": "etl_slow", "fault_label": "ETL 全链路耗时超标", "related_case": "", "related_sop": "SOP-001",
        "retrieval_query": "全链路 ETL 耗时超过 1800 秒，单日全链路耗时严重超标",
    },
    "baseline_normal": {
        "fault_type": "baseline_normal", "fault_label": "基线正常巡检", "related_case": "", "related_sop": "",
        "retrieval_query": "六维质量健康度巡检，数据质量得分与基线正常",
    },
}

ANOMALY_TYPE_TO_PROFILE: dict[str, str] = {
    "amt_mismatch": "amt_mismatch", "subtle_amt_mismatch": "amt_mismatch",
    "null_spike": "null_col", "subtle_null": "null_col",
    "row_drop": "row_drop", "subtle_row_drop": "row_drop",
    "row_surge": "row_surge", "subtle_row_surge": "row_surge",
    "delay_spike": "delay_spike", "subtle_delay": "delay_spike",
    "etl_slow": "etl_slow", "etl_soft": "etl_slow",
}

FEATURE_TO_PROFILE: dict[str, str] = {
    "etl_duration_sec": "etl_slow",
    "null_rate": "null_col",
    "pay_diff_rate": "amt_mismatch",
    "row_count": "row_drop",
    "row_wow_ratio": "row_drop",
    "row_ma7_ratio": "row_drop",
    "delay_rate": "delay_spike",
}

FEATURE_RETRIEVAL_HINT: dict[str, str] = {
    "row_count": "dwd_order_wide 分区行数异常波动，波动率超过阈值",
    "row_wow_ratio": "dwd_order_wide 分区行数骤降或骤增，行数波动率超过阈值",
    "row_ma7_ratio": "dwd_order_wide 分区行数相对前 7 日均值波动率超标",
    "null_rate": "customer_id 核心字段出现大量空值，空值率超过 0.5%",
    "pay_diff_rate": "payment_value 金额对账差异率超标，支付总额锚点对不上",
    "delay_rate": "履约延迟率超标，大量订单延迟签收",
    "etl_duration_sec": "全链路 ETL 耗时超过 1800 秒，单日全链路耗时严重超标",
}


def _round_floats(obj: Any, digits: int = 4) -> Any:
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return round(obj, digits)
    if isinstance(obj, dict):
        return {k: _round_floats(v, digits) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_round_floats(v, digits) for v in obj]
    return obj


class EvidenceBuilder:
    """只读证据构建器（线程安全：产物加载后只读，live 计算结果带小缓存）。"""

    def __init__(
        self,
        logs_dir: str | Path,
        warehouse_root: Optional[str | Path] = None,
        allow_live: bool = True,
        max_cache: int = 32,
    ):
        self.logs_dir = Path(logs_dir)
        self.warehouse_root = Path(warehouse_root) if warehouse_root else None
        self.allow_live = bool(allow_live)
        self.max_cache = int(max_cache)
        self._live_cache: dict[str, dict[str, Any]] = {}
        self._loaded = False
        self._t8_by_dt: dict[str, dict[str, Any]] = {}
        self._injection_by_dt: dict[str, dict[str, Any]] = {}
        self._bounds: dict[str, dict[str, float]] = {}
        self._static_rules: list[dict[str, Any]] = []
        self._data_source_tag: str = "SYNTHETIC_OLIST_SCHEMA"
        self._t8_errors: list[str] = []

    # ---- lazy load of T8 artifacts -------------------------------------------------
    def _load(self) -> None:
        if self._loaded:
            return
        self._loaded = True
        try:
            shap_path = self.logs_dir / "t8_shap_validation.json"
            if shap_path.exists():
                payload = json.loads(shap_path.read_text(encoding="utf-8"))
                self._data_source_tag = payload.get("data_source_tag", self._data_source_tag)
                for ex in payload.get("anomaly_explanations", []):
                    if ex.get("dt"):
                        self._t8_by_dt[str(ex["dt"])] = ex
        except Exception as exc:  # 产物损坏时仍可走 live/降级路径
            self._t8_errors.append(f"t8_shap_validation.json: {type(exc).__name__}: {exc}")
        try:
            metrics_path = self.logs_dir / "ml_eval_metrics.json"
            if metrics_path.exists():
                payload = json.loads(metrics_path.read_text(encoding="utf-8"))
                self._data_source_tag = payload.get("data_source_tag", self._data_source_tag)
                for ev in payload.get("injection_events", []):
                    if ev.get("dt"):
                        self._injection_by_dt[str(ev["dt"])] = ev
                dataset = payload.get("dataset", {}) or {}
                transform = dataset.get("model_input_transform", {}) or {}
                self._bounds = transform.get("bounds", {}) or {}
                self._static_rules = (payload.get("static_rules", {}) or {}).get("rules", []) or []
        except Exception as exc:
            self._t8_errors.append(f"ml_eval_metrics.json: {type(exc).__name__}: {exc}")

    @property
    def t8_dts(self) -> list[str]:
        self._load()
        return sorted(self._t8_by_dt.keys())

    def anomaly_snapshot(self, dt: str) -> Optional[dict[str, Any]]:
        """趋势序列用：返回 T8 标注异常日的精简快照（无则 None）。"""
        self._load()
        ex = self._t8_by_dt.get(str(dt))
        if not ex:
            return None
        anomaly_type = str(ex.get("anomaly_type") or "unknown")
        profile_key = ANOMALY_TYPE_TO_PROFILE.get(anomaly_type, "baseline_normal")
        return {
            "anomaly_type": anomaly_type,
            "fault_label": FAULT_PROFILES.get(profile_key, FAULT_PROFILES["baseline_normal"])["fault_label"],
            "anomaly_score": round(float(ex.get("model_probability", 0.0)), 4),
            "overt": bool(ex.get("overt", True)),
        }

    def _latest_dt(self, table: str) -> Optional[str]:
        # 1) 数仓最大分区
        if self.warehouse_root is not None:
            rel = Path("dwd/dwd_order_wide") if table == "dwd_order_wide" else Path(table.replace("_", "/"))
            base = self.warehouse_root / rel
            if base.exists():
                dts = sorted(p.name[3:] for p in base.glob("dt=*"))
                if dts:
                    return dts[-1]
        # 2) T8 baseline 结束日 / T8 异常日最大值
        self._load()
        if self._bounds:
            pass  # bounds 不含 dt
        all_dts = set(self._t8_by_dt.keys())
        if all_dts:
            return max(all_dts)
        return None

    # ---- public API ---------------------------------------------------------------
    def build(self, table: str = "dwd_order_wide", dt: Optional[str] = None) -> dict[str, Any]:
        self._load()
        target_table = table or "dwd_order_wide"
        target_dt = dt or self._latest_dt(target_table)
        if not target_dt:
            raise ValueError("无法确定分析日期 dt")
        self._validate_dt(target_dt)

        # T8 的 TreeSHAP 产物只针对 dwd_order_wide 事实宽表；其他表不得借用 dwd_order_wide 的归因证据
        if target_table == "dwd_order_wide" and target_dt in self._t8_by_dt:
            return self._from_t8(target_table, target_dt)
        live = self._from_live(target_table, target_dt)
        if live is not None:
            return live
        return self._minimal(target_table, target_dt)

    @staticmethod
    def _validate_dt(dt: str) -> None:
        try:
            _dt.date.fromisoformat(str(dt))
        except ValueError as exc:
            raise ValueError(f"dt 格式非法（需 YYYY-MM-DD）：{dt}") from exc

    def _from_t8(self, table: str, dt: str) -> dict[str, Any]:
        ex = self._t8_by_dt[dt]
        inj = self._injection_by_dt.get(dt, {})
        anomaly_type = str(ex.get("anomaly_type") or inj.get("anomaly_type") or "unknown")
        profile_key = ANOMALY_TYPE_TO_PROFILE.get(anomaly_type, FEATURE_TO_PROFILE.get(str(ex.get("injected_feature")), "baseline_normal"))
        profile = FAULT_PROFILES.get(profile_key, FAULT_PROFILES["baseline_normal"])
        top3 = []
        for item in (ex.get("shap_top3") or [])[:3]:
            top3.append({
                "feature": item.get("feature"),
                "business_dimension": item.get("business_dimension"),
                "contribution": item.get("contribution"),
                "contribution_pct": item.get("contribution_pct"),
                "shap_value": item.get("shap_value"),
                "feature_value": item.get("feature_value"),
                "direction": item.get("direction"),
            })
        dims = []
        for item in (ex.get("dimension_contributions") or [])[:3]:
            dims.append({
                "business_dimension": item.get("business_dimension"),
                "contribution": item.get("contribution"),
                "contribution_pct": item.get("contribution_pct"),
                "shap_sum": item.get("shap_sum"),
                "direction": item.get("direction"),
            })
        evidence: dict[str, Any] = {
            "dt": dt,
            "table": table,
            "data_source_tag": self._data_source_tag,
            "evidence_source": "logs/t8_shap_validation.json (T8 XGBoost + TreeSHAP, read-only reuse)",
            "diagnosis_mode": "T8_MODEL_SHAP",
            "fault_type": profile["fault_type"],
            "fault_label": profile["fault_label"],
            "related_case": profile["related_case"],
            "related_sop": profile["related_sop"],
            "retrieval_query": profile["retrieval_query"],
            "anomaly_type": anomaly_type,
            "overt": bool(ex.get("overt", inj.get("overt", True))),
            "anomaly_score": round(float(ex.get("model_probability", 0.0)), 4),
            "anomaly_score_source": "t8_xgboost_model_probability",
            "attribution_source": "t8_treeshap",
            "injected_feature": ex.get("injected_feature"),
            "injection_before": inj.get("before", ex.get("before")),
            "injection_after": inj.get("after", ex.get("after")),
            "injection_description": inj.get("description", ""),
            "model_input_transform": ex.get("model_input_transform"),
            "shap_additivity_passed": bool(ex.get("additivity_passed", True)),
            "shap_additivity_error": ex.get("additivity_error"),
            "shap_top3": top3,
            "dimension_top3": dims,
            "envelope_bounds": {k: self._bounds.get(k) for k in (ex.get("injected_feature"),) if self._bounds.get(k)},
            "guardrail_note": "数值均来源于 T8 只读产物或本次 RAG 命中片段",
        }
        return _round_floats(evidence, 4)

    # ---- live scan for non-T8 dates ----------------------------------------------
    def _from_live(self, table: str, dt: str) -> Optional[dict[str, Any]]:
        if not self.allow_live or self.warehouse_root is None:
            return None
        if table != "dwd_order_wide":
            return None
        if not (self.warehouse_root / "dwd" / "dwd_order_wide").exists():
            return None
        if dt in self._live_cache:
            return self._live_cache[dt]
        try:
            frame = self._compute_live_frame(dt)
        except Exception:
            return None
        if frame is None:
            return None
        row = frame
        bounds = self._bounds
        feature_values = {
            "row_count": row.get("row_count"),
            "row_wow_ratio": row.get("row_wow_ratio"),
            "row_ma7_ratio": row.get("row_ma7_ratio"),
            "null_rate": row.get("null_rate"),
            "pay_diff_rate": row.get("pay_diff_rate"),
            "delay_rate": row.get("delay_rate"),
            "etl_duration_sec": row.get("etl_duration_sec"),
        }
        deviations: list[dict[str, Any]] = []
        for feat, value in feature_values.items():
            if value is None or feat not in bounds:
                continue
            lo = float(bounds[feat].get("min", 0.0))
            hi = float(bounds[feat].get("max", 0.0))
            v = float(value)
            if v > hi and abs(hi) > 1e-12:
                pct = (v - hi) / abs(hi)
            elif v < lo and abs(lo) > 1e-12:
                pct = (lo - v) / abs(lo)
            elif (v > hi and hi == 0) or (v < lo and lo == 0):
                pct = abs(v) * 100.0 if abs(v) > 0 else 0.0
            else:
                continue
            if pct > 0:
                deviations.append({
                    "feature": feat, "feature_value": round(v, 6),
                    "envelope_min": lo, "envelope_max": hi,
                    "deviation_pct": round(pct * 100.0, 2),
                    "direction": "above_envelope" if v > hi else "below_envelope",
                })
        deviations.sort(key=lambda d: d["deviation_pct"], reverse=True)
        rule_hits = self._eval_static_rules(feature_values)
        block_hits = [h for h in rule_hits if h["severity"] == "BLOCK"]
        warn_hits = [h for h in rule_hits if h["severity"] == "WARN"]

        if block_hits or warn_hits or deviations:
            top_feature = (deviations[0]["feature"] if deviations else rule_hits[0]["feature"])
            profile_key = FEATURE_TO_PROFILE.get(top_feature, "baseline_normal")
            anomaly_score = 0.85 if block_hits else (0.6 if warn_hits else 0.5)
            diagnosis_mode = "LIVE_RULE_AND_ENVELOPE_SCAN"
            attribution_source = "envelope_deviation_ranking (non-T8 date; not TreeSHAP)"
        else:
            profile_key = "baseline_normal"
            anomaly_score = 0.05
            diagnosis_mode = "LIVE_BASELINE_SCAN"
            attribution_source = "none (no rule hit and all features inside envelope)"
        profile = FAULT_PROFILES.get(profile_key, FAULT_PROFILES["baseline_normal"])

        shap_top3: list[dict[str, Any]] = []
        total_dev = sum(d["deviation_pct"] for d in deviations) or 1.0
        for d in deviations[:3]:
            shap_top3.append({
                "feature": d["feature"],
                "business_dimension": self._feature_dimension(d["feature"]),
                "contribution": f"{round(d['deviation_pct'] / total_dev * 100.0, 1)}%",
                "contribution_pct": round(d["deviation_pct"] / total_dev * 100.0, 4),
                "shap_value": None,
                "feature_value": d["feature_value"],
                "direction": "increases_anomaly_risk" if d["direction"] == "above_envelope" else "decreases_anomaly_risk",
            })
        dimension_top3 = self._group_dimensions(deviations)

        retrieval_query = profile["retrieval_query"]
        if profile_key == "baseline_normal":
            retrieval_query = profile["retrieval_query"]
        elif not deviations and rule_hits:
            retrieval_query = FEATURE_RETRIEVAL_HINT.get(rule_hits[0]["feature"], retrieval_query)

        evidence = {
            "dt": dt,
            "table": table,
            "data_source_tag": self._data_source_tag,
            "evidence_source": "live read-only scan: warehouse parquet + pg gov_etl_runs (dt not in T8 artifacts)",
            "diagnosis_mode": diagnosis_mode,
            "fault_type": profile["fault_type"],
            "fault_label": profile["fault_label"],
            "related_case": profile["related_case"],
            "related_sop": profile["related_sop"],
            "retrieval_query": retrieval_query,
            "anomaly_type": "none" if profile_key == "baseline_normal" else profile["fault_type"],
            "overt": bool(block_hits),
            "anomaly_score": anomaly_score,
            "anomaly_score_source": "live_rule_envelope_heuristic (non-T8 date)",
            "attribution_source": attribution_source,
            "feature_values": {k: (round(float(v), 6) if isinstance(v, (int, float)) else v) for k, v in feature_values.items()},
            "envelope_bounds": {k: bounds.get(k) for k in feature_values if bounds.get(k)},
            "deviation_ranking": deviations[:5],
            "rule_hits": rule_hits,
            "shap_top3": shap_top3,
            "dimension_top3": dimension_top3,
            "guardrail_note": "数值均来源于本次只读数仓扫描、PG 元数据或 RAG 命中片段",
        }
        evidence = _round_floats(evidence, 4)
        self._store_cache(dt, evidence)
        return evidence

    def _store_cache(self, dt: str, evidence: dict[str, Any]) -> None:
        if len(self._live_cache) >= self.max_cache:
            self._live_cache.pop(next(iter(self._live_cache)))
        self._live_cache[dt] = evidence

    def _compute_live_frame(self, dt: str) -> Optional[dict[str, Any]]:
        from ml.feature_builder import FeatureOptions, build_features  # 延迟导入，避免无 pandas 场景硬依赖

        start = (_dt.date.fromisoformat(dt) - _dt.timedelta(days=8)).isoformat()
        conn = None
        try:
            try:
                from ml.feature_builder import pg_connect
                conn = pg_connect()
            except Exception:
                conn = None
            options = FeatureOptions(
                data_root=str(self.warehouse_root),
                dt_start=start,
                dt_end=dt,
                use_pg=conn is not None,
                pg_conn=conn,
            )
            dataset = build_features(options)
            frame = dataset.frame
            if frame is None or len(frame) == 0:
                return None
            row_df = frame[frame["dt"] == dt]
            if len(row_df) == 0:
                return None
            rec = row_df.iloc[-1].to_dict()
            return rec
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def _eval_static_rules(self, values: dict[str, Any]) -> list[dict[str, Any]]:
        hits: list[dict[str, Any]] = []
        for rule in self._static_rules:
            feat = rule.get("feature")
            v = values.get(feat)
            if v is None:
                continue
            try:
                v = float(v)
            except (TypeError, ValueError):
                continue
            rid = rule.get("rule_id", "")
            desc = rule.get("desc", "")
            if "low" in rule and "high" in rule:
                if v < float(rule["low"]) or v > float(rule["high"]):
                    hits.append({"rule_id": rid, "feature": feat, "severity": rule.get("severity", "WARN"),
                                 "feature_value": v, "threshold": f"[{rule['low']}, {rule['high']}]", "detail": desc})
            elif "threshold" in rule:
                if rid == "Q-TIME-03":
                    if v > 0.25:
                        hits.append({"rule_id": "Q-TIME-07", "feature": feat, "severity": "BLOCK",
                                     "feature_value": v, "threshold": "0.25", "detail": "履约延迟率 ≤ 25%（BLOCK）"})
                    elif v > float(rule["threshold"]):
                        hits.append({"rule_id": rid, "feature": feat, "severity": rule.get("severity", "WARN"),
                                     "feature_value": v, "threshold": str(rule["threshold"]), "detail": desc})
                elif v > float(rule["threshold"]):
                    hits.append({"rule_id": rid, "feature": feat, "severity": rule.get("severity", "WARN"),
                                 "feature_value": v, "threshold": str(rule["threshold"]), "detail": desc})
        return hits

    @staticmethod
    def _feature_dimension(feature: str) -> str:
        mapping = {
            "row_count": "order_volume", "row_wow_ratio": "order_volume", "row_ma7_ratio": "order_volume",
            "null_rate": "data_completeness", "pay_diff_rate": "payment_reconciliation",
            "delay_rate": "upstream_delay", "etl_duration_sec": "upstream_delay",
            "day_of_week": "calendar_effect", "is_weekend": "calendar_effect",
        }
        return mapping.get(feature, "unknown")

    def _group_dimensions(self, deviations: list[dict[str, Any]]) -> list[dict[str, Any]]:
        agg: dict[str, float] = {}
        for d in deviations:
            dim = self._feature_dimension(d["feature"])
            agg[dim] = agg.get(dim, 0.0) + float(d["deviation_pct"])
        total = sum(agg.values()) or 1.0
        ordered = sorted(agg.items(), key=lambda kv: kv[1], reverse=True)[:3]
        return [{
            "business_dimension": dim,
            "contribution": f"{round(val / total * 100.0, 1)}%",
            "contribution_pct": round(val / total * 100.0, 4),
            "shap_sum": None,
            "direction": "increases_anomaly_risk",
        } for dim, val in ordered]

    def _minimal(self, table: str, dt: str) -> dict[str, Any]:
        profile = FAULT_PROFILES["baseline_normal"]
        return {
            "dt": dt,
            "table": table,
            "data_source_tag": self._data_source_tag,
            "evidence_source": "minimal (T8 artifacts and live warehouse scan unavailable)",
            "diagnosis_mode": "MINIMAL_EVIDENCE",
            "fault_type": "baseline_normal",
            "fault_label": profile["fault_label"],
            "related_case": "",
            "related_sop": "",
            "retrieval_query": profile["retrieval_query"],
            "anomaly_type": "none",
            "overt": False,
            "anomaly_score": 0.0,
            "anomaly_score_source": "none",
            "attribution_source": "none",
            "shap_top3": [],
            "dimension_top3": [],
            "guardrail_note": "无可用证据数值；摘要不得编造数值",
        }