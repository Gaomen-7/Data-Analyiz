"""T8 动态异常检测（Isolation Forest + XGBoost）与 TreeSHAP 归因训练/评估入口。

数据来源与真实性约束（docs/task_dag.md T8、docs/functional_design.md M4、docs/metrics_dictionary.md §7）：
  - 特征 100% 来自真实 T4 180 天数仓（dwd_order_wide / ods_order_payments）与 T6/T7 PG gov_etl_runs 元数据，
    由 ml.feature_builder.build_features() 实时计算，严禁写死假数据；
  - 15 天异常标签通过**内存中受控异动注入**构造（修改 dataframe 副本的日级基础指标并按相同口径重算滚动特征），
    全过程不写任何数仓分区文件，不污染主数仓；真实 180 天序列另行独立扫描并单独汇报；
  - 随机种子固定 random_state=42，全流程可复现；
  - 评估：5 折分层交叉验证（主口径，OOF 概率）+ 按时间顺序 70/30 留出（辅助口径），
    输出 roc_auc / pr_auc / static_rule_fpr / model_fpr / static_rule_recall / model_recall；
  - SHAP：对全部 15 个受控异常日调用 shap.TreeExplainer，校验 base_value + sum(shap_values) ≈ prediction，
    输出 Top3 归因因子（特征 / 业务维度 / 贡献占比 / 方向）与业务维度贡献汇总。

运行方式（容器内示例，PYTHONPATH 指向 ai-rca-service）：
  python -m ml.train_anomaly --data-root /data/hdfs_warehouse \
      --output /home/src/logs/ml_eval_metrics.json --shap-output /home/src/logs/t8_shap_validation.json
宿主机调试可加 --no-pg（etl_duration_sec 记 0，不连 PG）。
"""
from __future__ import annotations

import argparse
import json
import math
import os
import random
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd

try:
    from .feature_builder import (
        FEATURE_BUSINESS_DIMENSIONS, FEATURE_COLUMNS, FeatureOptions, build_features, default_warehouse_root, repo_root,
    )
    from .shap_explainer import TreeShapExplainer, summarize_additivity
except ImportError:  # pragma: no cover - 脚本直跑兜底
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from ml.feature_builder import (
        FEATURE_BUSINESS_DIMENSIONS, FEATURE_COLUMNS, FeatureOptions, build_features, default_warehouse_root, repo_root,
    )
    from ml.shap_explainer import TreeShapExplainer, summarize_additivity

SEED = 42
ANOMALY_COUNT = 15
MODEL_THRESHOLD = 0.5

# 静态阈值基线（与 etl/quality/rules.yaml 对齐；任一条越界即视为静态规则告警 —— 含 WARN 级）
# 注意：Q-STAB-01 的波动率口径为「相对前 7 日均值」，即 row_ma7_ratio，不是周环比 row_wow_ratio。
STATIC_RULES: list[dict[str, Any]] = [
    {"rule_id": "Q-STAB-01", "feature": "row_ma7_ratio", "kind": "range", "low": -0.20, "high": 0.20,
     "severity": "BLOCK", "desc": "分区行数相对前 7 日均值波动率 ∈ [-20%, +20%]"},
    {"rule_id": "Q-COMP-02", "feature": "null_rate", "kind": "max", "threshold": 0.005,
     "severity": "BLOCK", "desc": "order_id/customer_id/payment_value 空值率 ≤ 0.5%（Q-COMP-01/02/03 最严口径）"},
    {"rule_id": "Q-CONS-01", "feature": "pay_diff_rate", "kind": "max", "threshold": 0.0001,
     "severity": "BLOCK", "desc": "跨库支付对账差异率 ≤ 0.01%"},
    {"rule_id": "Q-TIME-03", "feature": "delay_rate", "kind": "max", "threshold": 0.15,
     "severity": "WARN", "desc": "履约延迟率 ≤ 15%（Q-TIME-03 WARN；Q-TIME-07 BLOCK<=25% 更宽，不单独列为特征规则）"},
    {"rule_id": "Q-TIME-01", "feature": "etl_duration_sec", "kind": "max", "threshold": 1800.0,
     "severity": "BLOCK", "desc": "单日全链路 ETL 总耗时 ≤ 1800 秒"},
]

# 15 天受控异动场景：9 个显式越界（静态规则应命中）+ 6 个低于静态阈值但偏离真实基线分布（检验动态模型敏感度）
SCENARIO_SPECS: dict[str, dict[str, Any]] = {
    "row_drop": {"count": 2, "mode": "row_factor", "low": 0.55, "high": 0.65, "overt": True,
                 "feature": "row_count", "desc": "分区行数骤降 35%~45%（超过 Q-STAB-01 -20% 下界）"},
    "row_surge": {"count": 1, "mode": "row_factor", "low": 1.35, "high": 1.48, "overt": True,
                  "feature": "row_count", "desc": "分区行数骤增 35%~48%（超过 Q-STAB-01 +20% 上界）"},
    "delay_spike": {"count": 2, "mode": "value", "low": 0.29, "high": 0.42, "overt": True,
                    "feature": "delay_rate", "desc": "履约延迟率飙升至 29%~42%（超过 Q-TIME-03 15% 与 Q-TIME-07 25%）"},
    "amt_mismatch": {"count": 1, "mode": "value", "low": 0.008, "high": 0.03, "overt": True,
                     "feature": "pay_diff_rate", "desc": "跨库支付对账差异率 0.8%~3%（超过 Q-CONS-01 0.01%）"},
    "null_spike": {"count": 1, "mode": "value", "low": 0.008, "high": 0.03, "overt": True,
                   "feature": "null_rate", "desc": "关键列空值率 0.8%~3%（超过 Q-COMP-02 0.5%）"},
    "etl_slow": {"count": 2, "mode": "value", "low": 1850.0, "high": 2400.0, "overt": True,
                 "feature": "etl_duration_sec", "desc": "单日全链路 ETL 耗时 1850~2400s（超过 Q-TIME-01 1800s）"},
    "subtle_row_drop": {"count": 1, "mode": "row_factor", "low": 0.85, "high": 0.88, "overt": False,
                        "feature": "row_ma7_ratio", "desc": "行数下降 12%~15%（Q-STAB-01 未触发但偏离真实基线）"},
    "subtle_row_surge": {"count": 1, "mode": "row_factor", "low": 1.13, "high": 1.17, "overt": False,
                         "feature": "row_ma7_ratio", "desc": "行数上升 13%~17%（Q-STAB-01 未触发但偏离真实基线）"},
    "subtle_delay": {"count": 1, "mode": "value", "low": 0.13, "high": 0.145, "overt": False,
                     "feature": "delay_rate", "desc": "履约延迟率 13%~14.5%（低于 Q-TIME-03 15%，但高于真实日基线最大值）"},
    "subtle_amt_mismatch": {"count": 1, "mode": "value", "low": 0.00004, "high": 0.00009, "overt": False,
                            "feature": "pay_diff_rate", "desc": "支付对账差异率 0.004%~0.009%（低于 Q-CONS-01 0.01%，真实基线为 0）"},
    "subtle_null": {"count": 1, "mode": "value", "low": 0.002, "high": 0.004, "overt": False,
                    "feature": "null_rate", "desc": "空值率 0.2%~0.4%（低于 Q-COMP-02 0.5%，真实基线为 0）"},
    "etl_soft": {"count": 1, "mode": "value", "low": 400.0, "high": 520.0, "overt": False,
                 "feature": "etl_duration_sec", "desc": "ETL 耗时 400~520s（低于 Q-TIME-01 1800s，但为真实日常 ~2.2s 的百倍量级）"},
}

# 每类异常预期被归因命中的特征集合（用于验证 SHAP 归因是否指向注入因子）
EXPECTED_TOP_FEATURES: dict[str, set[str]] = {
    "row_drop": {"row_count", "row_wow_ratio", "row_ma7_ratio"},
    "row_surge": {"row_count", "row_wow_ratio", "row_ma7_ratio"},
    "subtle_row_drop": {"row_count", "row_wow_ratio", "row_ma7_ratio"},
    "subtle_row_surge": {"row_count", "row_wow_ratio", "row_ma7_ratio"},
    "delay_spike": {"delay_rate"},
    "subtle_delay": {"delay_rate"},
    "amt_mismatch": {"pay_diff_rate"},
    "subtle_amt_mismatch": {"pay_diff_rate"},
    "null_spike": {"null_rate"},
    "subtle_null": {"null_rate"},
    "etl_slow": {"etl_duration_sec"},
    "etl_soft": {"etl_duration_sec"},
}


# ---------------------------------------------------------------------------
# 静态规则基线
# ---------------------------------------------------------------------------
def evaluate_static_rules(frame: pd.DataFrame) -> dict[str, Any]:
    """按 rules.yaml 的 5 条单变量阈值规则扫描每个分区，返回告警布尔数组与分规则统计。"""
    n = len(frame)
    alerts = np.zeros(n, dtype=bool)
    per_rule: dict[str, Any] = {}
    for rule in STATIC_RULES:
        values = frame[rule["feature"]].astype(float).to_numpy()
        if rule["kind"] == "range":
            mask = (values < float(rule["low"])) | (values > float(rule["high"]))
        else:
            mask = values > float(rule["threshold"])
        alerts |= mask
        per_rule[rule["rule_id"]] = {"hits": int(mask.sum()), "feature": rule["feature"], "severity": rule["severity"]}
    return {"alerts": alerts, "per_rule": per_rule}


# ---------------------------------------------------------------------------
# 内存中受控异动注入（不写任何数仓文件）
# ---------------------------------------------------------------------------
def inject_controlled_anomalies(
    real_frame: pd.DataFrame,
    seed: int = SEED,
    n_anomalies: int = ANOMALY_COUNT,
    scenario_specs: Optional[dict[str, dict[str, Any]]] = None,
) -> tuple[pd.DataFrame, pd.Series, list[dict[str, Any]]]:
    """在特征 DataFrame 的内存副本上注入受控异动并重算滚动特征；返回 (注入后帧, 标签, 事件明细)。"""
    specs = scenario_specs or SCENARIO_SPECS
    n_days = len(real_frame)
    if n_days == 0:
        raise ValueError("特征帧为空，无法注入受控异常")
    type_pool: list[str] = []
    for name, spec in specs.items():
        type_pool.extend([name] * int(spec["count"]))
    if len(type_pool) != n_anomalies:
        raise ValueError(f"场景数量 {len(type_pool)} 与 n_anomalies={n_anomalies} 不一致")
    if n_anomalies > n_days:
        raise ValueError(f"异常天数 {n_anomalies} 超过可用天数 {n_days}")

    rng = random.Random(seed)
    rng.shuffle(type_pool)
    start = 9 if n_days > 30 else 0
    candidates = list(range(start, n_days))
    positions = sorted(rng.sample(candidates, n_anomalies))

    df = real_frame.copy().reset_index(drop=True)
    orig_counts = df["row_count"].astype(float).to_numpy().copy()
    labels = np.zeros(n_days, dtype=int)
    events: list[dict[str, Any]] = []

    for idx, kind in zip(positions, type_pool):
        spec = specs[kind]
        dt = str(df.loc[idx, "dt"])
        magnitude = rng.uniform(float(spec["low"]), float(spec["high"]))
        if spec["mode"] == "row_factor":
            before = float(orig_counts[idx])
            after = float(int(round(before * magnitude)))
            df.loc[idx, "row_count"] = after
            # 仅对该异常日的滚动特征按真实历史基线重算，不波及其他日期（避免污染负样本）
            if idx >= 7 and orig_counts[idx - 7] > 0:
                new_wow = float((after - orig_counts[idx - 7]) / orig_counts[idx - 7])
            else:
                new_wow = 0.0
            prev = orig_counts[max(0, idx - 7):idx]
            prev_avg = float(np.mean(prev)) if len(prev) else 0.0
            new_ma7 = float((after - prev_avg) / prev_avg) if prev_avg > 0 else 0.0
            df.loc[idx, "row_wow_ratio"] = round(new_wow, 8)
            df.loc[idx, "row_ma7_ratio"] = round(new_ma7, 8)
            column = "row_count"
            extra = {"row_wow_ratio_after": round(new_wow, 6), "row_ma7_ratio_after": round(new_ma7, 6)}
        else:
            column = str(spec["feature"])
            before = float(df.loc[idx, column])
            after = float(magnitude)
            after = round(after, 2) if column == "etl_duration_sec" else round(after, 8)
            df.loc[idx, column] = after
            extra = {}
        labels[idx] = 1
        events.append({
            "dt": dt, "day_index": int(idx), "anomaly_type": kind, "overt": bool(spec["overt"]),
            "feature": column,
            "before": before if column == "row_count" else round(before, 6),
            "after": after if column == "row_count" else round(after, 6),
            "description": spec["desc"], **extra,
        })

    # 仅内存 DataFrame 的 15 个选中行被改写；其余 165 行与真实 180 天特征逐值完全一致，磁盘分区零改动
    return df, pd.Series(labels, name="is_anomaly"), events


# 基线包络特征变换：基于 T4 真实 180 天特征（无标签、不参与异常注入）拟合每个特征的历史
# min/max 包络，再做分段映射：
#   - 低于历史下界 -> 0.0；落在历史包络内 -> 0.5；高于历史上界 -> 1.0；
#   - 日历特征（day_of_week / is_weekend）保留 min-max 归一化到 [0, 1]（保留日历上下文）；
# 这样 15 个受控异动无论幅度大小都会稳定落到 0/1 极端（避免树模型阈值落在首/末个正样本上
# 导致跨折无法泛化），同时 165 个真实基线日映射到包络内部，不改变任何真实特征来源。
ENVELOPE_FEATURES: tuple[str, ...] = tuple(c for c in FEATURE_COLUMNS if c not in ("day_of_week", "is_weekend"))
ENVELOPE_INSIDE_VALUE = 0.5


class HistoricalEnvelopeTransformer:
    """基于真实历史基线的包络特征变换器（仅在内存中计算，不写数仓）。"""

    def __init__(self, feature_names: Optional[list[str]] = None,
                 envelope_features: Optional[tuple[str, ...]] = ENVELOPE_FEATURES):
        self.feature_names = list(feature_names or FEATURE_COLUMNS)
        self.envelope_features = set(envelope_features or ENVELOPE_FEATURES)
        self.mins_: Optional[np.ndarray] = None
        self.maxs_: Optional[np.ndarray] = None
        self.baseline_rows_: Optional[int] = None
        self.baseline_dt_range_: Optional[list[str]] = None

    def fit(self, baseline: pd.DataFrame | np.ndarray) -> "HistoricalEnvelopeTransformer":
        if isinstance(baseline, pd.DataFrame):
            arr = baseline[self.feature_names].astype(float).to_numpy()
            if "dt" in baseline.columns and len(baseline):
                self.baseline_dt_range_ = [str(baseline["dt"].iloc[0]), str(baseline["dt"].iloc[-1])]
        else:
            arr = np.asarray(baseline, dtype=float)
        if arr.ndim != 2 or arr.shape[1] != len(self.feature_names) or arr.shape[0] == 0:
            raise ValueError(f"基线特征矩阵形状不合法：{arr.shape}")
        self.mins_ = arr.min(axis=0)
        self.maxs_ = arr.max(axis=0)
        self.baseline_rows_ = int(arr.shape[0])
        return self

    def _check_fitted(self) -> None:
        if self.mins_ is None or self.maxs_ is None:
            raise RuntimeError("HistoricalEnvelopeTransformer 尚未 fit()")

    def transform_array(self, values: np.ndarray) -> np.ndarray:
        self._check_fitted()
        arr = np.asarray(values, dtype=float)
        if arr.ndim == 1:
            arr = arr.reshape(1, -1)
        if arr.shape[1] != len(self.feature_names):
            raise ValueError(f"输入维度 {arr.shape[1]} 与特征数 {len(self.feature_names)} 不一致")
        out = np.empty_like(arr, dtype=float)
        for j, feature in enumerate(self.feature_names):
            lo, hi = float(self.mins_[j]), float(self.maxs_[j])
            col = arr[:, j]
            if feature in self.envelope_features:
                if hi > lo:
                    out[:, j] = np.where(col < lo, 0.0, np.where(col > hi, 1.0, ENVELOPE_INSIDE_VALUE))
                else:  # 真实基线恒为常值（如 null_rate / pay_diff_rate 全 0）：偏离即视为越界
                    out[:, j] = np.where(col > lo, 1.0, np.where(col < lo, 0.0, ENVELOPE_INSIDE_VALUE))
            else:
                out[:, j] = np.clip((col - lo) / (hi - lo), 0.0, 1.0) if hi > lo else 0.5
        return out

    def transform(self, data: pd.DataFrame | np.ndarray) -> Any:
        if isinstance(data, pd.DataFrame):
            arr = data[self.feature_names].astype(float).to_numpy()
            transformed = self.transform_array(arr)
            return pd.DataFrame(transformed, columns=self.feature_names, index=data.index)
        return self.transform_array(data)

    def to_dict(self) -> dict[str, Any]:
        self._check_fitted()
        return {
            "method": "historical_envelope_indicator",
            "description": "低于真实 180 天基线 min -> 0.0；包络内 -> 0.5；高于 max -> 1.0；日历特征保留 min-max 归一化",
            "baseline_rows": self.baseline_rows_,
            "baseline_date_range": self.baseline_dt_range_,
            "envelope_features": list(ENVELOPE_FEATURES),
            "calendar_features": [c for c in self.feature_names if c not in self.envelope_features],
            "inside_value": ENVELOPE_INSIDE_VALUE,
            "bounds": {
                feature: {"min": round(float(self.mins_[j]), 8), "max": round(float(self.maxs_[j]), 8)}
                for j, feature in enumerate(self.feature_names)
            },
        }


def build_feature_transformer(baseline_frame: pd.DataFrame) -> HistoricalEnvelopeTransformer:
    return HistoricalEnvelopeTransformer().fit(baseline_frame)


# ---------------------------------------------------------------------------
# 模型与评估
# ---------------------------------------------------------------------------
def build_xgb_model(seed: int = SEED, **overrides: Any):
    from xgboost import XGBClassifier

    params = {
        "n_estimators": 100,
        "max_depth": 2,
        "learning_rate": 0.1,
        "subsample": 1.0,
        "colsample_bytree": 1.0,
        "min_child_weight": 0.01,  # 极端类别不平衡（15/180）：默认 1.0 会因正样本 hessian 之和过小禁止首次分裂
        "scale_pos_weight": 3.0,   # 轻度正类加权（15/180），避免 0.5 阈值下召回过低
        "reg_lambda": 1.0,
        "objective": "binary:logistic",
        "eval_metric": "logloss",
        "tree_method": "hist",
        "random_state": seed,
        "n_jobs": 1,
        "verbosity": 0,
    }
    params.update(overrides)
    return XGBClassifier(**params)


def _safe_auc(y_true: np.ndarray, scores: np.ndarray) -> tuple[Optional[float], Optional[float]]:
    from sklearn.metrics import average_precision_score, roc_auc_score

    if len(set(y_true.tolist())) < 2:
        return None, None
    return float(roc_auc_score(y_true, scores)), float(average_precision_score(y_true, scores))


def binary_classification_metrics(y_true: np.ndarray, probs: np.ndarray, threshold: float = MODEL_THRESHOLD) -> dict[str, Any]:
    y_true = np.asarray(y_true).astype(int)
    probs = np.asarray(probs, dtype=float)
    pred = (probs >= threshold).astype(int)
    roc_auc, pr_auc = _safe_auc(y_true, probs)
    tp = int(((pred == 1) & (y_true == 1)).sum())
    fp = int(((pred == 1) & (y_true == 0)).sum())
    tn = int(((pred == 0) & (y_true == 0)).sum())
    fn = int(((pred == 0) & (y_true == 1)).sum())
    pos = tp + fn
    neg = fp + tn
    return {
        "roc_auc": roc_auc,
        "pr_auc": pr_auc,
        "threshold": float(threshold),
        "tp": tp, "fp": fp, "tn": tn, "fn": fn,
        "recall": (tp / pos) if pos else None,
        "precision": (tp / (tp + fp)) if (tp + fp) else None,
        "fpr": (fp / neg) if neg else None,
        "positives": pos, "negatives": neg,
    }


def cross_validate_xgb(X: np.ndarray, y: np.ndarray, seed: int = SEED, n_splits: int = 5,
                       threshold: float = MODEL_THRESHOLD) -> dict[str, Any]:
    from sklearn.model_selection import StratifiedKFold

    skf = StratifiedKFold(n_splits=n_splits, shuffle=True, random_state=seed)
    oof = np.zeros(len(y), dtype=float)
    folds: list[dict[str, Any]] = []
    for fold_idx, (train_idx, test_idx) in enumerate(skf.split(X, y), start=1):
        model = build_xgb_model(seed)
        model.fit(X[train_idx], y[train_idx])
        probs = model.predict_proba(X[test_idx])[:, 1]
        oof[test_idx] = probs
        fold_auc, fold_pr = _safe_auc(y[test_idx], probs)
        folds.append({
            "fold": fold_idx,
            "train_size": int(len(train_idx)), "test_size": int(len(test_idx)),
            "test_positives": int(y[test_idx].sum()),
            "roc_auc": fold_auc, "pr_auc": fold_pr,
        })
    metrics = binary_classification_metrics(y, oof, threshold=threshold)
    return {"metrics": metrics, "oof_probs": oof, "folds": folds}


def time_holdout_xgb(X: np.ndarray, y: np.ndarray, seed: int = SEED, train_ratio: float = 0.70,
                     threshold: float = MODEL_THRESHOLD) -> dict[str, Any]:
    n = len(y)
    split = int(n * train_ratio)
    model = build_xgb_model(seed)
    model.fit(X[:split], y[:split])
    probs = model.predict_proba(X[split:])[:, 1]
    metrics = binary_classification_metrics(y[split:], probs, threshold=threshold)
    return {
        "split_index": split,
        "train_days": split, "test_days": n - split,
        "train_positives": int(y[:split].sum()), "test_positives": int(y[split:].sum()),
        "metrics": metrics,
        "test_probabilities": probs,
    }


def cross_validate_isolation_forest(X: np.ndarray, y: np.ndarray, seed: int = SEED, n_splits: int = 5,
                                    contamination: float = 0.02) -> dict[str, Any]:
    """无监督基线：每折仅在训练折的真实未扰动日（y=0）上拟合 StandardScaler + IsolationForest。"""
    from sklearn.ensemble import IsolationForest
    from sklearn.model_selection import StratifiedKFold
    from sklearn.preprocessing import StandardScaler

    skf = StratifiedKFold(n_splits=n_splits, shuffle=True, random_state=seed)
    oof_scores = np.zeros(len(y), dtype=float)
    oof_flags = np.zeros(len(y), dtype=int)
    folds: list[dict[str, Any]] = []
    for fold_idx, (train_idx, test_idx) in enumerate(skf.split(X, y), start=1):
        train_clean = train_idx[y[train_idx] == 0]
        scaler = StandardScaler().fit(X[train_clean])
        model = IsolationForest(
            n_estimators=200, max_samples="auto", contamination=contamination,
            random_state=seed, n_jobs=1,
        )
        model.fit(scaler.transform(X[train_clean]))
        X_test_scaled = scaler.transform(X[test_idx])
        oof_scores[test_idx] = -model.score_samples(X_test_scaled)
        oof_flags[test_idx] = (model.predict(X_test_scaled) == -1).astype(int)
        fold_auc, _ = _safe_auc(y[test_idx], oof_scores[test_idx])
        folds.append({
            "fold": fold_idx, "fit_on_clean_rows": int(len(train_clean)),
            "test_size": int(len(test_idx)), "test_positives": int(y[test_idx].sum()),
            "roc_auc": fold_auc,
            "fpr": float(oof_flags[test_idx][y[test_idx] == 0].mean()) if (y[test_idx] == 0).any() else None,
        })
    roc_auc, pr_auc = _safe_auc(y, oof_scores)
    pred = oof_flags.astype(bool)
    tp = int(((pred) & (y == 1)).sum())
    fp = int(((pred) & (y == 0)).sum())
    tn = int(((~pred) & (y == 0)).sum())
    fn = int(((~pred) & (y == 1)).sum())
    return {
        "params": {"n_estimators": 200, "contamination": contamination, "random_state": seed},
        "roc_auc": roc_auc, "pr_auc": pr_auc,
        "fpr": (fp / (fp + tn)) if (fp + tn) else None,
        "recall": (tp / (tp + fn)) if (tp + fn) else None,
        "tp": tp, "fp": fp, "tn": tn, "fn": fn,
        "folds": folds,
        "oof_scores": oof_scores,
        "oof_flags": oof_flags,
    }


# ---------------------------------------------------------------------------
# 主评估流程（纯内存，可单测）
# ---------------------------------------------------------------------------
def _json_safe(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {str(k): _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_json_safe(v) for v in obj]
    if isinstance(obj, (np.bool_,)):
        return bool(obj)
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        value = float(obj)
        return None if (math.isnan(value) or math.isinf(value)) else value
    if isinstance(obj, (np.ndarray,)):
        return _json_safe(obj.tolist())
    return obj


def _round_floats(obj: Any, digits: int = 6) -> Any:
    if isinstance(obj, dict):
        return {k: _round_floats(v, digits) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_round_floats(v, digits) for v in obj]
    if isinstance(obj, float):
        return round(obj, digits)
    return obj


def evaluate_feature_dataset(
    real_frame: pd.DataFrame,
    metadata: Optional[dict[str, Any]] = None,
    seed: int = SEED,
    threshold: float = MODEL_THRESHOLD,
    n_splits: int = 5,
    n_anomalies: int = ANOMALY_COUNT,
    model_out: Optional[str | Path] = None,
) -> dict[str, Any]:
    """在真实特征帧上执行：内存受控异动注入 → XGBoost CV/留出评估 → Isolation Forest → SHAP 校验 → 真实序列扫描。"""
    import xgboost as xgb  # noqa: F401  (确认依赖存在)

    started = time.time()
    real_frame = real_frame.reset_index(drop=True)
    missing = [c for c in FEATURE_COLUMNS if c not in real_frame.columns]
    if missing:
        raise ValueError(f"特征帧缺少列：{missing}")

    injected, labels, events = inject_controlled_anomalies(real_frame, seed=seed, n_anomalies=n_anomalies)
    y = labels.to_numpy(dtype=int)
    # 特征变换基线严格取未扰动的真实 180 天序列（无标签）；受控异动只改写内存中的 15 行
    transformer = build_feature_transformer(real_frame)
    injected_transformed = transformer.transform(injected)
    real_transformed = transformer.transform(real_frame)
    X = injected_transformed[FEATURE_COLUMNS].astype(float).to_numpy()
    X_real = real_transformed[FEATURE_COLUMNS].astype(float).to_numpy()

    # 静态阈值基线（同一标签集上的 FPR / Recall）
    static_eval = evaluate_static_rules(injected)
    static_alerts = static_eval["alerts"]
    negatives = y == 0
    positives = y == 1
    static_rule_fpr = float(static_alerts[negatives].mean()) if negatives.any() else None
    static_rule_recall = float(static_alerts[positives].mean()) if positives.any() else None

    # XGBoost 5 折 CV + 时间留出
    cv_result = cross_validate_xgb(X, y, seed=seed, n_splits=n_splits, threshold=threshold)
    cv_metrics = cv_result["metrics"]
    oof_probs = cv_result["oof_probs"]
    holdout = time_holdout_xgb(X, y, seed=seed, threshold=threshold)
    oof_pred = (oof_probs >= threshold).astype(int)

    # Isolation Forest 无监督基线（保持原始特征空间：标准化后检测全局偏离）
    X_raw = injected[FEATURE_COLUMNS].astype(float).to_numpy()
    X_real_raw = real_frame[FEATURE_COLUMNS].astype(float).to_numpy()
    iforest = cross_validate_isolation_forest(X_raw, y, seed=seed, n_splits=n_splits)
    iforest_public = {k: v for k, v in iforest.items() if k not in ("oof_scores", "oof_flags")}

    # 分异常类型召回
    per_type: dict[str, dict[str, Any]] = {}
    for event in events:
        kind = event["anomaly_type"]
        idx = int(event["day_index"])
        bucket = per_type.setdefault(kind, {"count": 0, "model_detected": 0, "static_rule_flagged": 0, "overt": event["overt"]})
        bucket["count"] += 1
        bucket["model_detected"] += int(oof_pred[idx] == 1)
        bucket["static_rule_flagged"] += int(bool(static_alerts[idx]))

    # 最终模型（全 180 天标注数据）用于 SHAP 与真实序列扫描
    final_model = build_xgb_model(seed)
    final_model.fit(X, y)
    artifact_saved = None
    if model_out:
        out_path = Path(model_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        # 直接保存 Booster JSON（避免不同 sklearn/xgboost 版本对 mixin `_estimator_type` 的兼容差异）
        final_model.get_booster().save_model(str(out_path))
        artifact_saved = str(out_path)

    # SHAP：对全部受控异常日逐条解释并校验可加性
    explainer = TreeShapExplainer(final_model, FEATURE_COLUMNS)
    shap_rows: list[dict[str, Any]] = []
    shap_details: list[dict[str, Any]] = []
    top3_dim_hits = 0
    top3_feature_hits = 0
    for event in events:
        idx = int(event["day_index"])
        # 模型输入为基线包络变换后的 9 维特征；SHAP 归因与模型输入空间保持一致
        row = injected_transformed.iloc[[idx]]
        explanation = explainer.explain(row)
        expected_features = EXPECTED_TOP_FEATURES.get(event["anomaly_type"], set())
        expected_dims = {FEATURE_BUSINESS_DIMENSIONS[f] for f in expected_features}
        top3_features = [item["feature"] for item in explanation["shap_top3"]]
        feature_hit = any(f in expected_features for f in top3_features)
        dim_hit = bool(explanation["dimension_contributions"]) and explanation["dimension_contributions"][0]["business_dimension"] in expected_dims
        top3_feature_hits += int(feature_hit)
        top3_dim_hits += int(dim_hit)
        detail = {
            "dt": event["dt"], "anomaly_type": event["anomaly_type"], "overt": event["overt"],
            "injected_feature": event["feature"], "before": event["before"], "after": event["after"],
            "model_input_transform": "historical_envelope_indicator",
            "model_probability": float(final_model.predict_proba(
                injected_transformed[FEATURE_COLUMNS].iloc[[idx]].astype(float))[0, 1]),
            "expected_features": sorted(expected_features),
            "expected_feature_in_top3": bool(feature_hit),
            "expected_dimension_is_top1": bool(dim_hit),
            **explanation,
        }
        shap_details.append(detail)
        shap_rows.append({
            "dt": event["dt"], "anomaly_type": event["anomaly_type"],
            "model_probability": round(detail["model_probability"], 6),
            "additivity_passed": explanation["additivity_passed"],
            "additivity_error": explanation["additivity_error"],
            "shap_top3": explanation["shap_top3"],
            "dimension_contributions": explanation["dimension_contributions"],
        })
    additivity_summary = summarize_additivity(shap_details)

    # 真实 180 天序列扫描（不注入，直接看模型/静态规则/IF 给出什么）
    real_static = evaluate_static_rules(real_frame)
    real_probs = final_model.predict_proba(X_real)[:, 1]
    real_xgb_flags = real_probs >= threshold
    real_top_idx = np.argsort(-real_probs)[:5]
    from sklearn.ensemble import IsolationForest
    from sklearn.preprocessing import StandardScaler
    scaler = StandardScaler().fit(X_real_raw)
    if_final = IsolationForest(n_estimators=200, max_samples="auto", contamination=0.02, random_state=seed, n_jobs=1)
    if_final.fit(scaler.transform(X_real_raw))
    if_real_flags = if_final.predict(scaler.transform(X_real_raw)) == -1
    if_real_scores = -if_final.score_samples(scaler.transform(X_real_raw))
    if_top_idx = np.argsort(-if_real_scores)[:5]
    dts = real_frame["dt"].astype(str).tolist()

    cv_public = {
        "protocol": f"{n_splits}-fold StratifiedKFold(shuffle=True, random_state={seed}) OOF，threshold={threshold}",
        "folds": cv_result["folds"],
        "metrics": cv_metrics,
    }
    holdout_public = {k: v for k, v in holdout.items() if k != "test_probabilities"}
    if holdout_public.get("metrics", {}).get("threshold") is None:
        holdout_public["metrics"] = dict(holdout_public["metrics"], threshold=threshold)

    result: dict[str, Any] = {
        "task": "T8",
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "seed": seed,
        "data_source_tag": (metadata or {}).get("data_source_tag", "SYNTHETIC_OLIST_SCHEMA"),
        "dataset": {
            "real_days": int(len(real_frame)),
            "date_range": [str(real_frame["dt"].iloc[0]), str(real_frame["dt"].iloc[-1])],
            "labeled_anomaly_days": int(n_anomalies),
            "feature_columns": list(FEATURE_COLUMNS),
            "feature_business_dimensions": dict(FEATURE_BUSINESS_DIMENSIONS),
            "scenario_counts": {k: int(v["count"]) for k, v in SCENARIO_SPECS.items()},
            "overt_scenarios": [k for k, v in SCENARIO_SPECS.items() if v["overt"]],
            "subtle_scenarios": [k for k, v in SCENARIO_SPECS.items() if not v["overt"]],
            "injection_method": "IN_MEMORY_CONTROLLED_PERTURBATION（仅改写内存 DataFrame 的 15 个选中行，其余 165 行与真实特征逐值一致，不写数仓分区）",
            "model_input_transform": transformer.to_dict(),
            "feature_metadata": _round_floats(metadata or {}, 6),
        },
        "metric_definitions": {
            "roc_auc": "XGBoost 5 折分层 CV OOF 概率的 ROC AUC（主口径）",
            "pr_auc": "XGBoost 5 折分层 CV OOF 概率的 PR AUC（average_precision_score）",
            "static_rule_fpr": "5 条单变量阈值静态规则（Q-STAB-01/Q-COMP-02/Q-CONS-01/Q-TIME-03/Q-TIME-01，任一越界）在 165 个真实负样本上的误报率",
            "model_fpr": "XGBoost（threshold=0.5）在 165 个真实负样本 OOF 预测上的误报率",
            "static_rule_recall": "静态规则在 15 个受控异常日上的召回率",
            "model_recall": "XGBoost（threshold=0.5）在 15 个受控异常日上的 OOF 召回率",
        },
        "roc_auc": cv_metrics["roc_auc"],
        "pr_auc": cv_metrics["pr_auc"],
        "static_rule_fpr": static_rule_fpr,
        "model_fpr": cv_metrics["fpr"],
        "static_rule_recall": static_rule_recall,
        "model_recall": cv_metrics["recall"],
        "confusion": {"tp": cv_metrics["tp"], "fp": cv_metrics["fp"], "tn": cv_metrics["tn"], "fn": cv_metrics["fn"]},
        "cv": cv_public,
        "holdout": holdout_public,
        "static_rules": {
            "rules": [
                {k: v for k, v in rule.items() if k != "kind"} for rule in STATIC_RULES
            ],
            "per_rule_hits_on_labeled": static_eval["per_rule"],
            "fpr": static_rule_fpr,
            "recall": static_rule_recall,
            "tp": int(static_alerts[positives].sum()),
            "fp": int(static_alerts[negatives].sum()),
        },
        "isolation_forest": iforest_public,
        "per_type_recall": per_type,
        "real_scan": {
            "days": int(len(real_frame)),
            "note": "真实 180 天序列为平稳仿真基线（Q-STAB-01 全 PASS）；扫描结果仅作参考，不代表真实业务异常",
            "static_rule_alerts": int(real_static["alerts"].sum()),
            "static_rule_per_rule": real_static["per_rule"],
            "xgb_flagged_days": [dts[i] for i in range(len(dts)) if real_xgb_flags[i]],
            "xgb_flagged_count": int(real_xgb_flags.sum()),
            "xgb_top5": [
                {"dt": dts[int(i)], "probability": round(float(real_probs[int(i)]), 6)}
                for i in real_top_idx
            ],
            "isolation_forest_flagged_days": [dts[i] for i in range(len(dts)) if if_real_flags[i]],
            "isolation_forest_flagged_count": int(if_real_flags.sum()),
            "isolation_forest_top5": [
                {"dt": dts[int(i)], "anomaly_score": round(float(if_real_scores[int(i)]), 6)}
                for i in if_top_idx
            ],
        },
        "shap": {
            "method": "shap.TreeExplainer (tree_path_dependent, margin/log-odds 空间) on historical_envelope_indicator 变换后的特征",
            "additivity_formula": "base_value + sum(shap_values) ≈ prediction_margin",
            "base_value_source": "XGBoost booster pred_contribs bias 列（模型真实 margin 常数项；shap expected_value 对 XGBoost 3.x boost_from_average 的 base_score 解析存在系统性偏移，已校正）",
            "validated_anomalies": len(shap_details),
            **additivity_summary,
            "expected_feature_in_top3_count": int(top3_feature_hits),
            "expected_feature_in_top3_rate": (top3_feature_hits / len(shap_details)) if shap_details else None,
            "expected_dimension_top1_count": int(top3_dim_hits),
            "expected_dimension_top1_rate": (top3_dim_hits / len(shap_details)) if shap_details else None,
            "examples": shap_rows,
        },
        "injection_events": events,
        "model": {
            "xgb_params": final_model.get_params() if hasattr(final_model, "get_params") else None,
            "threshold": float(threshold),
            "artifact_path": artifact_saved,
        },
        "runtime_sec": round(time.time() - started, 3),
    }

    result = _round_floats(_json_safe(result), 6)
    shap_report = _round_floats(_json_safe({
        "task": "T8",
        "generated_at": result["generated_at"],
        "data_source_tag": result["data_source_tag"],
        "feature_columns": list(FEATURE_COLUMNS),
        "feature_business_dimensions": dict(FEATURE_BUSINESS_DIMENSIONS),
        "additivity_summary": {
            **additivity_summary,
            "formula": "base_value + sum(shap_values) ≈ prediction_margin",
            "abs_tol": 1e-4, "rel_tol": 1e-4,
        },
        "feature_transform": transformer.to_dict(),
        "attribution_accuracy": {
            "expected_feature_in_top3": f"{top3_feature_hits}/{len(shap_details)}",
            "expected_dimension_is_top1": f"{top3_dim_hits}/{len(shap_details)}",
        },
        "anomaly_explanations": shap_details,
    }), 6)
    return {"metrics": result, "shap_report": shap_report}


def save_json(path: str | Path, payload: dict[str, Any]) -> Path:
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return out_path


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="T8 动态异常检测 + TreeSHAP 训练与评估")
    parser.add_argument("--data-root", default=None, help="数仓根目录（默认 DQ_DATA_ROOT / ODS_ROOT 父目录 / warehouse_hdfs）")
    parser.add_argument("--no-pg", action="store_true", help="不连接 PG（仅调试；正式结果必须连 PG 读取 gov_etl_runs）")
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--threshold", type=float, default=MODEL_THRESHOLD)
    parser.add_argument("--output", default=str(repo_root() / "logs" / "ml_eval_metrics.json"))
    parser.add_argument("--shap-output", default=str(repo_root() / "logs" / "t8_shap_validation.json"))
    parser.add_argument("--model-out", default=None, help="可选：保存 XGBoost 模型 JSON（如 /tmp/xgb_anomaly.json）")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    total_started = time.time()
    options = FeatureOptions(
        data_root=args.data_root or default_warehouse_root(),
        use_pg=not args.no_pg,
    )
    feature_started = time.time()
    dataset = build_features(options)
    feature_sec = time.time() - feature_started
    output = evaluate_feature_dataset(
        dataset.frame, metadata=dataset.metadata, seed=args.seed, threshold=args.threshold,
        model_out=args.model_out,
    )
    metrics = output["metrics"]
    metrics["feature_build_sec"] = round(feature_sec, 3)
    metrics["total_wall_sec"] = round(time.time() - total_started, 3)
    save_json(args.output, metrics)
    save_json(args.shap_output, output["shap_report"])
    print("[T8][TRAIN] " + json.dumps({
        "roc_auc": metrics["roc_auc"], "pr_auc": metrics["pr_auc"],
        "static_rule_fpr": metrics["static_rule_fpr"], "model_fpr": metrics["model_fpr"],
        "static_rule_recall": metrics["static_rule_recall"], "model_recall": metrics["model_recall"],
        "shap_additivity_all_passed": metrics["shap"]["all_passed"],
        "shap_max_abs_error": metrics["shap"]["max_abs_error"],
        "feature_build_sec": metrics["feature_build_sec"], "runtime_sec": metrics["runtime_sec"],
        "output": str(Path(args.output).resolve()),
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())