"""T8 动态异常检测 + TreeSHAP 归因单元测试（宿主机 .venv 与容器内均可运行）。

覆盖：
  - feature_builder：滚动特征口径、ETL 阶段耗时聚合、真实 180 天数仓特征构造（存在数仓时运行）；
  - train_anomaly：静态阈值规则、内存受控异动注入（确定性 / 不污染真实帧 / 仅改写 15 行）、
    历史包络特征变换、XGBoost 5 折 CV + 时间留出 + Isolation Forest、真实序列扫描、SHAP 全量校验；
  - shap_explainer：TreeSHAP 可加性（base_value + sum(shap_values) == prediction_margin）、
    Top3 归因、业务维度汇总与失败断言。
"""
from __future__ import annotations

import copy
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

_REPO_ROOT = next(
    (cand for cand in (Path.cwd(), Path(__file__).resolve().parents[1])
     if (cand / "ai-rca-service" / "ml" / "feature_builder.py").exists()),
    Path.cwd(),
)
_ML_ROOT = str(_REPO_ROOT / "ai-rca-service")
if _ML_ROOT not in sys.path:
    sys.path.insert(0, _ML_ROOT)

from ml import feature_builder as fb  # noqa: E402
from ml import train_anomaly as ta  # noqa: E402
from ml.feature_builder import (  # noqa: E402
    FEATURE_BUSINESS_DIMENSIONS, FEATURE_COLUMNS, FeatureOptions, add_rolling_features,
    aggregate_etl_stage_durations, build_features,
)
from ml.shap_explainer import ShapAdditivityError, TreeShapExplainer, summarize_additivity  # noqa: E402


def make_baseline_frame(days: int = 120, seed: int = 7) -> pd.DataFrame:
    """构造 120 天迷你平稳真实基线（用于纯内存单测，不依赖真实数仓/PG）。"""
    rng = np.random.default_rng(seed)
    dates = pd.date_range("2026-08-01", periods=days, freq="D")
    row_count = np.round(500 + rng.normal(0, 18, days) + 12 * np.sin(np.arange(days) / 7.0)).astype(int)
    frame = pd.DataFrame({
        "dt": dates.strftime("%Y-%m-%d"),
        "row_count": row_count,
        "null_rate": 0.0,
        "pay_diff_rate": 0.0,
        "delay_rate": np.round(rng.uniform(0.05, 0.11, days), 6),
        "etl_duration_sec": np.round(rng.uniform(1.9, 2.4, days), 2),
        "day_of_week": dates.day_of_week.astype(int),
        "is_weekend": (dates.day_of_week >= 5).astype(int),
    })
    frame = add_rolling_features(frame)
    return frame[["dt"] + FEATURE_COLUMNS]


# ---------------------------------------------------------------------------
# feature_builder
# ---------------------------------------------------------------------------
def test_feature_columns_and_business_dimensions_cover_all_features():
    assert len(FEATURE_COLUMNS) == 9
    assert set(FEATURE_COLUMNS) == set(FEATURE_BUSINESS_DIMENSIONS)
    assert FEATURE_BUSINESS_DIMENSIONS["row_count"] == "order_volume"
    assert FEATURE_BUSINESS_DIMENSIONS["pay_diff_rate"] == "payment_reconciliation"
    assert FEATURE_BUSINESS_DIMENSIONS["delay_rate"] == "upstream_delay"
    assert FEATURE_BUSINESS_DIMENSIONS["is_weekend"] == "calendar_effect"


def test_add_rolling_features_matches_formula():
    counts = [100, 110, 90, 120, 105, 95, 130, 140, 80, 150]
    frame = pd.DataFrame({"row_count": counts})
    out = add_rolling_features(frame)
    for i in range(7):
        assert out.loc[i, "row_wow_ratio"] == 0.0
    assert out.loc[7, "row_wow_ratio"] == pytest.approx((140 - 100) / 100)
    assert out.loc[8, "row_wow_ratio"] == pytest.approx((80 - 110) / 110)
    prev7 = np.mean(counts[1:8])
    assert out.loc[8, "row_ma7_ratio"] == pytest.approx((80 - prev7) / prev7)
    prev3 = np.mean(counts[0:3])
    assert out.loc[3, "row_ma7_ratio"] == pytest.approx((120 - prev3) / prev3)


def test_aggregate_etl_stage_durations_latest_and_filter():
    rows = [
        ("2026-12-01", "INGEST", 0.2),
        ("2026-12-01", "INGEST", 0.3),      # 同 (dt, stage) 以最后一条（最新 SUCCESS）为准
        ("2026-12-01", "ODS_TO_DWD", 4.0),
        ("2026-12-01", "UNKNOWN_STAGE", 99.0),  # 非 T8 阶段被忽略
        ("2026-12-02", "INGEST", 0.1),
    ]
    out = aggregate_etl_stage_durations(rows)
    assert out["2026-12-01"] == {"INGEST": 0.3, "ODS_TO_DWD": 4.0}
    assert out["2026-12-02"] == {"INGEST": 0.1}


def test_build_features_real_warehouse_if_available():
    candidates = [Path.cwd() / "warehouse_hdfs", Path("/data/hdfs_warehouse")]
    root = next((p for p in candidates if (p / "dwd" / "dwd_order_wide").exists()), None)
    if root is None:
        pytest.skip("真实数仓目录不存在，跳过 T8 特征集成断言")
    ds = build_features(FeatureOptions(data_root=str(root), use_pg=False))
    frame = ds.frame
    assert len(frame) == 180
    assert list(frame.columns[:10]) == ["dt"] + FEATURE_COLUMNS
    assert frame[FEATURE_COLUMNS].isna().sum().sum() == 0
    assert frame["dt"].is_monotonic_increasing
    assert frame["row_count"].sum() == 100000
    assert float(frame["null_rate"].max()) == 0.0
    assert float(frame["pay_diff_rate"].max()) == 0.0
    assert 0.0 < float(frame["delay_rate"].max()) < 0.15
    assert ds.metadata["days"] == 180
    assert ds.metadata["etl_duration_source"] == "disabled_zero_fallback"


# ---------------------------------------------------------------------------
# HistoricalEnvelopeTransformer
# ---------------------------------------------------------------------------
def test_historical_envelope_transformer_maps_envelope_and_outliers():
    frame = make_baseline_frame(60, seed=3)
    transformer = ta.build_feature_transformer(frame)
    transformed = transformer.transform(frame)
    assert list(transformed.columns) == FEATURE_COLUMNS
    # 所有真实基线日在包络内 -> 监控特征恒为 0.5；日历特征保留 [0,1] 归一化
    for feature in ta.ENVELOPE_FEATURES:
        assert np.allclose(transformed[feature].to_numpy(), 0.5)
    assert transformed["day_of_week"].min() == pytest.approx(0.0)
    assert transformed["day_of_week"].max() == pytest.approx(1.0)
    assert set(transformed["is_weekend"].unique()).issubset({0.0, 1.0})

    probe = frame.iloc[[0]].copy()
    probe.loc[:, "row_count"] = float(frame["row_count"].min()) - 100.0
    probe.loc[:, "null_rate"] = 0.02
    probe.loc[:, "pay_diff_rate"] = 0.01
    probe.loc[:, "delay_rate"] = float(frame["delay_rate"].max()) + 0.2
    probe.loc[:, "etl_duration_sec"] = 2000.0
    out = transformer.transform(probe).iloc[0]
    assert out["row_count"] == 0.0
    assert out["null_rate"] == 1.0
    assert out["pay_diff_rate"] == 1.0
    assert out["delay_rate"] == 1.0
    assert out["etl_duration_sec"] == 1.0

    probe_high = frame.iloc[[0]].copy()
    probe_high.loc[:, "row_count"] = float(frame["row_count"].max()) + 200.0
    assert transformer.transform(probe_high).iloc[0]["row_count"] == 1.0

    info = transformer.to_dict()
    assert info["method"] == "historical_envelope_indicator"
    assert set(info["bounds"]) == set(FEATURE_COLUMNS)
    assert info["baseline_rows"] == 60


def test_historical_envelope_transformer_rejects_bad_shape():
    frame = make_baseline_frame(30)
    transformer = ta.build_feature_transformer(frame)
    with pytest.raises(ValueError):
        transformer.transform_array(np.zeros((3, 4)))
    with pytest.raises(RuntimeError):
        ta.HistoricalEnvelopeTransformer().transform_array(np.zeros((1, len(FEATURE_COLUMNS))))


# ---------------------------------------------------------------------------
# 静态规则与受控异动注入
# ---------------------------------------------------------------------------
def test_static_rules_flag_only_nine_overt_anomalies():
    frame = make_baseline_frame(120)
    assert int(ta.evaluate_static_rules(frame)["alerts"].sum()) == 0
    injected, labels, _ = ta.inject_controlled_anomalies(frame, seed=42)
    result = ta.evaluate_static_rules(injected)
    y = labels.to_numpy()
    assert int(result["alerts"].sum()) == 9
    assert int((result["alerts"] & (y == 1)).sum()) == 9
    assert int((result["alerts"] & (y == 0)).sum()) == 0
    assert set(result["per_rule"]) == {r["rule_id"] for r in ta.STATIC_RULES}


def test_inject_controlled_anomalies_is_deterministic_and_memory_only():
    frame = make_baseline_frame(120)
    original = frame.copy(deep=True)
    injected_a, labels_a, events_a = ta.inject_controlled_anomalies(frame, seed=42)
    injected_b, labels_b, events_b = ta.inject_controlled_anomalies(frame, seed=42)
    pd.testing.assert_frame_equal(frame, original)  # 原帧未被修改
    pd.testing.assert_frame_equal(injected_a, injected_b)
    assert labels_a.equals(labels_b)
    assert events_a == events_b
    assert int(labels_a.sum()) == 15
    assert len(events_a) == 15
    assert sum(1 for e in events_a if e["overt"]) == 9
    assert sum(1 for e in events_a if not e["overt"]) == 6
    assert sorted(e["anomaly_type"] for e in events_a) == sorted(
        kind for kind, spec in ta.SCENARIO_SPECS.items() for _ in range(int(spec["count"]))
    )
    y = labels_a.to_numpy()
    # 仅 15 个标注行被改写；其余 105 行与真实基线逐值一致
    assert np.array_equal(injected_a.loc[y == 0, FEATURE_COLUMNS].to_numpy(), frame.loc[y == 0, FEATURE_COLUMNS].to_numpy())
    for event in events_a:
        idx = event["day_index"]
        diff = injected_a.loc[idx, FEATURE_COLUMNS].astype(float) != frame.loc[idx, FEATURE_COLUMNS].astype(float)
        assert bool(diff.any())
        if event["anomaly_type"] in ("row_drop", "row_surge", "subtle_row_drop", "subtle_row_surge"):
            assert injected_a.loc[idx, "row_count"] == event["after"]
            assert injected_a.loc[idx, "row_wow_ratio"] == pytest.approx(event["row_wow_ratio_after"], abs=1e-6)
            assert injected_a.loc[idx, "row_ma7_ratio"] == pytest.approx(event["row_ma7_ratio_after"], abs=1e-6)


def test_inject_controlled_anomalies_different_seed_changes_positions_and_guards():
    frame = make_baseline_frame(120)
    _, labels_a, _ = ta.inject_controlled_anomalies(frame, seed=42)
    _, labels_b, _ = ta.inject_controlled_anomalies(frame, seed=43)
    assert not np.array_equal(labels_a.to_numpy(), labels_b.to_numpy())
    with pytest.raises(ValueError):
        ta.inject_controlled_anomalies(frame, n_anomalies=14)
    with pytest.raises(ValueError):
        ta.inject_controlled_anomalies(frame.head(5), n_anomalies=15)


# ---------------------------------------------------------------------------
# 评估指标
# ---------------------------------------------------------------------------
def test_binary_classification_metrics_and_safe_auc():
    metrics = ta.binary_classification_metrics(np.array([0, 0, 1, 1]), np.array([0.1, 0.2, 0.8, 0.9]), threshold=0.5)
    assert metrics["roc_auc"] == pytest.approx(1.0)
    assert metrics["pr_auc"] == pytest.approx(1.0)
    assert (metrics["tp"], metrics["fp"], metrics["tn"], metrics["fn"]) == (2, 0, 2, 0)
    assert metrics["recall"] == 1.0 and metrics["fpr"] == 0.0
    all_neg = ta.binary_classification_metrics(np.zeros(4, dtype=int), np.array([0.1, 0.2, 0.3, 0.4]))
    assert all_neg["roc_auc"] is None and all_neg["pr_auc"] is None
    assert all_neg["recall"] is None


def test_evaluate_feature_dataset_end_to_end_and_deterministic(tmp_path):
    frame = make_baseline_frame(180)
    model_path = tmp_path / "model.json"
    out = ta.evaluate_feature_dataset(frame, metadata={"data_source_tag": "SYNTHETIC_OLIST_SCHEMA"},
                                      seed=42, model_out=model_path)
    metrics = out["metrics"]
    for key in ("roc_auc", "pr_auc", "static_rule_fpr", "model_fpr", "static_rule_recall", "model_recall"):
        assert key in metrics
        assert metrics[key] is not None
    assert metrics["dataset"]["real_days"] == 180
    assert metrics["dataset"]["labeled_anomaly_days"] == 15
    assert metrics["dataset"]["model_input_transform"]["method"] == "historical_envelope_indicator"
    assert len(metrics["cv"]["folds"]) == 5
    assert metrics["cv"]["metrics"]["roc_auc"] >= 0.95
    assert metrics["pr_auc"] >= 0.95
    assert metrics["static_rule_recall"] == pytest.approx(9 / 15)
    assert metrics["static_rule_fpr"] == 0.0
    assert metrics["model_recall"] >= 0.9
    assert metrics["model_fpr"] <= 0.01
    assert metrics["holdout"]["metrics"]["roc_auc"] >= 0.9
    assert metrics["isolation_forest"]["roc_auc"] is not None
    assert len(metrics["isolation_forest"]["folds"]) == 5
    assert metrics["real_scan"]["xgb_flagged_count"] == 0
    assert metrics["real_scan"]["static_rule_alerts"] == 0
    assert metrics["shap"]["all_passed"] is True
    assert metrics["shap"]["passed_count"] == 15
    assert metrics["shap"]["max_abs_error"] <= 1e-4
    assert metrics["shap"]["expected_feature_in_top3_rate"] == 1.0
    assert metrics["shap"]["expected_dimension_top1_rate"] == 1.0
    assert metrics["shap"]["base_value_source"].startswith("XGBoost booster pred_contribs")
    assert model_path.exists() and model_path.stat().st_size > 0

    shap_report = out["shap_report"]
    assert shap_report["additivity_summary"]["all_passed"] is True
    assert len(shap_report["anomaly_explanations"]) == 15
    assert shap_report["attribution_accuracy"]["expected_feature_in_top3"] == "15/15"
    assert shap_report["attribution_accuracy"]["expected_dimension_is_top1"] == "15/15"
    for item in shap_report["anomaly_explanations"]:
        assert item["additivity_passed"] is True
        assert len(item["shap_top3"]) == 3
        assert item["shap_top3"][0]["contribution_pct"] >= item["shap_top3"][1]["contribution_pct"]
        assert sum(c["contribution_pct"] for c in item["contributions"]) == pytest.approx(100.0, abs=0.2)

    # 可复现性：同 seed 重跑核心指标一致（除时间戳/耗时）
    out2 = ta.evaluate_feature_dataset(frame, metadata={"data_source_tag": "SYNTHETIC_OLIST_SCHEMA"}, seed=42)
    keys = ["roc_auc", "pr_auc", "static_rule_fpr", "model_fpr", "static_rule_recall", "model_recall", "confusion"]
    for key in keys:
        assert metrics[key] == out2["metrics"][key]


# ---------------------------------------------------------------------------
# TreeSHAP 归因
# ---------------------------------------------------------------------------
def test_tree_shap_additivity_and_attribution_structure():
    frame = make_baseline_frame(90)
    injected, labels, events = ta.inject_controlled_anomalies(frame, seed=42)
    transformer = ta.build_feature_transformer(frame)
    X = transformer.transform(injected)[FEATURE_COLUMNS].astype(float)
    y = labels.to_numpy()
    model = ta.build_xgb_model(42, n_estimators=40, max_depth=2)
    model.fit(X.to_numpy(), y)
    explainer = TreeShapExplainer(model, FEATURE_COLUMNS)

    anomaly_idx = int(events[0]["day_index"])
    row = X.iloc[[anomaly_idx]]
    result = explainer.explain(row)
    assert result["additivity_passed"] is True
    assert result["additivity_error"] <= 1e-4
    assert result["prediction_margin"] == pytest.approx(result["base_plus_shap"], abs=1e-4)
    assert result["probability_consistency_error"] <= 1e-4
    assert len(result["contributions"]) == 9
    assert len(result["shap_top3"]) == 3
    assert len(result["dimension_contributions"]) == len({FEATURE_BUSINESS_DIMENSIONS[f] for f in FEATURE_COLUMNS})
    assert result["shap_top3"][0]["contribution_pct"] >= result["shap_top3"][1]["contribution_pct"]
    expected_dims = {FEATURE_BUSINESS_DIMENSIONS[f] for f in ta.EXPECTED_TOP_FEATURES[events[0]["anomaly_type"]]}
    assert result["dimension_contributions"][0]["business_dimension"] in expected_dims

    # dict / Series / ndarray 三种输入等价
    by_dict = explainer.explain(row.iloc[0].to_dict())
    by_array = explainer.explain(row.to_numpy()[0])
    assert by_dict["shap_sum"] == pytest.approx(result["shap_sum"], abs=1e-9)
    assert by_array["shap_sum"] == pytest.approx(result["shap_sum"], abs=1e-9)

    many = explainer.explain_many(X.iloc[[int(e["day_index"]) for e in events[:5]]])
    assert len(many) == 5
    summary = summarize_additivity(many)
    assert summary["count"] == 5 and summary["all_passed"] is True
    assert summary["max_abs_error"] <= 1e-4

    explainer.assert_additivity(result)
    tampered = copy.deepcopy(result)
    tampered["additivity_passed"] = False
    with pytest.raises(ShapAdditivityError):
        explainer.assert_additivity(tampered)


def test_summarize_additivity_empty():
    assert summarize_additivity([]) == {
        "count": 0, "all_passed": False, "max_abs_error": None, "max_probability_error": None,
    }