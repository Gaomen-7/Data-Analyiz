"""T8 TreeSHAP 归因：对 XGBoost 异动检测模型做可加性校验与 Top 归因因子分解。

口径与约束（docs/functional_design.md M4、docs/hld.md §3.3 / §4.1）：
  - 使用 shap.TreeExplainer 计算每个特征的 Shapley 边际贡献（XGBoost 树模型原生支持，无采样近似）；
  - 硬性校验可加性：base_value + sum(shap_values) ≈ prediction（默认 margin/log-odds 空间，容差 1e-4 绝对 + 1e-4 相对）；
  - 每个因子输出：特征名、业务维度、实测取值、shap 值、贡献占比（|shap| / Σ|shap|）、贡献方向（增大/降低异动分）；
  - 归一化 Top3 输出 shap_top3（可直接进入 gov_rca_reports.evidence_json）。

用法示例：
  explainer = TreeShapExplainer(model, FEATURE_COLUMNS)
  result = explainer.explain(feature_row_dict)
"""
from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import Any, Iterable, Optional

import numpy as np
import pandas as pd

try:  # 包内相对导入 / 脚本直跑兜底
    from .feature_builder import FEATURE_BUSINESS_DIMENSIONS, FEATURE_COLUMNS
except ImportError:  # pragma: no cover - 脚本直跑时补充 sys.path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from ml.feature_builder import FEATURE_BUSINESS_DIMENSIONS, FEATURE_COLUMNS

ADDITIVITY_ABS_TOL = 1e-4
ADDITIVITY_REL_TOL = 1e-4


class ShapAdditivityError(RuntimeError):
    """SHAP 可加性校验失败（base_value + Σshap ≠ prediction）时抛出。"""


def _sigmoid(x: float) -> float:
    if x >= 0:
        z = math.exp(-x)
        return 1.0 / (1.0 + z)
    z = math.exp(x)
    return z / (1.0 + z)


def _as_1d_shap(values: Any, n_features: int) -> np.ndarray:
    arr = np.asarray(values, dtype=float)
    if arr.ndim == 3:  # 某些 shap 版本多分类/二分类返回 (n_samples, n_features, n_outputs)
        arr = arr[0, :, -1]
    elif arr.ndim == 2:
        arr = arr[0]
    elif arr.ndim == 1:
        pass
    else:
        raise ValueError(f"无法解析 SHAP 输出形状：{np.asarray(values).shape}")
    if arr.shape != (n_features,):
        raise ValueError(f"SHAP 维度 {arr.shape} 与特征数 {n_features} 不一致")
    return arr.astype(float)


def _direction(shap_value: float) -> str:
    if shap_value > 0:
        return "increases_anomaly_score"
    if shap_value < 0:
        return "decreases_anomaly_score"
    return "neutral"


class TreeShapExplainer:
    """对二分类 XGBoost 树模型做 TreeSHAP 归因（margin 空间可加性 + 概率换算一致性校验）。"""

    def __init__(self, model: Any, feature_names: Optional[Iterable[str]] = None):
        import shap

        self.model = model
        self.feature_names = list(feature_names or FEATURE_COLUMNS)
        self._explainer = shap.TreeExplainer(model)
        base = np.asarray(self._explainer.expected_value, dtype=float).ravel()
        if base.size == 0:
            raise ValueError("TreeExplainer.expected_value 为空")
        self.shap_expected_value = float(base[-1])
        # shap 0.54.1 解析 XGBoost 3.x boost_from_average 自动估计的 base_score 时，expected_value 与模型
        # 真实 margin 常数项存在系统性偏移（本环境实测约 0.47，且 shap_values 与 booster pred_contribs 逐值一致）。
        # 为保证 base_value + sum(shap_values) == prediction_margin 严格成立，base_value 优先取
        # XGBoost 原生 pred_contribs 的 bias 列（模型真实 margin 常数项）；非 XGBoost 模型回退 shap expected_value。
        self.base_value = self._resolve_xgbom_base_value(self.shap_expected_value)

    def _resolve_xgbom_base_value(self, fallback: float) -> float:
        model = self.model
        if not hasattr(model, "get_booster"):
            return fallback
        try:
            import xgboost as xgb

            booster = model.get_booster()
            probe = xgb.DMatrix(np.full((1, len(self.feature_names)), 0.5), feature_names=self.feature_names)
            contribs = np.asarray(booster.predict(probe, pred_contribs=True), dtype=float)
            bias = float(contribs.ravel()[-1])
            # 双向校验：同一 booster 对另一组全 0 输入的 bias 列应完全相同
            probe2 = xgb.DMatrix(np.zeros((1, len(self.feature_names))), feature_names=self.feature_names)
            bias2 = float(np.asarray(booster.predict(probe2, pred_contribs=True), dtype=float).ravel()[-1])
            if abs(bias - bias2) <= 1e-6:
                return bias
        except Exception:
            pass
        return fallback

    def _to_frame(self, row: Any) -> pd.DataFrame:
        if isinstance(row, pd.DataFrame):
            return row[self.feature_names].astype(float).reset_index(drop=True)
        if isinstance(row, pd.Series):
            return pd.DataFrame([{f: float(row[f]) for f in self.feature_names}])
        if isinstance(row, dict):
            return pd.DataFrame([{f: float(row[f]) for f in self.feature_names}])
        arr = np.asarray(row, dtype=float).reshape(1, -1)
        if arr.shape[1] != len(self.feature_names):
            raise ValueError(f"输入维度 {arr.shape[1]} 与特征数 {len(self.feature_names)} 不一致")
        return pd.DataFrame(arr, columns=self.feature_names)

    def _predict_margin(self, X: pd.DataFrame) -> float:
        try:
            margin = self.model.predict(X, output_margin=True)
        except TypeError:  # 非 XGBoost sklearn 包装器兜底
            margin = self.model.decision_function(X)
        return float(np.asarray(margin, dtype=float).ravel()[0])

    def _predict_proba(self, X: pd.DataFrame) -> float:
        if hasattr(self.model, "predict_proba"):
            return float(self.model.predict_proba(X)[0, 1])
        return _sigmoid(self._predict_margin(X))

    def explain(self, row: Any) -> dict[str, Any]:
        """解释单条样本；返回可加性校验、全量贡献列表、Top3 与业务维度汇总。"""
        X = self._to_frame(row)
        if len(X) != 1:
            raise ValueError("explain() 仅接受单条样本；批量请用 explain_many()")
        shap_values = _as_1d_shap(self._explainer.shap_values(X), len(self.feature_names))
        margin = self._predict_margin(X)
        prob = self._predict_proba(X)
        shap_sum = float(np.sum(shap_values))
        combined = self.base_value + shap_sum
        abs_err = abs(combined - margin)
        rel_err = abs_err / max(1.0, abs(margin))
        additivity_passed = bool(abs_err <= ADDITIVITY_ABS_TOL or rel_err <= ADDITIVITY_REL_TOL)

        total_abs = float(np.sum(np.abs(shap_values)))
        contributions: list[dict[str, Any]] = []
        for idx, feature in enumerate(self.feature_names):
            sv = float(shap_values[idx])
            pct = (abs(sv) / total_abs * 100.0) if total_abs > 0 else 0.0
            contributions.append({
                "feature": feature,
                "business_dimension": FEATURE_BUSINESS_DIMENSIONS.get(feature, "other"),
                "feature_value": float(X.iloc[0][feature]),
                "shap_value": round(sv, 6),
                "contribution_pct": round(pct, 4),
                "contribution": f"{pct:.1f}%",
                "direction": _direction(sv),
            })
        contributions.sort(key=lambda item: abs(item["shap_value"]), reverse=True)

        dim_totals: dict[str, list[float]] = {}
        for item in contributions:
            dim_totals.setdefault(item["business_dimension"], []).append(item["shap_value"])
        dimension_contributions = []
        for dim, vals in dim_totals.items():
            dim_sum = float(np.sum(vals))
            abs_sum = float(np.sum(np.abs(vals)))
            pct = (abs_sum / total_abs * 100.0) if total_abs > 0 else 0.0
            dimension_contributions.append({
                "business_dimension": dim,
                "shap_sum": round(dim_sum, 6),
                "contribution_pct": round(pct, 4),
                "contribution": f"{pct:.1f}%",
                "direction": _direction(dim_sum),
            })
        dimension_contributions.sort(key=lambda item: item["contribution_pct"], reverse=True)

        shap_top3 = [
            {
                "feature": item["feature"],
                "business_dimension": item["business_dimension"],
                "contribution": item["contribution"],
                "contribution_pct": item["contribution_pct"],
                "shap_value": item["shap_value"],
                "feature_value": item["feature_value"],
                "direction": item["direction"],
            }
            for item in contributions[:3]
        ]

        return {
            "base_value": round(self.base_value, 6),
            "shap_expected_value": round(self.shap_expected_value, 6),
            "prediction_margin": round(margin, 6),
            "shap_sum": round(shap_sum, 6),
            "base_plus_shap": round(combined, 6),
            "additivity_error": abs_err,
            "additivity_relative_error": rel_err,
            "additivity_passed": additivity_passed,
            "prediction_probability": round(prob, 6),
            "probability_from_margin": round(_sigmoid(margin), 6),
            "probability_consistency_error": abs(prob - _sigmoid(margin)),
            "contributions": contributions,
            "shap_top3": shap_top3,
            "dimension_contributions": dimension_contributions,
        }

    def explain_many(self, rows: list[Any] | pd.DataFrame) -> list[dict[str, Any]]:
        if isinstance(rows, pd.DataFrame):
            records = rows[self.feature_names].astype(float).to_dict(orient="records")
        else:
            records = list(rows)
        return [self.explain(record) for record in records]

    def assert_additivity(self, result: dict[str, Any]) -> None:
        if not result.get("additivity_passed"):
            raise ShapAdditivityError(
                f"SHAP 可加性校验失败：base={result.get('base_value')} + sum(shap)={result.get('shap_sum')} "
                f"vs prediction={result.get('prediction_margin')} err={result.get('additivity_error')}"
            )


def summarize_additivity(results: list[dict[str, Any]]) -> dict[str, Any]:
    """汇总一批解释结果的可加性误差与概率一致性。"""
    if not results:
        return {"count": 0, "all_passed": False, "max_abs_error": None, "max_probability_error": None}
    abs_errors = [float(r["additivity_error"]) for r in results]
    prob_errors = [float(r["probability_consistency_error"]) for r in results]
    return {
        "count": len(results),
        "all_passed": all(bool(r["additivity_passed"]) for r in results),
        "passed_count": int(sum(1 for r in results if r["additivity_passed"])),
        "max_abs_error": max(abs_errors),
        "max_probability_error": max(prob_errors),
    }


def _demo_main(argv: Optional[list[str]] = None) -> int:  # pragma: no cover - 人工自检入口
    parser = argparse.ArgumentParser(description="拉取训练产物对单条样本演示 TreeSHAP 归因")
    parser.add_argument("--features-json", required=True, help="含单条 9 维特征 dict 的 JSON 文件")
    args = parser.parse_args(argv)
    payload = json.loads(Path(args.features_json).read_text(encoding="utf-8"))
    print(json.dumps({"note": "请通过 train_anomaly.py 生成模型后在代码中调用 TreeShapExplainer", "features": payload},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(_demo_main())