"""T2 unit tests: deterministic helpers, split accuracy, drift injection, raw CSV mapping."""
from __future__ import annotations

import csv
import json
import random
from collections import Counter
from datetime import datetime
from pathlib import Path

import pytest

from etl.ingestion import init_sources as m


def test_hid_is_deterministic_32hex():
    a = m._hid("order", 42, 7)
    assert a == m._hid("order", 42, 7)
    assert a != m._hid("order", 42, 8)
    assert len(a) == 32 and all(c in "0123456789abcdef" for c in a)


def test_weighted_index_long_tail_monotonic():
    w = m._zipf_sampler(3000, m.SELLER_ZIPF_EXP)
    cums = w.cum
    assert all(cums[i] < cums[i + 1] for i in range(len(cums) - 1))
    rng = random.Random(42)
    counts = Counter(w.sample(rng) for _ in range(20_000))
    # Zipf 头部：rank0 应明显高于 rank 中间位，且抽样落在 [0, n)
    assert 0 <= min(counts) and max(counts) < 3000
    assert counts[0] > counts[100] > counts[2999]


def test_split_cents_sums_exactly_and_min_part():
    rng = random.Random(42)
    for total in (100, 101, 999, 12_345, 987_654):
        for parts in (1, 2, 3):
            res = m._split_cents(total, parts, rng)
            assert sum(res) == total
            if len(res) == parts and parts > 1:
                assert min(res) >= 100


def test_cents_format():
    assert m._cents(0) == "0.00"
    assert m._cents(5) == "0.05"
    assert m._cents(150_817_1148) == "15081711.48"


def test_review_drift_buckets_are_reproducible():
    drift = Counter()
    rng = random.Random(42)
    payload_missing = 0
    malformed = 0
    legacy = 0
    for seq in range(1, 2001):
        doc = m._build_review_doc(
            order_id="o", customer_id="c", dt="2026-12-01", order_status="delivered",
            purchase_ts=datetime(2026, 12, 1, 10, 0, 0),
            day_end=datetime(2026, 12, 1, 23, 59, 59), delivered_ts=None,
            rng=rng, review_seq=seq, seed=42, drift=drift,
        )
        if "payload_json" not in doc:
            payload_missing += 1
            assert m._bucket("drift:review", 42, seq) < 35
        else:
            try:
                json.loads(doc["payload_json"])
            except json.JSONDecodeError:
                malformed += 1
                assert 80 <= m._bucket("drift:review", 42, seq) < 88
            if "legacy_channel" in doc:
                legacy += 1
                assert 88 <= m._bucket("drift:review", 42, seq) < 108
    assert payload_missing == drift["missing_payload_json"]
    assert malformed == drift["malformed_payload_json"]
    assert legacy == drift["legacy_extra_fields"]
    assert sum(drift.values()) < 2000 * 0.03  # 漂移占比远小于 3%


def test_review_payload_core_fields():
    drift = Counter()
    rng = random.Random(7)
    doc = m._build_review_doc(
        order_id="o1", customer_id="c1", dt="2026-12-01", order_status="delivered",
        purchase_ts=datetime(2026, 12, 1, 10, 0, 0),
        day_end=datetime(2026, 12, 1, 23, 59, 59), delivered_ts=None,
        rng=rng, review_seq=1, seed=42, drift=drift,
    )
    for key in ("_id", "review_id", "order_id", "customer_id", "dt", "review_creation_date"):
        assert key in doc
    if "payload_json" in doc:
        payload = json.loads(doc["payload_json"])
        assert int(payload["review_score"]) in (1, 2, 3, 4, 5)


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict]):
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


def test_load_raw_dataset_with_mini_csv(tmp_path: Path):
    _write_csv(tmp_path / "olist_customers_dataset.csv",
               ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"],
               [{"customer_id": "c1", "customer_unique_id": "u1", "customer_zip_code_prefix": "1037",
                 "customer_city": "Sao Paulo", "customer_state": "SP"}])
    _write_csv(tmp_path / "olist_sellers_dataset.csv",
               ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
               [{"seller_id": "s1", "seller_zip_code_prefix": "13023", "seller_city": "Campinas", "seller_state": "SP"}])
    _write_csv(tmp_path / "olist_products_dataset.csv",
               ["product_id", "product_category_name", "product_name_lenght", "product_description_lenght",
                "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"],
               [{"product_id": "p1", "product_category_name": "beleza_saude", "product_name_lenght": "40",
                 "product_description_lenght": "300", "product_photos_qty": "2", "product_weight_g": "500",
                 "product_length_cm": "20", "product_height_cm": "10", "product_width_cm": "15"}])
    _write_csv(tmp_path / "olist_orders_dataset.csv",
               ["order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at",
                "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"],
               [{"order_id": "o1", "customer_id": "c1", "order_status": "delivered",
                 "order_purchase_timestamp": "2026-12-01 23:59:59", "order_approved_at": "2026-12-02 00:10:00",
                 "order_delivered_carrier_date": "2026-12-03 10:00:00",
                 "order_delivered_customer_date": "2026-12-08 10:00:00",
                 "order_estimated_delivery_date": "2026-12-10 00:00:00"},
                {"order_id": "o2", "customer_id": "c1", "order_status": "canceled",
                 "order_purchase_timestamp": "2026-12-01 00:00:00", "order_approved_at": "",
                 "order_delivered_carrier_date": "", "order_delivered_customer_date": "",
                 "order_estimated_delivery_date": "2026-12-12 00:00:00"}])
    _write_csv(tmp_path / "olist_order_items_dataset.csv",
               ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"],
               [{"order_id": "o1", "order_item_id": "1", "product_id": "p1", "seller_id": "s1",
                 "shipping_limit_date": "2026-12-05 10:00:00", "price": "100.00", "freight_value": "15.50"}])
    _write_csv(tmp_path / "olist_order_payments_dataset.csv",
               ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"],
               [{"order_id": "o1", "payment_sequential": "1", "payment_type": "credit_card",
                 "payment_installments": "2", "payment_value": "115.50"},
                {"order_id": "o2", "payment_sequential": "1", "payment_type": "voucher",
                 "payment_installments": "1", "payment_value": "30.00"}])
    _write_csv(tmp_path / "olist_order_reviews_dataset.csv",
               ["review_id", "order_id", "review_score", "review_comment_title", "review_comment_message",
                "review_creation_date", "review_answer_timestamp"],
               [{"review_id": "r1", "order_id": "o1", "review_score": "5", "review_comment_title": "Recomendo",
                 "review_comment_message": "Otimo", "review_creation_date": "2026-12-08 12:00:00",
                 "review_answer_timestamp": ""}])
    _write_csv(tmp_path / "olist_geolocation_dataset.csv",
               ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng", "geolocation_city", "geolocation_state"],
               [{"geolocation_zip_code_prefix": "1037", "geolocation_lat": "-23.5", "geolocation_lng": "-46.6",
                 "geolocation_city": "sao paulo", "geolocation_state": "SP"},
                {"geolocation_zip_code_prefix": "1037", "geolocation_lat": "-23.6", "geolocation_lng": "-46.7",
                 "geolocation_city": "sao paulo", "geolocation_state": "SP"}])
    _write_csv(tmp_path / "product_category_name_translation.csv",
               ["product_category_name", "product_category_name_english"],
               [{"product_category_name": "beleza_saude", "product_category_name_english": "health_beauty"}])

    data = m.load_raw_dataset(tmp_path)
    assert len(data["customers"]) == 1 and data["customers"][0][2] == "01037"
    assert data["customers"][0][3] == "sao paulo"
    assert data["sellers"][0][1] == "13023"
    # 订单 dt 由 purchase timestamp 派生；23:59:59 归当日、00:00:00 归当日
    dts = {row[0]: row[8] for row in data["orders"]}
    assert dts == {"o1": "2026-12-01", "o2": "2026-12-01"}
    assert data["order_items"][0][7] == "2026-12-01"
    assert data["order_items"][0][5] == "100.00"
    # 支付：取消单首笔推导 REFUNDED；支付时间落在当日闭区间内
    pay = {row[0]: row for row in data["order_payments"]}
    assert pay["o1"][5] == "PAID" and pay["o2"][5] == "REFUNDED"
    assert pay["o1"][6].date().isoformat() == "2026-12-01"
    # 评论：payload_json 可解析且包含评分；category 翻译生效；geolocation 去重
    assert len(data["order_reviews_docs"]) == 1
    payload = json.loads(data["order_reviews_docs"][0]["payload_json"])
    assert payload["review_score"] == 5
    assert data["product_attributes_docs"][0]["category"]["name_en"] == "health_beauty"
    assert len(data["geolocation_docs"]) == 1