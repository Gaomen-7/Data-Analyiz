#!/usr/bin/env python3
"""BigData-Governance-AI-Ops — 多源异构源库初始化脚本（T2 / FR-01.1 / FR-01.2）

把 Olist 9 表结构的脱敏数据拆落至三类异构源库：
  * PostgreSQL : customers / sellers / products / orders / order_items
  * SQL Server : order_payments（含 payment_status 与 payment_timestamp 边界数据）
  * MongoDB    : order_reviews（payload_json 半结构化评论）+ product_attributes（商品扩展属性）
                 + geolocation（邮编地理维表）

数据来源两种模式：
  --mode synthetic （默认，方案 B）内置按 Olist 公开统计分布生成脱敏仿真数据，标签
                    SYNTHETIC_OLIST_SCHEMA；--scale 1.0 ≈ 10 万订单，固定 seed 保证可复现。
  --mode raw       读取 --raw-dir 下 9 个 Olist 原始 CSV（方案 A 切换口），标签 OLIST_RAW_CSV。

脚本幂等：每次执行会重建 3 个源库中的源表/集合，重复执行不会让行数翻倍。
执行结束打印三源库各表/集合精确行数与字段数，并写入 logs/t2_source_stats.json。
"""
from __future__ import annotations

import argparse
import bisect
import csv
import hashlib
import io
import json
import math
import os
import random
import sys
import time
from collections import Counter
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable, Sequence

try:  # python-dotenv 是可选的（容器内可能通过真实环境变量注入）
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    def load_dotenv(*_a: Any, **_k: Any) -> bool:  # type: ignore[misc]
        return False

REPO_ROOT = Path(__file__).resolve().parents[2]

DATA_SOURCE_SYNTHETIC = "SYNTHETIC_OLIST_SCHEMA"
DATA_SOURCE_RAW = "OLIST_RAW_CSV"

DEFAULT_ANCHOR_END_DATE = None  # None -> 执行当日（本地日期），窗口为 [anchor-180d, anchor-1d]
WINDOW_DAYS = 180
ORDERS_AT_SCALE_1 = 100_000
SELLERS_AT_SCALE_1 = 3_000
PRODUCTS_AT_SCALE_1 = 33_000
GEO_AT_SCALE_1 = 5_000
REPEAT_PERSON_PROB = 0.035
REVIEW_COVERAGE = 0.985
SELLER_ZIPF_EXP = 1.15  # 头部卖家集中度：top1 ≈ 13%~14%，top10 ≈ 38%（供 T5 倾斜调优）
PRODUCT_ZIPF_EXP = 0.90

# ---------------------------------------------------------------------------
# 参考维表（贴合 Olist 公开分布；全部为脱敏仿真编造，不含任何真实个人信息）
# ---------------------------------------------------------------------------
# (state_code, weight_pct, lat, lng, region, cities)
STATES: list[tuple[str, float, float, float, str, list[str]]] = [
    ("SP", 41.97, -23.55, -46.63, "Sudeste", ["sao paulo", "campinas", "guarulhos", "santos"]),
    ("RJ", 12.92, -22.91, -43.17, "Sudeste", ["rio de janeiro", "niteroi", "duque de caxias"]),
    ("MG", 11.67, -19.92, -43.94, "Sudeste", ["belo horizonte", "uberlandia", "contagem"]),
    ("RS", 5.50, -30.03, -51.23, "Sul", ["porto alegre", "caxias do sul", "pelotas"]),
    ("PR", 5.08, -25.43, -49.27, "Sul", ["curitiba", "londrina", "maringa"]),
    ("SC", 3.65, -27.59, -48.55, "Sul", ["florianopolis", "joinville", "blumenau"]),
    ("BA", 3.40, -12.97, -38.50, "Nordeste", ["salvador", "feira de santana", "vitoria da conquista"]),
    ("DF", 2.15, -15.78, -47.93, "Centro-Oeste", ["brasilia", "taguatinga", "ceilandia"]),
    ("ES", 2.03, -20.32, -40.34, "Sudeste", ["vitoria", "vila velha", "serra"]),
    ("GO", 2.02, -16.68, -49.25, "Centro-Oeste", ["goiania", "anapolis", "aparecida de goiania"]),
    ("PE", 1.65, -8.05, -34.88, "Nordeste", ["recife", "olinda", "caruaru"]),
    ("CE", 1.33, -3.73, -38.52, "Nordeste", ["fortaleza", "caucaia", "juazeiro do norte"]),
    ("PA", 0.97, -1.46, -48.49, "Norte", ["belem", "ananindeua", "santarem"]),
    ("MT", 0.91, -15.60, -56.10, "Centro-Oeste", ["cuiaba", "varzea grande", "rondonopolis"]),
    ("MA", 0.75, -2.53, -44.30, "Nordeste", ["sao luis", "imperatriz", "timon"]),
    ("MS", 0.72, -20.44, -54.65, "Centro-Oeste", ["campo grande", "dourados", "corumba"]),
    ("PB", 0.54, -7.12, -34.86, "Nordeste", ["joao pessoa", "campina grande", "santa rita"]),
    ("PI", 0.50, -5.09, -42.80, "Nordeste", ["teresina", "parnaiba", "picos"]),
    ("RN", 0.49, -5.79, -35.21, "Nordeste", ["natal", "mossoro", "parnamirim"]),
    ("AL", 0.41, -9.67, -35.74, "Nordeste", ["maceio", "arapiraca", "palmeira dos indios"]),
    ("SE", 0.35, -10.91, -37.07, "Nordeste", ["aracaju", "nossa senhora do socorro", "lagarto"]),
    ("TO", 0.28, -10.18, -48.33, "Norte", ["palmas", "araguaina", "gurupi"]),
    ("RO", 0.25, -8.76, -63.90, "Norte", ["porto velho", "ji-parana", "ariquemes"]),
    ("AM", 0.15, -3.12, -60.02, "Norte", ["manaus", "parintins", "itacoatiara"]),
    ("AC", 0.08, -9.97, -67.81, "Norte", ["rio branco", "cruzeiro do sul"]),
    ("AP", 0.07, 0.03, -51.07, "Norte", ["macapa", "santana"]),
    ("RR", 0.05, 2.82, -60.67, "Norte", ["boa vista", "rorainopolis"]),
]

# (category_pt, category_en, weight)
CATEGORIES: list[tuple[str, str, float]] = [
    ("cama_mesa_banho", "bed_bath_table", 9.0),
    ("beleza_saude", "health_beauty", 8.5),
    ("esporte_lazer", "sports_leisure", 8.0),
    ("moveis_decoracao", "furniture_decor", 7.5),
    ("informatica_acessorios", "computers_accessories", 7.2),
    ("utilidades_domesticas", "housewares", 6.5),
    ("relogios_presentes", "watches_gifts", 6.0),
    ("ferramentas_jardim", "garden_tools", 5.8),
    ("telefonia", "telephony", 4.5),
    ("automotivo", "auto", 4.2),
    ("brinquedos", "toys", 3.9),
    ("cool_stuff", "cool_stuff", 3.6),
    ("moveis_escritorio", "office_furniture", 3.2),
    ("eletronicos", "electronics", 2.8),
    ("eletrodomesticos_2", "home_appliances_2", 2.6),
    ("bebidas", "drinks", 2.5),
    ("instrumentos_musicais", "musical_instruments", 2.4),
    ("construcao_ferramentas_construcao", "construction_tools_construction", 2.3),
    ("eletroportateis", "small_appliances", 2.2),
    ("papelaria", "stationery", 2.1),
    ("moveis_sala", "furniture_living_room", 2.0),
    ("malas_acessorios", "luggage_accessories", 1.9),
    ("climatizacao", "air_conditioning", 1.8),
    ("alimentos", "food", 1.7),
    ("alimentos_bebidas", "food_drink", 1.6),
    ("artes", "art", 1.5),
    ("artes_e_artesanato", "arts_and_craftmanship", 1.4),
    ("moveis_quarto", "furniture_bedroom", 1.35),
    ("moveis_cozinha_area_de_servico_jantar_e_jardim", "furniture_kitchen_dining_laundry_garden", 1.3),
    ("construcao_ferramentas_iluminacao", "construction_tools_lights", 1.25),
    ("construcao_ferramentas_seguranca", "construction_tools_safety", 1.2),
    ("construcao_ferramentas_ferramentas", "costruction_tools_tools", 1.15),
    ("construcao_ferramentas_jardim", "costruction_tools_garden", 1.1),
    ("agro_industria_e_comercio", "agro_industry_and_commerce", 1.0),
    ("audio", "audio", 0.95),
    ("fashion_bolsas_e_acessorios", "fashion_bags_accessories", 0.9),
    ("fashion_calcados", "fashion_shoes", 0.85),
    ("fashion_underwear_e_moda_praia", "fashion_underwear_beach", 0.8),
    ("fashion_esporte", "fashion_sport", 0.75),
    ("fashion_roupa_masculina", "fashion_male_clothing", 0.7),
    ("fashion_roupa_feminina", "fashion_female_clothing", 0.68),
    ("fashion_roupa_infanto_juvenil", "fashion_childrens_clothes", 0.62),
    ("fashion_season_holiday", "fashion_season_holiday", 0.55),
    ("fraldas_higiene", "diapers_and_hygiene", 0.52),
    ("industria_comercio_e_negocios", "industry_commerce_and_business", 0.5),
    ("la_cuisine", "la_cuisine", 0.45),
    ("livros_interesse_geral", "books_general_interest", 0.42),
    ("livros_importados", "books_imported", 0.4),
    ("livros_tecnicos", "books_technical", 0.38),
    ("market_place", "market_place", 0.36),
    ("pc_gamer", "pc_gamer", 0.34),
    ("portateis_cozinha_e_preparadores_de_alimentos", "portable_kitchen_food_preparers", 0.32),
    ("portateis_casa_para_bebes", "portable_home_baby", 0.3),
    ("seguros_e_servicos", "security_and_services", 0.28),
    ("sinalizacao_e_seguranca", "signaling_and_security", 0.26),
    ("tablets_impressao_imagem", "tablets_printing_image", 0.24),
    ("telefonia_fixa", "fixed_telephony", 0.22),
]

ORDER_STATUS_WEIGHTS: list[tuple[str, float]] = [
    ("delivered", 0.965),
    ("shipped", 0.012),
    ("canceled", 0.007),
    ("invoiced", 0.004),
    ("processing", 0.004),
    ("unavailable", 0.008),
]

PAYMENT_TYPE_WEIGHTS: list[tuple[str, float]] = [
    ("credit_card", 0.739),
    ("boleto", 0.190),
    ("voucher", 0.056),
    ("debit_card", 0.015),
]

PAYMENT_INSTALLMENT_WEIGHTS: list[tuple[int, float]] = [
    (1, 0.35), (2, 0.20), (3, 0.13), (4, 0.09), (5, 0.05), (6, 0.04),
    (7, 0.01), (8, 0.07), (9, 0.01), (10, 0.03), (11, 0.005), (12, 0.015),
]

REVIEW_SCORE_WEIGHTS: list[tuple[int, float]] = [
    (5, 0.575), (4, 0.193), (3, 0.082), (2, 0.032), (1, 0.118),
]

ITEM_COUNT_WEIGHTS: list[tuple[int, float]] = [(1, 0.885), (2, 0.090), (3, 0.020), (4, 0.005)]
PAYMENT_ROWS_WEIGHTS: list[tuple[int, float]] = [(1, 0.952), (2, 0.043), (3, 0.005)]

REVIEW_TAG_POOL = [
    "fast_delivery", "well_packaged", "as_described", "slow_delivery",
    "damaged_box", "great_support", "good_price", "wrong_item",
]
REVIEW_COMMENTS_POSITIVE = [
    "Chegou antes do prazo, produto de otima qualidade.",
    "Entrega rapida e muito bem embalado. Recomendo a loja.",
    "Produto exatamente como descrito, estou muito satisfeito.",
    "Otimo custo beneficio, superou as expectativas.",
    "Segunda compra no mesmo vendedor, sempre excelente.",
]
REVIEW_COMMENTS_NEUTRAL = [
    "Produto bom, mas a entrega demorou um pouco.",
    "Atendeu as expectativas, embalagem simples.",
    "Qualidade razoavel pelo preco pago.",
    "Chegou no prazo, nada de excepcional.",
]
REVIEW_COMMENTS_NEGATIVE = [
    "Produto chegou com defeito e sem resposta do vendedor.",
    "Atrasou muito a entrega, quase um mes de atraso.",
    "Nao era o que eu esperava pela foto do anuncio.",
    "Veio faltando peca na embalagem.",
    "Pessimo atendimento, tive que cancelar o pedido.",
]
REVIEW_TITLES_POSITIVE = ["Recomendo", "Excelente compra", "Muito bom", "Otimo"]
REVIEW_TITLES_NEUTRAL = ["Ok", "Razoavel", "Normal"]
REVIEW_TITLES_NEGATIVE = ["Nao recomendo", "Problema na entrega", "Produto com defeito", "Ruim"]
DEVICES = ["android", "ios", "web"]
WARRANTY_TYPES = ["seller", "manufacturer", "none"]

# SQL schema (also mirrored in docs/metrics_dictionary.md)
PG_TABLE_COLUMNS: dict[str, list[str]] = {
    "customers": [
        "customer_id", "customer_unique_id", "customer_zip_code_prefix",
        "customer_city", "customer_state",
    ],
    "sellers": [
        "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state",
    ],
    "products": [
        "product_id", "product_category_name", "product_name_length",
        "product_description_length", "product_photos_qty", "product_weight_g",
        "product_length_cm", "product_height_cm", "product_width_cm",
    ],
    "orders": [
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_approved_at", "order_delivered_carrier_date",
        "order_delivered_customer_date", "order_estimated_delivery_date", "dt",
    ],
    "order_items": [
        "order_id", "order_item_id", "product_id", "seller_id",
        "shipping_limit_date", "price", "freight_value", "dt",
    ],
}
MSSQL_TABLE = "order_payments"
MSSQL_COLUMNS = [
    "order_id", "payment_sequential", "payment_type", "payment_installments",
    "payment_value", "payment_status", "payment_timestamp", "dt",
]
MONGO_REVIEWS = "order_reviews"
MONGO_PRODUCT_ATTRS = "product_attributes"
MONGO_GEO = "geolocation"

PG_DDL: list[str] = [
    """CREATE TABLE customers (
        customer_id VARCHAR(32) PRIMARY KEY,
        customer_unique_id VARCHAR(32) NOT NULL,
        customer_zip_code_prefix VARCHAR(5),
        customer_city VARCHAR(64),
        customer_state CHAR(2)
    )""",
    """CREATE TABLE sellers (
        seller_id VARCHAR(32) PRIMARY KEY,
        seller_zip_code_prefix VARCHAR(5),
        seller_city VARCHAR(64),
        seller_state CHAR(2)
    )""",
    """CREATE TABLE products (
        product_id VARCHAR(32) PRIMARY KEY,
        product_category_name VARCHAR(64),
        product_name_length SMALLINT,
        product_description_length SMALLINT,
        product_photos_qty SMALLINT,
        product_weight_g INTEGER,
        product_length_cm INTEGER,
        product_height_cm INTEGER,
        product_width_cm INTEGER
    )""",
    """CREATE TABLE orders (
        order_id VARCHAR(32) PRIMARY KEY,
        customer_id VARCHAR(32) NOT NULL,
        order_status VARCHAR(20) NOT NULL,
        order_purchase_timestamp TIMESTAMP NOT NULL,
        order_approved_at TIMESTAMP,
        order_delivered_carrier_date TIMESTAMP,
        order_delivered_customer_date TIMESTAMP,
        order_estimated_delivery_date TIMESTAMP,
        dt CHAR(10) NOT NULL
    )""",
    """CREATE TABLE order_items (
        order_id VARCHAR(32) NOT NULL,
        order_item_id SMALLINT NOT NULL,
        product_id VARCHAR(32) NOT NULL,
        seller_id VARCHAR(32) NOT NULL,
        shipping_limit_date TIMESTAMP,
        price NUMERIC(10,2) NOT NULL,
        freight_value NUMERIC(10,2) NOT NULL,
        dt CHAR(10) NOT NULL,
        PRIMARY KEY (order_id, order_item_id)
    )""",
]

PG_INDEXES: list[str] = [
    "CREATE INDEX idx_orders_dt ON orders (dt)",
    "CREATE INDEX idx_orders_customer_id ON orders (customer_id)",
    "CREATE INDEX idx_orders_status ON orders (order_status)",
    "CREATE INDEX idx_order_items_dt ON order_items (dt)",
    "CREATE INDEX idx_order_items_seller_id ON order_items (seller_id)",
    "CREATE INDEX idx_order_items_product_id ON order_items (product_id)",
    "CREATE INDEX idx_customers_unique_id ON customers (customer_unique_id)",
]

PG_FKS: list[str] = [
    "ALTER TABLE orders ADD CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers (customer_id)",
    "ALTER TABLE order_items ADD CONSTRAINT fk_items_order FOREIGN KEY (order_id) REFERENCES orders (order_id)",
    "ALTER TABLE order_items ADD CONSTRAINT fk_items_product FOREIGN KEY (product_id) REFERENCES products (product_id)",
    "ALTER TABLE order_items ADD CONSTRAINT fk_items_seller FOREIGN KEY (seller_id) REFERENCES sellers (seller_id)",
]

MSSQL_DDL: list[str] = [
    """IF OBJECT_ID('dbo.order_payments', 'U') IS NOT NULL DROP TABLE dbo.order_payments""",
    """CREATE TABLE dbo.order_payments (
        order_id VARCHAR(32) NOT NULL,
        payment_sequential SMALLINT NOT NULL,
        payment_type VARCHAR(20) NOT NULL,
        payment_installments SMALLINT NOT NULL,
        payment_value DECIMAL(10,2) NOT NULL,
        payment_status VARCHAR(16) NOT NULL,
        payment_timestamp DATETIME2(0) NOT NULL,
        dt CHAR(10) NOT NULL,
        CONSTRAINT pk_order_payments PRIMARY KEY (order_id, payment_sequential)
    )""",
    """CREATE INDEX idx_order_payments_dt ON dbo.order_payments (dt)""",
    """CREATE INDEX idx_order_payments_status ON dbo.order_payments (payment_status)""",
]


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------
class WeightedIndex:
    """O(log n) 加权抽样器（用于长尾 Zipf 分布，避免每次调用 rng.choices 的 O(n) 累积）。"""

    __slots__ = ("cum", "total", "n")

    def __init__(self, weights: Sequence[float]):
        self.cum: list[float] = []
        total = 0.0
        for w in weights:
            total += float(w)
            self.cum.append(total)
        if total <= 0:
            raise ValueError("weights must sum to a positive number")
        self.total = total
        self.n = len(self.cum)

    def sample(self, rng: random.Random) -> int:
        idx = bisect.bisect_right(self.cum, rng.random() * self.total)
        return idx if idx < self.n else self.n - 1


def _hid(prefix: str, seed: int, i: int, suffix: str = "") -> str:
    """确定性的 32 位十六进制 ID（Olist 的各类 *_id 均为 32 位 hex）。"""
    return hashlib.md5(f"{prefix}:{seed}:{i}{suffix}".encode("utf-8")).hexdigest()


def _bucket(prefix: str, seed: int, i: int) -> int:
    return int(_hid(prefix, seed, i)[:8], 16) % 10000


def _fmt_ts(ts: datetime | None) -> str | None:
    return ts.strftime("%Y-%m-%d %H:%M:%S") if ts is not None else None


def _cents(cents: int) -> str:
    """整数分 -> 两位小数金额字符串，避免浮点误差。"""
    sign = "-" if cents < 0 else ""
    cents = abs(cents)
    return f"{sign}{cents // 100}.{cents % 100:02d}"


def _parse_ts(text: str | None) -> datetime | None:
    if text is None:
        return None
    text = text.strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    raise ValueError(f"无法解析时间戳: {text!r}")


def _split_cents(total_cents: int, parts: int, rng: random.Random) -> list[int]:
    """把订单总额（分）拆成 parts 笔支付金额，保证合计精确相等。"""
    if parts <= 1:
        return [total_cents]
    raw = [rng.uniform(0.3, 1.0) for _ in range(parts)]
    s = sum(raw)
    part_cents = [int(total_cents * r / s) for r in raw]
    part_cents[-1] += total_cents - sum(part_cents)
    if min(part_cents) < 100:  # 单笔至少 1.00，否则退化为单笔支付
        return [total_cents]
    return part_cents


def _zipf_sampler(n: int, exponent: float) -> WeightedIndex:
    return WeightedIndex([1.0 / (r ** exponent) for r in range(1, n + 1)])


# ---------------------------------------------------------------------------
# 环境配置与连接
# ---------------------------------------------------------------------------
def _require_env(name: str) -> str:
    """密钥类配置只从 .env / 环境变量读取，禁止在代码中硬编码。"""
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"缺少环境变量 {name}：请复制 .env.example 为 .env 并填写后再执行")
    return value


def load_config() -> dict[str, Any]:
    load_dotenv(REPO_ROOT / ".env")
    return {
        "pg": {
            "host": os.getenv("PG_HOST", "localhost"),
            "port": int(os.getenv("PG_PORT", "5432")),
            "user": os.getenv("PG_USER", "dataops"),
            "password": _require_env("PG_PASSWORD"),
            "dbname": os.getenv("PG_DB", "bigdata_gov"),
        },
        "mssql": {
            "host": os.getenv("MSSQL_HOST", "localhost"),
            "port": int(os.getenv("MSSQL_PORT", "1433")),
            "user": os.getenv("MSSQL_USER", "sa"),
            "password": _require_env("MSSQL_PASSWORD"),
            "dbname": os.getenv("MSSQL_DB", "bigdata_gov"),
        },
        "mongo": {
            "host": os.getenv("MONGO_HOST", "localhost"),
            "port": int(os.getenv("MONGO_PORT", "27017")),
            "user": os.getenv("MONGO_USER", "dataops"),
            "password": _require_env("MONGO_PASSWORD"),
            "dbname": os.getenv("MONGO_DB", "bigdata_gov"),
        },
    }


def connect_pg(cfg: dict[str, Any]):
    import psycopg2

    return psycopg2.connect(**cfg["pg"])


def connect_mssql(cfg: dict[str, Any]):
    """连接 SQL Server：库不存在时自动创建（默认 bigdata_gov）。"""
    import pymssql

    c = cfg["mssql"]
    master = pymssql.connect(
        server=c["host"], port=c["port"], user=c["user"], password=c["password"],
        database="master", autocommit=True, login_timeout=15, timeout=120,
    )
    try:
        cur = master.cursor()
        cur.execute("SELECT 1 FROM sys.databases WHERE name = %s", (c["dbname"],))
        if cur.fetchone() is None:
            cur.execute(f"CREATE DATABASE [{c['dbname']}]")
        cur.close()
    finally:
        master.close()
    return pymssql.connect(
        server=c["host"], port=c["port"], user=c["user"], password=c["password"],
        database=c["dbname"], autocommit=False, login_timeout=15, timeout=300,
    )


def connect_mongo(cfg: dict[str, Any]):
    import pymongo

    m = cfg["mongo"]
    client = pymongo.MongoClient(
        host=m["host"], port=m["port"], username=m["user"], password=m["password"],
        authSource="admin", serverSelectionTimeoutMS=8000,
    )
    client.admin.command("ping")
    return client


# ---------------------------------------------------------------------------
# 写入器
# ---------------------------------------------------------------------------
class PgCopier:
    """通过 PostgreSQL COPY 文本协议批量写入，单批默认 5 万行。"""

    def __init__(self, conn, table: str, columns: Sequence[str], batch_size: int = 50_000):
        self.conn = conn
        self.cur = conn.cursor()
        self.table = table
        self.columns = list(columns)
        self.batch_size = batch_size
        self.buf: list[str] = []
        self.rows_written = 0
        self.sql = f"COPY {table} ({', '.join(self.columns)}) FROM STDIN"

    @staticmethod
    def _lit(v: Any) -> str:
        if v is None:
            return "\\N"
        if isinstance(v, datetime):
            return v.strftime("%Y-%m-%d %H:%M:%S")
        if isinstance(v, bool):
            return "t" if v else "f"
        if isinstance(v, (int, Decimal)):
            return str(v)
        if isinstance(v, float):
            return repr(v)
        s = str(v)
        return s.replace("\\", "\\\\").replace("\t", " ").replace("\n", " ").replace("\r", " ")

    def add(self, values: Sequence[Any]) -> None:
        self.buf.append("\t".join(self._lit(v) for v in values))
        if len(self.buf) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self.buf:
            return
        data = "\n".join(self.buf) + "\n"
        self.cur.copy_expert(self.sql, io.StringIO(data))
        self.rows_written += len(self.buf)
        self.buf.clear()


class MssqlBatchWriter:
    """SQL Server 批量 INSERT（executemany，按批提交）。"""

    def __init__(self, conn, table: str, columns: Sequence[str], batch_size: int = 2000):
        self.conn = conn
        self.cur = conn.cursor()
        self.table = table
        self.columns = list(columns)
        self.batch_size = batch_size
        self.buf: list[tuple[Any, ...]] = []
        self.rows_written = 0
        placeholders = ", ".join(["%s"] * len(self.columns))
        self.sql = f"INSERT INTO dbo.{table} ({', '.join(self.columns)}) VALUES ({placeholders})"

    def add(self, values: tuple[Any, ...]) -> None:
        self.buf.append(tuple(values))
        if len(self.buf) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self.buf:
            return
        self.cur.executemany(self.sql, self.buf)
        self.conn.commit()
        self.rows_written += len(self.buf)
        self.buf.clear()


class MongoBatchWriter:
    """MongoDB insert_many 批量写入。"""

    def __init__(self, collection, batch_size: int = 5000):
        self.coll = collection
        self.batch_size = batch_size
        self.buf: list[dict[str, Any]] = []
        self.rows_written = 0

    def add(self, doc: dict[str, Any]) -> None:
        self.buf.append(doc)
        if len(self.buf) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self.buf:
            return
        self.coll.insert_many(self.buf, ordered=False)
        self.rows_written += len(self.buf)
        self.buf.clear()


# ---------------------------------------------------------------------------
# 源库 schema 初始化与收尾
# ---------------------------------------------------------------------------
def pg_init_schema(conn) -> None:
    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS order_items, orders, products, sellers, customers CASCADE")
    for ddl in PG_DDL:
        cur.execute(ddl)
    conn.commit()
    cur.close()


def pg_finalize(conn) -> None:
    cur = conn.cursor()
    for sql in PG_INDEXES:
        cur.execute(sql)
    for sql in PG_FKS:
        cur.execute(sql)
    cur.execute("ANALYZE customers; ANALYZE sellers; ANALYZE products; ANALYZE orders; ANALYZE order_items;")
    conn.commit()
    cur.close()


def mssql_init_schema(conn) -> None:
    cur = conn.cursor()
    for ddl in MSSQL_DDL:
        cur.execute(ddl)
    conn.commit()
    cur.close()


def mongo_reset(db) -> None:
    for name in (MONGO_REVIEWS, MONGO_PRODUCT_ATTRS, MONGO_GEO):
        db.drop_collection(name)


def mongo_finalize(db) -> None:
    db[MONGO_REVIEWS].create_index("dt")
    db[MONGO_REVIEWS].create_index("order_id")
    db[MONGO_REVIEWS].create_index("review_id")
    db[MONGO_PRODUCT_ATTRS].create_index("product_id")
    db[MONGO_GEO].create_index("zip_code_prefix")
    db[MONGO_GEO].create_index("state")


# ---------------------------------------------------------------------------
# 合成数据生成器（方案 B）
# ---------------------------------------------------------------------------
def _build_states():
    state_sampler = WeightedIndex([s[1] for s in STATES])
    state_info = {s[0]: {"lat": s[2], "lng": s[3], "region": s[4], "cities": s[5]} for s in STATES}
    return state_sampler, state_info


def build_geolocation(n_geo: int, rng: random.Random, state_sampler: WeightedIndex, state_info: dict[str, Any]):
    """生成邮编地理维表文档，并返回按州分组的池子供 customers/sellers 抽样。"""
    docs: list[dict[str, Any]] = []
    by_state: dict[str, list[dict[str, Any]]] = {s[0]: [] for s in STATES}
    used_zips: set[str] = set()
    for _ in range(n_geo):
        state = STATES[state_sampler.sample(rng)][0]
        info = state_info[state]
        while True:
            zip_code = f"{rng.randint(1000, 99999):05d}"
            if zip_code not in used_zips:
                used_zips.add(zip_code)
                break
        city = rng.choice(info["cities"])
        lat = round(info["lat"] + rng.uniform(-1.6, 1.6), 6)
        lng = round(info["lng"] + rng.uniform(-1.6, 1.6), 6)
        entry = {"zip": zip_code, "city": city, "state": state, "region": info["region"], "lat": lat, "lng": lng}
        by_state[state].append(entry)
        docs.append({
            "_id": zip_code,
            "zip_code_prefix": zip_code,
            "city": city,
            "state": state,
            "region": info["region"],
            "lat": lat,
            "lng": lng,
            "precision": "city_level_synthetic",
            "source_mode": DATA_SOURCE_SYNTHETIC,
        })
    # 极端 scale 下个别小州可能抽不到，兜底直接补一条，保证按州抽样不空
    for code, info in state_info.items():
        if not by_state[code]:
            while True:
                zip_code = f"{rng.randint(1000, 99999):05d}"
                if zip_code not in used_zips:
                    used_zips.add(zip_code)
                    break
            entry = {"zip": zip_code, "city": info["cities"][0], "state": code, "region": info["region"],
                     "lat": round(info["lat"], 6), "lng": round(info["lng"], 6)}
            by_state[code].append(entry)
            docs.append({
                "_id": zip_code, "zip_code_prefix": zip_code, "city": entry["city"], "state": code,
                "region": info["region"], "lat": entry["lat"], "lng": entry["lng"],
                "precision": "city_level_synthetic", "source_mode": DATA_SOURCE_SYNTHETIC,
            })
    return docs, by_state


def _day_weights(days: list[date], rng: random.Random) -> list[float]:
    # 波动控制在 ±20% 稳定性阈值内（干净基线），脏数据场景由 T7 inject_fault.py 注入
    weekday_factor = {0: 0.992, 1: 0.992, 2: 0.995, 3: 1.000, 4: 1.008, 5: 1.010, 6: 0.985}  # Mon=0
    weights = []
    n = len(days)
    for i, d in enumerate(days):
        trend = 0.98 + 0.04 * (i / max(1, n - 1))  # 近 180 天温和增长
        noise = rng.lognormvariate(mu=0.0, sigma=0.010)
        weights.append(weekday_factor[d.weekday()] * trend * noise)
    return weights


def _review_comment(score: int, rng: random.Random) -> tuple[str | None, str | None, list[str]]:
    if score >= 4:
        pool, titles = REVIEW_COMMENTS_POSITIVE, REVIEW_TITLES_POSITIVE
        base_titles = ["fast_delivery", "well_packaged", "as_described", "great_support", "good_price"]
    elif score == 3:
        pool, titles = REVIEW_COMMENTS_NEUTRAL, REVIEW_TITLES_NEUTRAL
        base_titles = ["as_described", "good_price"]
    else:
        pool, titles = REVIEW_COMMENTS_NEGATIVE, REVIEW_TITLES_NEGATIVE
        base_titles = ["slow_delivery", "damaged_box", "wrong_item"]
    title = rng.choice(titles) if rng.random() < 0.045 else None
    message = rng.choice(pool) if rng.random() < 0.117 else None
    tags: list[str] = []
    if rng.random() < 0.42:
        k = rng.randint(1, min(3, len(base_titles)))
        tags = rng.sample(base_titles, k)
    return title, message, tags


def _build_review_doc(
    order_id: str, customer_id: str, dt: str, order_status: str,
    purchase_ts: datetime, day_end: datetime, delivered_ts: datetime | None,
    rng: random.Random, review_seq: int, seed: int, drift: Counter,
) -> dict[str, Any]:
    score = REVIEW_SCORE_WEIGHTS[0][0]
    r = rng.random()
    acc = 0.0
    for sc, w in REVIEW_SCORE_WEIGHTS:
        acc += w
        if r <= acc:
            score = sc
            break
    title, message, tags = _review_comment(score, rng)
    if delivered_ts is not None and delivered_ts <= day_end and delivered_ts >= purchase_ts:
        base = delivered_ts
    else:
        base = purchase_ts
    max_add = max(0, min(int((day_end - base).total_seconds()), 10 * 86400))
    creation_ts = base + timedelta(seconds=rng.randint(0, max_add) if max_add else 0)
    answer_ts = None
    if rng.random() < (0.55 if message else 0.18):
        answer_ts = creation_ts + timedelta(days=rng.randint(0, 5), seconds=rng.randint(0, 43200))

    payload: dict[str, Any] = {
        "review_score": score,
        "review_comment_title": title,
        "review_comment_message": message,
        "tags": tags,
        "helpful_votes": rng.randint(0, 9) if rng.random() < 0.35 else 0,
        "verified_purchase": rng.random() < 0.91,
        "device": rng.choice(DEVICES),
        "media": {"has_photo": rng.random() < 0.08, "photo_count": rng.randint(0, 2)},
        "model_version": "review-schema-v1",
    }
    payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    review_id = _hid("review", seed, review_seq)
    doc: dict[str, Any] = {
        "_id": review_id,
        "review_id": review_id,
        "order_id": order_id,
        "customer_id": customer_id,
        "dt": dt,
        "order_status": order_status,
        "review_creation_date": _fmt_ts(creation_ts),
        "review_answer_timestamp": _fmt_ts(answer_ts),
        "payload_json": payload_json,
        "schema_version": "v1",
        "source_mode": DATA_SOURCE_SYNTHETIC,
    }
    # ---- 受控 Schema 漂移（合计 ~1.08%，模拟半结构化脏数据，供 T4 get_json_object/from_json 兜底与质量门禁） ----
    b = _bucket("drift:review", seed, review_seq)
    if b < 35:  # 0.35% 整段缺少 payload_json
        doc.pop("payload_json", None)
        drift["missing_payload_json"] += 1
    elif b < 60:  # 0.25% review_score 类型漂移为字符串
        payload["review_score"] = str(payload["review_score"])
        doc["payload_json"] = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        drift["review_score_as_string"] += 1
    elif b < 80:  # 0.20% payload 缺 tags 字段
        payload.pop("tags", None)
        doc["payload_json"] = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        drift["missing_tags"] += 1
    elif b < 88:  # 0.08% payload_json 截断非法 JSON
        doc["payload_json"] = payload_json[: max(12, len(payload_json) // 2)]
        drift["malformed_payload_json"] += 1
    elif b < 108:  # 0.20% 旧版多余字段
        doc["legacy_channel"] = "app_v1"
        doc["legacy_flags"] = ["migrated_from_legacy"]
        drift["legacy_extra_fields"] += 1
    return doc


def run_synthetic(args, cfg, pg_conn, ms_conn, mongo_db) -> dict[str, Any]:
    t0 = time.perf_counter()
    seed = args.seed
    scale = args.scale
    rng = random.Random(seed)
    n_orders = max(10, round(ORDERS_AT_SCALE_1 * scale))
    n_customers = n_orders
    n_sellers = max(5, round(SELLERS_AT_SCALE_1 * scale))
    n_products = max(20, round(PRODUCTS_AT_SCALE_1 * scale))
    n_geo = max(50, round(GEO_AT_SCALE_1 * scale))

    anchor = args.end_date or date.today()
    days = [anchor - timedelta(days=WINDOW_DAYS - i) for i in range(WINDOW_DAYS)]
    day_strs = [d.isoformat() for d in days]
    day_sampler = WeightedIndex(_day_weights(days, rng))
    window = [day_strs[0], day_strs[-1]]

    state_sampler, state_info = _build_states()
    drift: Counter = Counter()
    meta: dict[str, Any] = {
        "mode": "synthetic",
        "data_source_tag": DATA_SOURCE_SYNTHETIC,
        "seed": seed,
        "scale": scale,
        "anchor_end_date": anchor.isoformat(),
        "partition_window": window,
        "target_rows": {
            "orders": n_orders, "customers": n_customers, "sellers": n_sellers,
            "products": n_products, "geolocation": n_geo,
        },
        "durations_sec": {},
        "drift": drift,
    }

    # ---------- 1. 重建三源库 schema ----------
    ts = time.perf_counter()
    pg_init_schema(pg_conn)
    mssql_init_schema(ms_conn)
    mongo_reset(mongo_db)
    meta["durations_sec"]["schema_reset"] = round(time.perf_counter() - ts, 3)

    # ---------- 2. MongoDB geolocation ----------
    ts = time.perf_counter()
    geo_docs, geo_by_state = build_geolocation(n_geo, rng, state_sampler, state_info)
    geo_writer = MongoBatchWriter(mongo_db[MONGO_GEO])
    for doc in geo_docs:
        geo_writer.add(doc)
    geo_writer.flush()
    meta["durations_sec"]["mongo_geolocation"] = round(time.perf_counter() - ts, 3)

    # ---------- 3. PostgreSQL 维表：customers / sellers / products ----------
    ts = time.perf_counter()
    cust_cp = PgCopier(pg_conn, "customers", PG_TABLE_COLUMNS["customers"])
    customer_ids: list[str] = []
    customer_unique_ids: list[str] = []
    for i in range(n_customers):
        cid = _hid("customer", seed, i)
        if i > 0 and rng.random() < REPEAT_PERSON_PROB:
            uid = customer_unique_ids[rng.randrange(i)]
        else:
            uid = _hid("person", seed, i)
        customer_ids.append(cid)
        customer_unique_ids.append(uid)
        st = STATES[state_sampler.sample(rng)][0]
        g = rng.choice(geo_by_state[st])
        cust_cp.add((cid, uid, g["zip"], g["city"], g["state"]))
    cust_cp.flush()

    seller_cp = PgCopier(pg_conn, "sellers", PG_TABLE_COLUMNS["sellers"])
    seller_ids: list[str] = []
    for i in range(n_sellers):
        sid = _hid("seller", seed, i)
        seller_ids.append(sid)
        st = STATES[state_sampler.sample(rng)][0]
        g = rng.choice(geo_by_state[st])
        seller_cp.add((sid, g["zip"], g["city"], g["state"]))
    seller_cp.flush()
    meta["durations_sec"]["pg_dim_customers_sellers"] = round(time.perf_counter() - ts, 3)

    ts = time.perf_counter()
    prod_cp = PgCopier(pg_conn, "products", PG_TABLE_COLUMNS["products"])
    attr_writer = MongoBatchWriter(mongo_db[MONGO_PRODUCT_ATTRS])
    cat_sampler = WeightedIndex([c[2] for c in CATEGORIES])
    product_ids: list[str] = []
    product_price_cents: list[int] = []
    product_attr_drift: Counter = Counter()
    for i in range(n_products):
        pid = _hid("product", seed, i)
        product_ids.append(pid)
        # 0.4% 商品类目缺失（贴合 Olist 少量空类目，T4 需 coalesce）
        if rng.random() < 0.004:
            cat = None
        else:
            cat = CATEGORIES[cat_sampler.sample(rng)]
        weight_g = int(max(50, min(40_000, rng.lognormvariate(mu=6.9, sigma=0.85))))
        length_cm = rng.randint(12, 95)
        height_cm = rng.randint(2, 65)
        width_cm = rng.randint(8, 70)
        photos_qty = rng.choice([1, 1, 1, 2, 2, 3, 3, 4, 5, 6, 8])
        name_len = rng.randint(24, 68)
        desc_len = int(max(80, min(2500, rng.lognormvariate(mu=6.3, sigma=0.6))))
        base_price = rng.lognormvariate(mu=4.25, sigma=0.82)
        product_price_cents.append(int(max(990, min(450_000, base_price * 100))))
        prod_cp.add((pid, cat[0] if cat else None, name_len, desc_len, photos_qty,
                     weight_g, length_cm, height_cm, width_cm))
        # ---- MongoDB product_attributes（非结构化扩展属性） ----
        doc: dict[str, Any] = {
            "_id": pid,
            "product_id": pid,
            "category": {"name_pt": cat[0] if cat else None, "name_en": cat[1] if cat else None,
                         "segment": "home" if cat else "unknown"},
            "physical": {"weight_g": weight_g, "length_cm": length_cm, "height_cm": height_cm,
                         "width_cm": width_cm, "volume_cm3": length_cm * height_cm * width_cm},
            "media": {"photos_qty": photos_qty, "has_video": rng.random() < 0.03,
                      "cover_url": f"https://cdn.example.invalid/p/{pid[:12]}.jpg"},
            "tags": rng.sample(["bestseller", "free_shipping", "new", "promo", "warranty", "eco"],
                               rng.randint(0, 3)),
            "warranty": {"months": rng.choice([0, 3, 6, 12, 24]), "type": rng.choice(WARRANTY_TYPES)},
            "snapshot_date": window[1],
            "source_mode": DATA_SOURCE_SYNTHETIC,
        }
        pb = _bucket("drift:product_attr", seed, i)
        if pb < 100:  # 1.0% 缺 physical 段
            doc.pop("physical", None)
            product_attr_drift["missing_physical"] += 1
        elif pb < 150:  # 0.5% weight_g 类型漂移为字符串
            doc["physical"]["weight_g"] = str(weight_g)
            product_attr_drift["weight_g_as_string"] += 1
        elif pb < 250:  # 1.0% 缺 tags
            doc.pop("tags", None)
            product_attr_drift["missing_tags"] += 1
        attr_writer.add(doc)
    prod_cp.flush()
    attr_writer.flush()
    meta["durations_sec"]["pg_products_and_mongo_attrs"] = round(time.perf_counter() - ts, 3)
    meta["drift"]["product_attributes"] = dict(product_attr_drift)

    # ---------- 4. 订单主链路：orders / order_items / order_payments / order_reviews ----------
    ts = time.perf_counter()
    orders_cp = PgCopier(pg_conn, "orders", PG_TABLE_COLUMNS["orders"])
    items_cp = PgCopier(pg_conn, "order_items", PG_TABLE_COLUMNS["order_items"])
    pay_writer = MssqlBatchWriter(ms_conn, MSSQL_TABLE, MSSQL_COLUMNS)
    rev_writer = MongoBatchWriter(mongo_db[MONGO_REVIEWS])

    seller_sampler = _zipf_sampler(n_sellers, SELLER_ZIPF_EXP)
    product_sampler = _zipf_sampler(n_products, PRODUCT_ZIPF_EXP)
    status_sampler = WeightedIndex([w for _, w in ORDER_STATUS_WEIGHTS])
    status_vals = [s for s, _ in ORDER_STATUS_WEIGHTS]
    paytype_sampler = WeightedIndex([w for _, w in PAYMENT_TYPE_WEIGHTS])
    paytype_vals = [t for t, _ in PAYMENT_TYPE_WEIGHTS]
    inst_sampler = WeightedIndex([w for _, w in PAYMENT_INSTALLMENT_WEIGHTS])
    inst_vals = [n for n, _ in PAYMENT_INSTALLMENT_WEIGHTS]
    item_cnt_sampler = WeightedIndex([w for _, w in ITEM_COUNT_WEIGHTS])
    item_cnt_vals = [n for n, _ in ITEM_COUNT_WEIGHTS]
    pay_rows_sampler = WeightedIndex([w for _, w in PAYMENT_ROWS_WEIGHTS])
    pay_rows_vals = [n for n, _ in PAYMENT_ROWS_WEIGHTS]

    order_status_counter: Counter = Counter()
    payment_type_counter: Counter = Counter()
    payment_status_counter: Counter = Counter()
    review_score_counter: Counter = Counter()
    seller_item_counter: Counter = Counter()
    review_seq = 0
    order_complete_ts = timedelta(hours=23, minutes=59, seconds=59)

    for i in range(n_orders):
        order_id = _hid("order", seed, i)
        customer_id = customer_ids[i]
        # 业务日抽样；前 2*WINDOW_DAYS 笔订单强制压在每日 00:00:00 与 23:59:59，测试闭开区间边界
        if i < len(days):
            day = days[i]
            purchase_ts = datetime(day.year, day.month, day.day, 0, 0, 0)
            is_boundary = True
        elif i < 2 * len(days):
            day = days[i - len(days)]
            purchase_ts = datetime(day.year, day.month, day.day, 23, 59, 59)
            is_boundary = True
        else:
            day = days[day_sampler.sample(rng)]
            purchase_ts = datetime(day.year, day.month, day.day) + timedelta(seconds=rng.randint(0, 86399))
            is_boundary = False
        dt = day.isoformat()
        day_end = datetime(day.year, day.month, day.day, 23, 59, 59)

        status = status_vals[status_sampler.sample(rng)]
        order_status_counter[status] += 1

        r = rng.random()
        if status == "created" or (status == "canceled" and r < 0.30) or (status == "unavailable" and r < 0.20):
            approved_ts = None
        else:
            approved_ts = purchase_ts + timedelta(seconds=rng.randint(120, 7200))

        if status in ("delivered", "shipped", "invoiced"):
            carrier_ts = purchase_ts + timedelta(days=rng.randint(1, 5), seconds=rng.randint(0, 43200))
        else:
            carrier_ts = None

        est_days = rng.randint(7, 28)
        estimated_ts = purchase_ts + timedelta(days=est_days)
        estimated_ts = datetime(estimated_ts.year, estimated_ts.month, estimated_ts.day)
        if status == "delivered":
            # 正常 92% 在预计送达日前送达；8% 延迟（晚于预计送达日 1~10 天），贴合 Olist 约 8% 延迟率
            if rng.random() < 0.08:
                delivered_days = est_days + rng.randint(1, 10)
            else:
                delivered_days = rng.randint(3, max(3, est_days - 1))
            delivered_ts = purchase_ts + timedelta(days=delivered_days, seconds=rng.randint(0, 43200))
        else:
            delivered_ts = None

        orders_cp.add((
            order_id, customer_id, status, purchase_ts, approved_ts, carrier_ts,
            delivered_ts, estimated_ts, dt,
        ))

        # ---- order_items ----
        k_items = item_cnt_vals[item_cnt_sampler.sample(rng)]
        item_total_cents = 0
        for j in range(k_items):
            prod_idx = product_sampler.sample(rng)
            seller_idx = seller_sampler.sample(rng)
            seller_item_counter[seller_idx] += 1
            jitter = rng.uniform(0.92, 1.08)
            price_cents = max(500, int(product_price_cents[prod_idx] * jitter))
            freight_cents = max(500, int(price_cents * rng.uniform(0.05, 0.28) + rng.uniform(500, 2500)))
            shipping_limit = purchase_ts + timedelta(days=rng.randint(3, 9), seconds=rng.randint(0, 3600))
            item_total_cents += price_cents + freight_cents
            items_cp.add((
                order_id, j + 1, product_ids[prod_idx], seller_ids[seller_idx],
                shipping_limit, _cents(price_cents), _cents(freight_cents), dt,
            ))

        # ---- order_payments（SQL Server）：合计必须精确等于 items 合计，保证跨库对账差异 0% ----
        n_pay = pay_rows_vals[pay_rows_sampler.sample(rng)]
        parts = _split_cents(item_total_cents, n_pay, rng)
        for seq, part_cents in enumerate(parts, start=1):
            if len(parts) > 1 and seq == 1 and rng.random() < 0.7:
                ptype = "voucher"
            else:
                ptype = paytype_vals[paytype_sampler.sample(rng)]
            payment_type_counter[ptype] += 1
            installments = inst_vals[inst_sampler.sample(rng)] if ptype == "credit_card" else 1
            if status == "canceled":
                pr = rng.random()
                pstatus = "REFUNDED" if pr < 0.70 else ("PENDING" if pr < 0.85 else "PAID")
            elif status == "unavailable":
                pstatus = "PENDING" if rng.random() < 0.60 else "PAID"
            elif status == "created":
                pstatus = "PENDING"
            else:
                pstatus = "PAID"
            payment_status_counter[pstatus] += 1
            if is_boundary:
                pay_ts = purchase_ts
            else:
                # 在 [下单时刻, 当日 23:59:59] 内均匀取支付时间，避免批量堆积在日终整点
                max_add = max(0, int((day_end - purchase_ts).total_seconds()))
                add = rng.randint(0, max_add)
                if seq > 1:
                    add = min(max_add, add + rng.randint(0, 900))
                pay_ts = purchase_ts + timedelta(seconds=add)
            pay_writer.add((
                order_id, seq, ptype, int(installments), _cents(part_cents),
                pstatus, pay_ts, dt,
            ))

        # ---- order_reviews（MongoDB） ----
        if rng.random() < REVIEW_COVERAGE:
            n_rev = 2 if rng.random() < 0.0025 else 1
            for _ in range(n_rev):
                review_seq += 1
                doc = _build_review_doc(
                    order_id, customer_id, dt, status, purchase_ts, day_end,
                    delivered_ts, rng, review_seq, seed, drift,
                )
                # 统计口径评分（按 payload 内真实 score 统计，漂移不影响行数统计）
                try:
                    payload = json.loads(doc.get("payload_json", "{}"))
                    sc = int(payload.get("review_score", -1))
                except (ValueError, TypeError, json.JSONDecodeError):
                    sc = -1
                review_score_counter[sc] += 1
                rev_writer.add(doc)

    orders_cp.flush()
    items_cp.flush()
    pay_writer.flush()
    rev_writer.flush()
    meta["durations_sec"]["orders_stream"] = round(time.perf_counter() - ts, 3)

    # ---------- 5. 收尾：索引 / 外键 / 统计信息 ----------
    ts = time.perf_counter()
    pg_finalize(pg_conn)
    mongo_finalize(mongo_db)
    meta["durations_sec"]["finalize_indexes"] = round(time.perf_counter() - ts, 3)

    total_items = sum(seller_item_counter.values())
    sorted_sellers = seller_item_counter.most_common()
    meta["distributions"] = {
        "order_status": dict(order_status_counter),
        "payment_type": dict(payment_type_counter),
        "payment_status": dict(payment_status_counter),
        "review_score": {str(k): v for k, v in sorted(review_score_counter.items(), key=lambda x: str(x[0]))},
        "seller_item_concentration": {
            "top1_share": round(sorted_sellers[0][1] / total_items, 4) if total_items else 0,
            "top5_share": round(sum(c for _, c in sorted_sellers[:5]) / total_items, 4) if total_items else 0,
            "top10_share": round(sum(c for _, c in sorted_sellers[:10]) / total_items, 4) if total_items else 0,
            "top1_seller_id": seller_ids[sorted_sellers[0][0]] if sorted_sellers else None,
        },
    }
    meta["stream_rows"] = {
        "customers": cust_cp.rows_written, "sellers": seller_cp.rows_written,
        "products": prod_cp.rows_written, "orders": orders_cp.rows_written,
        "order_items": items_cp.rows_written, "order_payments": pay_writer.rows_written,
        "order_reviews": rev_writer.rows_written, "product_attributes": attr_writer.rows_written,
        "geolocation": geo_writer.rows_written,
    }
    meta["total_duration_sec"] = round(time.perf_counter() - t0, 3)
    return meta


# ---------------------------------------------------------------------------
# 原始 CSV 模式（方案 A 切换口）
# ---------------------------------------------------------------------------
RAW_FILES = {
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def _int_or_none(v: str | None) -> int | None:
    if v is None or str(v).strip() == "":
        return None
    return int(float(v))


def _money_str(v: str) -> str:
    try:
        return f"{Decimal(v).quantize(Decimal('0.01'))}"
    except (InvalidOperation, TypeError):
        return "0.00"


def load_raw_dataset(raw_dir: Path) -> dict[str, list[Any]]:
    """读取 Olist 原始 9 个 CSV 并映射到与 synthetic 模式一致的目标表结构。"""
    missing = [f for f in RAW_FILES.values() if not (raw_dir / f).is_file()]
    if missing:
        raise FileNotFoundError(f"raw 模式缺少原始 CSV（{raw_dir}）: {missing}")

    customers_raw = _read_csv(raw_dir / RAW_FILES["customers"])
    sellers_raw = _read_csv(raw_dir / RAW_FILES["sellers"])
    products_raw = _read_csv(raw_dir / RAW_FILES["products"])
    orders_raw = _read_csv(raw_dir / RAW_FILES["orders"])
    items_raw = _read_csv(raw_dir / RAW_FILES["order_items"])
    payments_raw = _read_csv(raw_dir / RAW_FILES["order_payments"])
    reviews_raw = _read_csv(raw_dir / RAW_FILES["order_reviews"])
    geo_raw = _read_csv(raw_dir / RAW_FILES["geolocation"])
    trans_raw = _read_csv(raw_dir / RAW_FILES["category_translation"])
    translation = {r["product_category_name"]: r["product_category_name_english"] for r in trans_raw}

    customers: list[tuple[Any, ...]] = []
    for r in customers_raw:
        customers.append((
            r["customer_id"], r["customer_unique_id"],
            str(r.get("customer_zip_code_prefix", "")).zfill(5)[-5:],
            r.get("customer_city", "").strip().lower(), r.get("customer_state", "").strip().upper(),
        ))
    sellers: list[tuple[Any, ...]] = []
    for r in sellers_raw:
        sellers.append((
            r["seller_id"], str(r.get("seller_zip_code_prefix", "")).zfill(5)[-5:],
            r.get("seller_city", "").strip().lower(), r.get("seller_state", "").strip().upper(),
        ))

    products: list[tuple[Any, ...]] = []
    product_attr_docs: list[dict[str, Any]] = []
    attr_drift: Counter = Counter()
    for i, r in enumerate(products_raw):
        pid = r["product_id"]
        cat = (r.get("product_category_name") or "").strip() or None
        weight_g = _int_or_none(r.get("product_weight_g"))
        length_cm = _int_or_none(r.get("product_length_cm"))
        height_cm = _int_or_none(r.get("product_height_cm"))
        width_cm = _int_or_none(r.get("product_width_cm"))
        photos_qty = _int_or_none(r.get("product_photos_qty"))
        products.append((
            pid, cat, _int_or_none(r.get("product_name_lenght")),
            _int_or_none(r.get("product_description_lenght")), photos_qty,
            weight_g, length_cm, height_cm, width_cm,
        ))
        doc: dict[str, Any] = {
            "_id": pid,
            "product_id": pid,
            "category": {"name_pt": cat, "name_en": translation.get(cat) if cat else None,
                         "segment": "home" if cat else "unknown"},
            "physical": {
                "weight_g": weight_g, "length_cm": length_cm, "height_cm": height_cm,
                "width_cm": width_cm,
                "volume_cm3": (length_cm or 0) * (height_cm or 0) * (width_cm or 0),
            },
            "media": {"photos_qty": photos_qty, "has_video": False, "cover_url": None},
            "tags": [],
            "warranty": {"months": 0, "type": "none"},
            "snapshot_date": None,
            "source_mode": DATA_SOURCE_RAW,
        }
        pb = _bucket("drift:product_attr", 42, i)
        if pb < 100:
            doc.pop("physical", None)
            attr_drift["missing_physical"] += 1
        elif pb < 250:
            doc.pop("tags", None)
            attr_drift["missing_tags"] += 1
        product_attr_docs.append(doc)

    orders: list[tuple[Any, ...]] = []
    order_meta: dict[str, dict[str, Any]] = {}
    for r in orders_raw:
        oid = r["order_id"]
        purchase_ts = _parse_ts(r["order_purchase_timestamp"])
        dt = purchase_ts.date().isoformat()
        row = (
            oid, r["customer_id"], r["order_status"], purchase_ts,
            _parse_ts(r.get("order_approved_at")),
            _parse_ts(r.get("order_delivered_carrier_date")),
            _parse_ts(r.get("order_delivered_customer_date")),
            _parse_ts(r.get("order_estimated_delivery_date")), dt,
        )
        orders.append(row)
        order_meta[oid] = {"purchase_ts": purchase_ts, "dt": dt, "status": r["order_status"],
                           "delivered_ts": _parse_ts(r.get("order_delivered_customer_date")),
                           "customer_id": r["customer_id"]}

    order_items: list[tuple[Any, ...]] = []
    for r in items_raw:
        meta = order_meta.get(r["order_id"])
        if meta is None:
            continue  # 孤儿明细直接丢弃，避免污染宽表
        order_items.append((
            r["order_id"], int(r["order_item_id"]), r["product_id"], r["seller_id"],
            _parse_ts(r.get("shipping_limit_date")),
            _money_str(r["price"]), _money_str(r["freight_value"]), meta["dt"],
        ))

    order_payments: list[tuple[Any, ...]] = []
    for r in payments_raw:
        meta = order_meta.get(r["order_id"])
        if meta is None:
            continue
        seq = int(r["payment_sequential"])
        pstatus = "REFUNDED" if meta["status"] == "canceled" and seq == 1 else "PAID"
        day = meta["purchase_ts"].date()
        day_end = datetime(day.year, day.month, day.day, 23, 59, 59)
        pay_ts = min(meta["purchase_ts"] + timedelta(minutes=5 * (seq - 1)), day_end)
        order_payments.append((
            r["order_id"], seq, r["payment_type"], int(r["payment_installments"]),
            _money_str(r["payment_value"]), pstatus, pay_ts, meta["dt"],
        ))

    review_docs: list[dict[str, Any]] = []
    drift: Counter = Counter()
    for idx, r in enumerate(reviews_raw):
        oid = r["order_id"]
        meta = order_meta.get(oid)
        if meta is None:
            continue
        score = _int_or_none(r.get("review_score"))
        payload = {
            "review_score": score,
            "review_comment_title": (r.get("review_comment_title") or "").strip() or None,
            "review_comment_message": (r.get("review_comment_message") or "").strip() or None,
            "tags": [],
            "helpful_votes": 0,
            "verified_purchase": True,
            "device": "unknown",
            "media": {"has_photo": False, "photo_count": 0},
            "model_version": "olist-raw",
        }
        doc = {
            "_id": r["review_id"],
            "review_id": r["review_id"],
            "order_id": oid,
            "customer_id": meta["customer_id"],
            "dt": meta["dt"],
            "order_status": meta["status"],
            "review_creation_date": _fmt_ts(_parse_ts(r.get("review_creation_date"))),
            "review_answer_timestamp": _fmt_ts(_parse_ts(r.get("review_answer_timestamp"))),
            "payload_json": json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            "schema_version": "v1",
            "source_mode": DATA_SOURCE_RAW,
        }
        b = _bucket("drift:review", 42, idx)
        if b < 35:
            doc.pop("payload_json", None)
            drift["missing_payload_json"] += 1
        elif b < 88:
            doc["payload_json"] = doc["payload_json"][: max(12, len(doc["payload_json"]) // 2)]
            drift["malformed_payload_json"] += 1
        elif b < 108:
            doc["legacy_channel"] = "app_v1"
            doc["legacy_flags"] = ["migrated_from_legacy"]
            drift["legacy_extra_fields"] += 1
        review_docs.append(doc)

    geo_docs: list[dict[str, Any]] = []
    seen_zip: set[str] = set()
    for r in geo_raw:
        zp = str(r.get("geolocation_zip_code_prefix", "")).zfill(5)[-5:]
        key = f"{zp}:{r.get('geolocation_state', '').upper()}"
        if key in seen_zip:
            continue
        seen_zip.add(key)
        geo_docs.append({
            "_id": key,
            "zip_code_prefix": zp,
            "city": (r.get("geolocation_city") or "").strip().lower(),
            "state": (r.get("geolocation_state") or "").strip().upper(),
            "region": None,
            "lat": float(r["geolocation_lat"]),
            "lng": float(r["geolocation_lng"]),
            "precision": "raw_csv_dedup_by_city_state",
            "source_mode": DATA_SOURCE_RAW,
        })

    return {
        "customers": customers,
        "sellers": sellers,
        "products": products,
        "orders": orders,
        "order_items": order_items,
        "order_payments": order_payments,
        "order_reviews_docs": review_docs,
        "product_attributes_docs": product_attr_docs,
        "geolocation_docs": geo_docs,
        "drift": drift,
        "product_attr_drift": attr_drift,
    }


def run_raw(args, cfg, pg_conn, ms_conn, mongo_db) -> dict[str, Any]:
    t0 = time.perf_counter()
    raw_dir = Path(args.raw_dir)
    if not raw_dir.is_absolute():
        raw_dir = REPO_ROOT / raw_dir
    data = load_raw_dataset(raw_dir)
    meta: dict[str, Any] = {
        "mode": "raw",
        "data_source_tag": DATA_SOURCE_RAW,
        "raw_dir": str(raw_dir),
        "seed": args.seed,
        "scale": 1.0,
        "durations_sec": {},
        "drift": data["drift"],
    }

    ts = time.perf_counter()
    pg_init_schema(pg_conn)
    mssql_init_schema(ms_conn)
    mongo_reset(mongo_db)
    meta["durations_sec"]["schema_reset"] = round(time.perf_counter() - ts, 3)

    ts = time.perf_counter()
    pgs = {
        "customers": PgCopier(pg_conn, "customers", PG_TABLE_COLUMNS["customers"]),
        "sellers": PgCopier(pg_conn, "sellers", PG_TABLE_COLUMNS["sellers"]),
        "products": PgCopier(pg_conn, "products", PG_TABLE_COLUMNS["products"]),
        "orders": PgCopier(pg_conn, "orders", PG_TABLE_COLUMNS["orders"]),
        "order_items": PgCopier(pg_conn, "order_items", PG_TABLE_COLUMNS["order_items"]),
    }
    for tname, cp in pgs.items():
        for row in data[tname]:
            cp.add(row)
        cp.flush()
    pg_finalize(pg_conn)

    ms_writer = MssqlBatchWriter(ms_conn, MSSQL_TABLE, MSSQL_COLUMNS)
    for row in data["order_payments"]:
        ms_writer.add(row)
    ms_writer.flush()

    writers = {
        MONGO_GEO: MongoBatchWriter(mongo_db[MONGO_GEO]),
        MONGO_PRODUCT_ATTRS: MongoBatchWriter(mongo_db[MONGO_PRODUCT_ATTRS]),
        MONGO_REVIEWS: MongoBatchWriter(mongo_db[MONGO_REVIEWS]),
    }
    for doc in data["geolocation_docs"]:
        writers[MONGO_GEO].add(doc)
    for doc in data["product_attributes_docs"]:
        writers[MONGO_PRODUCT_ATTRS].add(doc)
    for doc in data["order_reviews_docs"]:
        writers[MONGO_REVIEWS].add(doc)
    for w in writers.values():
        w.flush()
    mongo_finalize(mongo_db)
    meta["durations_sec"]["load"] = round(time.perf_counter() - ts, 3)
    meta["drift"]["product_attributes"] = dict(data["product_attr_drift"])
    meta["stream_rows"] = {
        "customers": pgs["customers"].rows_written, "sellers": pgs["sellers"].rows_written,
        "products": pgs["products"].rows_written, "orders": pgs["orders"].rows_written,
        "order_items": pgs["order_items"].rows_written, "order_payments": ms_writer.rows_written,
        "order_reviews": writers[MONGO_REVIEWS].rows_written,
        "product_attributes": writers[MONGO_PRODUCT_ATTRS].rows_written,
        "geolocation": writers[MONGO_GEO].rows_written,
    }
    meta["distributions"] = {}
    meta["total_duration_sec"] = round(time.perf_counter() - t0, 3)
    return meta


# ---------------------------------------------------------------------------
# 实测统计（直接查询三源库，作为验收口径）
# ---------------------------------------------------------------------------
def _json_default(o: Any) -> Any:
    if isinstance(o, Decimal):
        return float(o)
    if isinstance(o, datetime):
        return o.strftime("%Y-%m-%d %H:%M:%S")
    return str(o)


def collect_pg_stats(conn) -> dict[str, Any]:
    out: dict[str, Any] = {"tables": {}}
    cur = conn.cursor()
    for table in ("customers", "sellers", "products", "orders", "order_items"):
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        cnt = cur.fetchone()[0]
        cur.execute(
            """SELECT column_name, data_type FROM information_schema.columns
               WHERE table_schema = 'public' AND table_name = %s ORDER BY ordinal_position""",
            (table,),
        )
        cols = cur.fetchall()
        cur.execute(f"SELECT * FROM {table} LIMIT 1")
        sample = cur.fetchone()
        colnames = [d[0] for d in cur.description]
        out["tables"][table] = {
            "rows": cnt,
            "columns": len(cols),
            "column_names": [c[0] for c in cols],
            "column_types": {c[0]: c[1] for c in cols},
            "sample": {k: _json_default(v) for k, v in zip(colnames, sample)} if sample else None,
        }
    cur.execute("SELECT MIN(dt), MAX(dt), COUNT(DISTINCT dt) FROM orders")
    out["dt_range"] = dict(zip(["min_dt", "max_dt", "distinct_dt"], cur.fetchone()))
    cur.execute("SELECT COUNT(*) FROM orders WHERE CAST(order_purchase_timestamp AS TIME) IN ('00:00:00', '23:59:59')")
    out["boundary_purchase_rows"] = cur.fetchone()[0]
    cur.execute("SELECT COALESCE(SUM(price + freight_value), 0) FROM order_items")
    out["items_total_amount"] = str(cur.fetchone()[0])
    cur.execute(
        """SELECT COUNT(*) FILTER (WHERE order_status = 'delivered' AND order_delivered_customer_date IS NOT NULL
                                      AND DATE(order_delivered_customer_date) > DATE(order_estimated_delivery_date)),
                  COUNT(*) FILTER (WHERE order_status = 'delivered')
           FROM orders"""
    )
    late_cnt, delivered_cnt = cur.fetchone()
    cur.execute(
        """WITH d AS (SELECT dt, COUNT(*) AS c FROM orders GROUP BY dt),
                  w AS (SELECT dt, c, AVG(c) OVER (ORDER BY dt ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) AS prev7 FROM d)
           SELECT ROUND(MIN(100.0 * (c - prev7) / prev7), 2), ROUND(MAX(100.0 * (c - prev7) / prev7), 2)
           FROM w WHERE prev7 IS NOT NULL"""
    )
    dev_min, dev_max = cur.fetchone()
    out["business_checks"] = {
        "delivered_orders": int(delivered_cnt),
        "late_delivery_orders": int(late_cnt),
        "late_delivery_rate_pct": round(100.0 * late_cnt / delivered_cnt, 2) if delivered_cnt else 0.0,
        "daily_orders_dev_pct_min": float(dev_min) if dev_min is not None else None,
        "daily_orders_dev_pct_max": float(dev_max) if dev_max is not None else None,
    }
    cur.close()
    return out


def collect_mssql_stats(conn) -> dict[str, Any]:
    out: dict[str, Any] = {"tables": {}}
    cur = conn.cursor()
    cur.execute("SELECT COUNT_BIG(*) FROM dbo.order_payments")
    cnt = cur.fetchone()[0]
    cur.execute(
        """SELECT c.name, t.name FROM sys.columns c JOIN sys.types t ON c.user_type_id = t.user_type_id
           JOIN sys.tables tb ON c.object_id = tb.object_id WHERE tb.name = 'order_payments'
           ORDER BY c.column_id"""
    )
    cols = cur.fetchall()
    cur.execute("SELECT TOP 1 * FROM dbo.order_payments ORDER BY order_id, payment_sequential")
    sample = cur.fetchone()
    names = [d[0] for d in cur.description]
    out["tables"][MSSQL_TABLE] = {
        "rows": cnt,
        "columns": len(cols),
        "column_names": [c[0] for c in cols],
        "column_types": {c[0]: c[1] for c in cols},
        "sample": {k: _json_default(v) for k, v in zip(names, sample)} if sample else None,
    }
    cur.execute("SELECT COALESCE(SUM(payment_value), 0) FROM dbo.order_payments")
    out["payments_total_amount"] = str(cur.fetchone()[0])
    cur.execute(
        """SELECT SUM(CASE WHEN CAST(payment_timestamp AS time) = '00:00:00' THEN 1 ELSE 0 END),
                  SUM(CASE WHEN CAST(payment_timestamp AS time) = '23:59:59' THEN 1 ELSE 0 END),
                  COUNT(DISTINCT payment_status)
           FROM dbo.order_payments"""
    )
    b0, b1, nstatus = cur.fetchone()
    out["boundary_payment_rows"] = {"at_00_00_00": int(b0 or 0), "at_23_59_59": int(b1 or 0)}
    out["distinct_payment_status"] = int(nstatus or 0)
    cur.execute("SELECT payment_status, COUNT(*) FROM dbo.order_payments GROUP BY payment_status ORDER BY 1")
    out["payment_status_counts"] = {r[0]: int(r[1]) for r in cur.fetchall()}
    cur.close()
    return out


def collect_mongo_stats(db) -> dict[str, Any]:
    out: dict[str, Any] = {"collections": {}}
    for coll_name in (MONGO_REVIEWS, MONGO_PRODUCT_ATTRS, MONGO_GEO):
        coll = db[coll_name]
        cnt = coll.count_documents({})
        # 顶层字段并集（含漂移产生的 legacy_* 字段）
        pipeline = [
            {"$project": {"kv": {"$objectToArray": "$$ROOT"}}},
            {"$unwind": "$kv"},
            {"$group": {"_id": "$kv.k"}},
            {"$sort": {"_id": 1}},
        ]
        fields = [d["_id"] for d in coll.aggregate(pipeline, allowDiskUse=True)]
        sample = coll.find_one()
        if sample and "_id" in sample:
            sample["_id"] = str(sample["_id"])
        out["collections"][coll_name] = {
            "documents": cnt,
            "top_level_fields": len(fields),
            "field_names": fields,
            "sample": sample,
        }
    out["schema_drift_observed"] = {
        "docs_without_payload_json": db[MONGO_REVIEWS].count_documents({"payload_json": {"$exists": False}}),
        "docs_with_payload_json_string": db[MONGO_REVIEWS].count_documents({"payload_json": {"$type": "string"}}),
        "docs_with_legacy_fields": db[MONGO_REVIEWS].count_documents({"legacy_channel": {"$exists": True}}),
        "attr_docs_without_tags": db[MONGO_PRODUCT_ATTRS].count_documents({"tags": {"$exists": False}}),
        "attr_docs_without_physical": db[MONGO_PRODUCT_ATTRS].count_documents({"physical": {"$exists": False}}),
    }
    return out


def cross_checks(pg_stats: dict[str, Any], ms_stats: dict[str, Any]) -> dict[str, Any]:
    items_total = Decimal(pg_stats["items_total_amount"])
    pay_total = Decimal(ms_stats["payments_total_amount"])
    diff = pay_total - items_total
    diff_rate = float(abs(diff) / items_total) if items_total else 0.0
    return {
        "items_total_amount": str(items_total),
        "payments_total_amount": str(pay_total),
        "diff_amount": str(diff),
        "diff_rate": diff_rate,
        "reconciled": diff == 0,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="BigData-Governance-AI-Ops multi-source init (T2)")
    parser.add_argument("--mode", choices=["synthetic", "raw"], default="synthetic",
                        help="synthetic=内置仿真（默认，方案 B）；raw=读取 Olist 原始 CSV（方案 A）")
    parser.add_argument("--raw-dir", default="data/raw", help="raw 模式 CSV 目录（相对仓库根目录）")
    parser.add_argument("--scale", "--scale-factor", dest="scale", type=float, default=1.0,
                        help="扩增倍数，默认 1.0 ≈ 10 万订单（仅 synthetic 模式生效）")
    parser.add_argument("--seed", type=int, default=42, help="随机种子，默认 42")
    parser.add_argument("--end-date", default=None,
                        help="分区窗口结束锚点 YYYY-MM-DD（默认执行当日；窗口为 [anchor-180d, anchor-1d]）")
    parser.add_argument("--stats-out", default="logs/t2_source_stats.json", help="统计摘要 JSON 输出路径")
    args = parser.parse_args(argv)

    if not (0.001 <= args.scale <= 20.0):
        print("[ERROR] --scale 必须在 [0.001, 20.0] 之间", file=sys.stderr)
        return 2
    if args.mode == "raw" and abs(args.scale - 1.0) > 1e-9:
        print("[ERROR] --mode raw 仅支持 --scale 1.0（扩增请使用 --mode synthetic）", file=sys.stderr)
        return 2
    if args.end_date:
        try:
            args.end_date = date.fromisoformat(args.end_date)
        except ValueError:
            print("[ERROR] --end-date 格式应为 YYYY-MM-DD", file=sys.stderr)
            return 2

    cfg = load_config()
    t_all = time.perf_counter()
    pg_conn = ms_conn = mongo_client = None
    try:
        pg_conn = connect_pg(cfg)
        ms_conn = connect_mssql(cfg)
        mongo_client = connect_mongo(cfg)
        mongo_db = mongo_client[cfg["mongo"]["dbname"]]

        if args.mode == "synthetic":
            meta = run_synthetic(args, cfg, pg_conn, ms_conn, mongo_db)
        else:
            meta = run_raw(args, cfg, pg_conn, ms_conn, mongo_db)

        pg_stats = collect_pg_stats(pg_conn)
        ms_stats = collect_mssql_stats(ms_conn)
        mongo_stats = collect_mongo_stats(mongo_db)
        checks = cross_checks(pg_stats, ms_stats)

        stats: dict[str, Any] = {
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "data_source_tag": meta["data_source_tag"],
            "mode": meta["mode"],
            "seed": meta["seed"],
            "scale": meta["scale"],
            "partition_window": meta.get("partition_window"),
            "durations_sec": meta["durations_sec"],
            "total_duration_sec": meta["total_duration_sec"],
            "wall_clock_sec": round(time.perf_counter() - t_all, 3),
            "target_rows": meta.get("target_rows", {}),
            "stream_rows": meta.get("stream_rows", {}),
            "sources": {
                "postgresql": {
                    "host": cfg["pg"]["host"], "port": cfg["pg"]["port"], "database": cfg["pg"]["dbname"],
                    **pg_stats,
                },
                "sqlserver": {
                    "host": cfg["mssql"]["host"], "port": cfg["mssql"]["port"], "database": cfg["mssql"]["dbname"],
                    **ms_stats,
                },
                "mongodb": {
                    "host": cfg["mongo"]["host"], "port": cfg["mongo"]["port"], "database": cfg["mongo"]["dbname"],
                    **mongo_stats,
                },
            },
            "cross_checks": checks,
            "distributions": meta.get("distributions", {}),
            "schema_drift_injected": {k: (dict(v) if isinstance(v, Counter) else v) for k, v in meta["drift"].items()},
        }

        out_path = Path(args.stats_out)
        if not out_path.is_absolute():
            out_path = REPO_ROOT / out_path
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(stats, ensure_ascii=False, indent=2, default=_json_default), encoding="utf-8")

        # ---- 控制台摘要 ----
        print("=" * 78)
        print(f"[init_sources] mode={meta['mode']} data_source={meta['data_source_tag']} seed={meta['seed']} scale={meta['scale']}")
        if meta.get("partition_window"):
            print(f"[init_sources] partition_window={meta['partition_window'][0]} ~ {meta['partition_window'][1]}")
        for src_label, src in (("PostgreSQL", stats["sources"]["postgresql"]),
                               ("SQL Server", stats["sources"]["sqlserver"])):
            print(f"--- {src_label} ({src['database']}) ---")
            for tname, tinfo in src["tables"].items():
                print(f"  {tname:<16} rows={tinfo['rows']:<9} columns={tinfo['columns']}")
        print(f"--- MongoDB ({stats['sources']['mongodb']['database']}) ---")
        for cname, cinfo in stats["sources"]["mongodb"]["collections"].items():
            print(f"  {cname:<20} docs={cinfo['documents']:<9} top_level_fields={cinfo['top_level_fields']}")
        print(f"[init_sources] cross-check: items_total={checks['items_total_amount']} "
              f"payments_total={checks['payments_total_amount']} diff={checks['diff_amount']} reconciled={checks['reconciled']}")
        print(f"[init_sources] total_duration_sec={meta['total_duration_sec']}  stats -> {out_path}")
        print("=" * 78)
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] init_sources failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise
    finally:
        for c in (pg_conn, ms_conn):
            if c is not None:
                try:
                    c.close()
                except Exception:  # noqa: BLE001
                    pass
        if mongo_client is not None:
            mongo_client.close()


if __name__ == "__main__":
    sys.exit(main())