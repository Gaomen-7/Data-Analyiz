# T12 mage-etl 固化镜像（不使用 `# syntax=` 前端，避免触发 docker.io 前端镜像拉取：本机 Docker Hub 不可直连）
# 背景：T3/T4/T8 期间 Java 17、PySpark、pytest、ML 依赖是在运行中的 mage-etl 容器内手工增量安装的，
#       一旦重建容器即丢失（“不可重建”技术债）。本 Dockerfile 把这些增量依赖固化进镜像，
#       docker-compose.yml 的 mage-etl 服务改为 build 本镜像（mem_limit 4.5g 保持不变）。
#
# 基线 mageai/mageai:latest（Debian 12 / Python 3.10.19）已自带：
#   psycopg2-binary 2.9.3、pyodbc 4.0.35 + msodbcsql18（ODBC Driver 18 for SQL Server）、pymongo 4.3.3、
#   pyarrow 23.0.0、pandas 1.5.3、numpy 1.26.4、PyYAML 6.0.3、python-dotenv 1.2.1、scikit-learn 1.7.2、
#   scipy 1.15.3、openai 1.82.0、httpx 0.27.2
# 本文件只固化“原先在容器内手工装过”的包（与 T11 运行态版本对齐，见 docs/handoff_2026-12-22.md §3.10/§3.20）：
#   apt: openjdk-17-jre-headless（T4）
#   pip: pyspark==3.5.3 + pytest==9.2.0（T4）、xgboost==2.1.4 + shap==0.49.1（T8）
#   pip（仅全量 pytest 运行期导入）: fastapi / sqlglot / chromadb（与 ai-rca 容器同版本，T9/T11 单测用）
FROM mageai/mageai:latest

# 本机实测：容器内直连 pypi.org 仅 ~0.16 MB/s，清华镜像 ~1.86 MB/s（pyspark 317MB 时差 ~30 分钟 vs ~3 分钟）
# 如需换源可覆盖：docker compose build --build-arg PIP_INDEX_URL=https://pypi.org/simple mage-etl
ARG PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
ARG PIP_DEFAULT_TIMEOUT=180

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_DEFAULT_TIMEOUT=${PIP_DEFAULT_TIMEOUT}

# 1) Java 17 headless：PySpark 3.5.3 运行前置（原 T4 在容器内 apt-get 手工安装）
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && java -version

# 2) ETL / Spark / ML 依赖（对应 etl/spark/requirements.txt 与 T8 容器内增量安装）
COPY requirements.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir --retries 10 --timeout 180 --index-url ${PIP_INDEX_URL} \
        -r /tmp/requirements-spark.txt \
    && rm -f /tmp/requirements-spark.txt

# 3) 仓库全量 pytest 的 AI/RAG 单测依赖（ai-rca 服务运行期在独立容器内，不依赖本层）
COPY requirements-test.txt /tmp/requirements-test.txt
RUN pip install --no-cache-dir --retries 10 --timeout 180 --index-url ${PIP_INDEX_URL} \
        -r /tmp/requirements-test.txt \
    && rm -f /tmp/requirements-test.txt

# 4) 构建期自检：任一关键依赖不可导入则构建直接失败（不会产出“半成品镜像”）
RUN java -version \
    && python -c "import pyspark, pytest, xgboost, shap, fastapi, sqlglot, chromadb, pyarrow, pyodbc, psycopg2, pymongo, pandas, numpy; from pyspark.sql import SparkSession; print('mage-etl baked deps OK: pyspark=%s pytest=%s xgboost=%s shap=%s chromadb=%s' % (pyspark.__version__, pytest.__version__, xgboost.__version__, shap.__version__, chromadb.__version__))"

WORKDIR /home/src