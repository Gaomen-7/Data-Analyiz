# T9 ai-rca-service 镜像：FastAPI + 限源 RAG（ChromaDB 离线确定性 Embedding）+ sqlglot 安全门禁 + LLM 熔断降级
# 说明：不预下载任何 Embedding 模型权重；运行期完全离线可构建/可检索。
FROM python:3.11-slim

ARG PIP_INDEX_URL=https://pypi.org/simple
ARG PIP_DEFAULT_TIMEOUT=120

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_INDEX_URL=${PIP_INDEX_URL} \
    PIP_DEFAULT_TIMEOUT=${PIP_DEFAULT_TIMEOUT} \
    PYTHONPATH=/app \
    DOCS_DIR=/app/docs \
    LOGS_DIR=/app/logs \
    CHROMA_DB_DIR=/app/chroma_db \
    DQ_DATA_ROOT=/data/hdfs_warehouse

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 容器内运行仓库全量 pytest 所需的 ML 单测依赖（独立层，服务运行期不导入）
# 优先使用本地 wheelhouse（test_wheels/*.whl，已 .gitignore，用于网络不稳定时离线可复现构建）；缺省回退在线安装
COPY requirements-test.txt /app/requirements-test.txt
COPY test_wheels /wheels
RUN if ls /wheels/*.whl >/dev/null 2>&1; then \
        pip install --no-cache-dir --no-index --find-links /wheels -r /app/requirements-test.txt; \
    else \
        pip install --no-cache-dir --retries 10 --timeout 180 --index-url https://pypi.org/simple -r /app/requirements-test.txt; \
    fi && rm -rf /wheels

COPY . /app

EXPOSE 8000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]