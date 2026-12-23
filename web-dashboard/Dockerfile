# T10 看板生产镜像（多阶段构建：Node 构建生产包 → nginx:alpine 静态托管 + /api 反代至 ai-rca）
# 运行态容器 mem_limit 0.5g（512MiB）由 docker-compose.yml 约束，全栈 6 容器总限额 10.0 GiB。

# ---------- Stage 1: build ----------
FROM node:22-alpine AS build
WORKDIR /app

# 国内/离线构建可选：通过 --build-arg NPM_REGISTRY=... 指定镜像源，默认使用官方源
ARG NPM_REGISTRY=
COPY package.json package-lock.json ./
RUN if [ -n "$NPM_REGISTRY" ]; then npm config set registry "$NPM_REGISTRY"; fi \
    && npm ci --no-audit --no-fund --loglevel=error

COPY index.html vite.config.js ./
COPY src ./src
RUN npm run build

# ---------- Stage 2: runtime ----------
FROM nginx:1.27-alpine AS runtime
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html
EXPOSE 80
# 容器 healthcheck 在 docker-compose.yml 中定义（wget /healthz）
CMD ["nginx", "-g", "daemon off;"]