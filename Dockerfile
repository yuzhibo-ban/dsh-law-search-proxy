# DSH Search Proxy · Generic Edition
# 单阶段镜像：仅复制运行所需文件，非 root 运行。
FROM node:22-alpine

ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=8080 \
    DATA_DIR=/app/data \
    LOG_DIR=/app/logs \
    LOG_LEVEL=info \
    TOOL_MODE=docs

WORKDIR /app

# 先拷依赖描述（本项目无第三方运行时依赖，保持层缓存友好）
COPY package.json ./
COPY dsh-search-proxy.js ./
COPY strategies.json ./
COPY lib ./lib

RUN mkdir -p /app/data /app/logs \
 && chown -R node:node /app

USER node

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||8080)+'/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

CMD ["node", "dsh-search-proxy.js"]
