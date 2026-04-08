FROM node:20-alpine

# wget is used by the Docker health check
RUN apk add --no-cache wget

WORKDIR /app

COPY services/inventory-service/package*.json ./
RUN npm ci --only=production

COPY services/inventory-service/src ./src
COPY proto ./proto

RUN addgroup -S appgroup && adduser -S appuser -G appgroup
USER appuser

# 50051 = gRPC, 8080 = HTTP health endpoint
EXPOSE 50051 8080

CMD ["node", "src/index.js"]
