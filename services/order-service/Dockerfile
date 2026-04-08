FROM node:20-alpine

WORKDIR /app

COPY services/order-service/package*.json ./
RUN npm ci --only=production

COPY services/order-service/src ./src

# Proto files are shared across services — copy them to the expected relative path
COPY proto ./proto

RUN addgroup -S appgroup && adduser -S appuser -G appgroup
USER appuser

EXPOSE 3001

CMD ["node", "src/index.js"]
