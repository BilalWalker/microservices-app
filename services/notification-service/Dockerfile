FROM node:20-alpine

WORKDIR /app

COPY services/notification-service/package*.json ./
RUN npm ci --only=production

COPY services/notification-service/src ./src

RUN addgroup -S appgroup && adduser -S appuser -G appgroup
USER appuser

CMD ["node", "src/index.js"]
