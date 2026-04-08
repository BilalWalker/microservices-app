FROM node:20-alpine

WORKDIR /app

# Copy and install deps first — Docker layer cache means this only re-runs on package.json changes
COPY services/api-gateway/package*.json ./
RUN npm ci --only=production

# Copy application source
COPY services/api-gateway/src ./src

# Run as non-root (production practice)
RUN addgroup -S appgroup && adduser -S appuser -G appgroup
USER appuser

EXPOSE 3000

CMD ["node", "src/index.js"]
