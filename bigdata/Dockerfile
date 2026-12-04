FROM node:20-alpine AS base

WORKDIR /usr/src/app

# Install curl for container healthcheck
RUN apk add --no-cache curl

# Copy package manifests first for better layer caching
COPY web-app/package*.json ./

RUN npm install --omit=dev

# Copy application source
COPY web-app/ ./

# Run as non-root user
USER node

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD curl -f http://localhost:8080/health || exit 1

CMD ["node", "server.js"]
