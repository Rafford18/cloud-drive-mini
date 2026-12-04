# Dockerfile — Cloud Drive Mini
FROM node:20-alpine

WORKDIR /app

# Install dependencies first (layer caching)
COPY package.json ./
RUN npm install --production

# Copy the rest of the project
COPY . .

EXPOSE 8080

CMD ["node", "server.js"]

