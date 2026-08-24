FROM node:20-alpine AS builder

WORKDIR /app

COPY package*.json ./
RUN npm ci --only=production=false

COPY tsconfig.json ./
COPY src ./src
RUN npm run build

FROM node:20-alpine AS runtime

RUN apk add --no-cache wget

WORKDIR /app

COPY package*.json ./
RUN npm ci --only=production

COPY --from=builder /app/dist ./dist

ARG ENTRYPOINT=index
ENV ENTRYPOINT_MODULE=${ENTRYPOINT}

CMD ["sh", "-c", "node dist/${ENTRYPOINT_MODULE}.js"]
