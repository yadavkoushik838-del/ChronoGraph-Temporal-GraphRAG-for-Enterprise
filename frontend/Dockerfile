FROM node:22-alpine AS builder

WORKDIR /app

ARG NEXT_PUBLIC_API_URL=http://localhost:8000
ENV NEXT_PUBLIC_API_URL=$NEXT_PUBLIC_API_URL

COPY package*.json ./
RUN npm ci

COPY . .
RUN npm run build

FROM node:22-alpine AS runner

WORKDIR /app
ENV NODE_ENV=production \
    HOME=/tmp

RUN addgroup -S chronograph && adduser -S -G chronograph -h /app chronograph

COPY --from=builder --chown=chronograph:chronograph /app/package*.json ./
COPY --from=builder --chown=chronograph:chronograph /app/node_modules ./node_modules
COPY --from=builder --chown=chronograph:chronograph /app/.next ./.next
COPY --from=builder --chown=chronograph:chronograph /app/next.config.ts ./next.config.ts

RUN chown chronograph:chronograph /app

USER chronograph

EXPOSE 3000

CMD ["npm", "run", "start"]
