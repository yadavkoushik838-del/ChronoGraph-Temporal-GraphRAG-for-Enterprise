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
    HOSTNAME=0.0.0.0 \
    PORT=3000 \
    HOME=/tmp

# Apply Alpine security updates and remove unused package managers (npm/npx/corepack)
# from the runtime image; Next.js standalone server runs directly via `node server.js`.
RUN apk upgrade --no-cache \
    && rm -rf /usr/local/lib/node_modules/npm \
              /usr/local/lib/node_modules/corepack \
              /usr/local/bin/npm \
              /usr/local/bin/npx \
              /usr/local/bin/corepack \
    && addgroup -S chronograph \
    && adduser -S -G chronograph -h /app chronograph

COPY --from=builder --chown=chronograph:chronograph /app/.next/standalone ./
COPY --from=builder --chown=chronograph:chronograph /app/.next/static ./.next/static

USER chronograph

EXPOSE 3000

CMD ["node", "server.js"]
