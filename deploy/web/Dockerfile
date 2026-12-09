# P9-T1: web UI. Stage 1 builds the Vite bundle, stage 2 serves it with nginx and proxies the API paths to the `api` Service.
# Build from the repository root:  docker build -f deploy/web/Dockerfile -t adaptive-rec/web:<tag> .
FROM node:20-alpine AS build
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/index.html web/vite.config.js ./
COPY web/src ./src
RUN npm run build

FROM nginx:1.27-alpine
COPY deploy/web/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /web/dist /usr/share/nginx/html
EXPOSE 80
