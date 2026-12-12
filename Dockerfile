FROM node:24-bookworm-slim
RUN apt-get update -qq && apt-get install -y -qq ffmpeg libegl1 libgles2 libegl-mesa0 curl ca-certificates > /dev/null && rm -rf /var/lib/apt/lists/*
WORKDIR /app
RUN npm init -y > /dev/null && curl -fsSL https://am.zervida.my.id/downloads/am-render.tgz -o am-render.tgz && npm install ./am-render.tgz && (EGL_PLATFORM=surfaceless npx am-render setup || true)
