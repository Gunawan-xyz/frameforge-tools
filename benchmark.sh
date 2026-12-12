#!/bin/bash
set -e
nproc; free -h | head -2
sudo apt-get update -qq && sudo apt-get install -y -qq ffmpeg libegl1 libgles2 libegl-mesa0 > /dev/null
mkdir -p ~/bench && cd ~/bench
[ -f package.json ] || npm init -y > /dev/null
[ -d node_modules/am-render ] || { curl -fsSL https://am.zervida.my.id/downloads/am-render.tgz -o am-render.tgz; npm install ./am-render.tgz; }
cat > bench.mjs << 'JS'
import { AM } from 'am-render';
const url = 'https://alightcreative.com/am/share/u/pI4CVgastcfloNOyEhWQRk9LD543/p/Kjt3LERDZ7-edc9072a303f9bf6';
let t = Date.now();
await AM.loadPreset(url);
console.log('MUAT_MS', Date.now() - t);
t = Date.now();
const r = await AM.renderVideo({ outputFile: '/tmp/bench.mp4', overwrite: true, resolution: 720, durationMs: 3000 });
console.log('RENDER_3DETIK_MS', Date.now() - t, 'frame', r.frameCount, 'core', r.report?.cpu?.corePercent);
JS
cd ~/bench && EGL_PLATFORM=surfaceless npx am-render setup --engine js; EGL_PLATFORM=surfaceless npx am-render doctor || true; ls -la node_modules/am-render/.native/package/dist/ || true
EGL_PLATFORM=surfaceless node bench.mjs
