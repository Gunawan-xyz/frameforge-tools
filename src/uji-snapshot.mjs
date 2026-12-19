// Uji snapshot engine: muat preset contoh memakai distDir snapshot
// saja, tanpa bundle publik. PRESET_URL bisa diganti lewat env.
import { createAM } from 'am-render';
import fs from 'node:fs';
import path from 'node:path';
const snapshot = path.resolve(process.env.AM_DIST_DIR || 'engine-snapshot');
if (!fs.existsSync(path.join(snapshot, 'manifest.json'))) {
  console.error('snapshot tidak ada:', snapshot);
  process.exit(1);
}
const AM = createAM({ cacheDir: path.resolve('.am-render-cache'), distDir: snapshot });
const url = process.env.PRESET_URL
  || 'https://alightcreative.com/am/share/u/pI4CVgastcfloNOyEhWQRk9LD543/p/Kjt3LERDZ7-edc9072a303f9bf6';
await AM.loadPreset(url);
const slots = AM.getMediaSlots ? AM.getMediaSlots() : [];
const info = {};
console.log('SNAPSHOT_OK', JSON.stringify({ title: info.title || info.name || null, slots: Array.isArray(slots) ? slots.length : null }));
