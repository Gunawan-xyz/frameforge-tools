// Lumina Render - worker render CPU.
// Jalan di tiap InstaBox dan runner bantuan. Mengambil job dari
// antrean, mengunduh media pengguna lewat URL bertanda loket bot,
// render, lalu mengunggah hasil ke loket. Bot utama di VPS yang
// mengirim hasil final ke pengguna.
// Worker TIDAK memegang token bot utama (audit 17 Des 2026
// temuan 14). Secret antreannya sendiri per peran: InstaBox memakai
// nilai QUEUE_SECRET_WORKER_CPU, runner nilai QUEUE_SECRET_RUNNER,
// keduanya diserahkan lewat env generik QUEUE_SECRET_WORKER.
// Env wajib: QUEUE_URL, QUEUE_SECRET_WORKER, WORKER_ID.

import { AM } from 'am-render';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
const execFileP = promisify(execFile);

const { QUEUE_URL, QUEUE_SECRET_WORKER: QUEUE_SECRET, WORKER_ID } = process.env;
for (const [name, value] of Object.entries({ QUEUE_URL, QUEUE_SECRET_WORKER: QUEUE_SECRET, WORKER_ID })) {
  if (!value) { console.error(`${name} belum diset`); process.exit(1); }
}
const QUEUE = QUEUE_URL.replace(/\/$/, '');
const TMP = path.resolve('data', 'worker-tmp');
fs.mkdirSync(TMP, { recursive: true });
// Registry font am-render mengingat path berkas yang pernah dimuat
// selama proses worker hidup. Font dari folder sementara job tidak
// boleh didaftarkan langsung: folder itu dihapus sesudah job selesai,
// lalu job berikutnya gagal ENOENT menunjuk font job lama walaupun
// presetnya tidak memakai font tersebut (Member 182 dan 199,
// 18 Des 2026). Salin font ke cache persisten berbasis hash isi dan
// daftarkan path cache itu.
const FONT_CACHE = path.resolve('data', 'font-cache');
fs.mkdirSync(FONT_CACHE, { recursive: true });
function salinFontPersisten(sumber) {
  const isi = fs.readFileSync(sumber);
  const hash = crypto.createHash('sha256').update(isi).digest('hex');
  const ext = path.extname(sumber).toLowerCase() || '.ttf';
  const tujuan = path.join(FONT_CACHE, `${hash}${ext}`);
  if (!fs.existsSync(tujuan) || fs.statSync(tujuan).size !== isi.length) {
    const sementara = `${tujuan}.${process.pid}.tmp`;
    fs.writeFileSync(sementara, isi);
    fs.renameSync(sementara, tujuan);
  }
  return tujuan;
}

const TIMEOUT_MS = { '360': 15 * 60_000, '480': 15 * 60_000, '720': 40 * 60_000, '1080': 90 * 60_000, '720-60': 80 * 60_000, '1080-60': 180 * 60_000, '720-120': 240 * 60_000, '1080-120': 360 * 60_000, 'orig': 90 * 60_000 };
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

async function queue(method, pathname, body) {
  const res = await fetch(`${QUEUE}${pathname}`, {
    method,
    headers: { 'content-type': 'application/json', authorization: `Bearer ${QUEUE_SECRET}` },
    body: body ? JSON.stringify(body) : undefined,
    signal: AbortSignal.timeout(30_000),
  });
  const json = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(`antrean ${pathname}: ${json.error || res.status}`);
  return json;
}

// Media pengguna diunduh dari loket bot lewat URL bertanda HMAC
// per berkas yang dibuat bot saat submit. Tanpa URL itu job tidak
// bisa dikerjakan dan dinyatakan gagal supaya antrean mencoba
// ulang, bukan diam-diam memakai token bot seperti dulu.
async function downloadMedia(photo, dest) {
  if (!photo?.url) throw new Error('URL media loket tidak ada di job');
  let lastErr;
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const res = await fetch(photo.url, { signal: AbortSignal.timeout(120_000) });
      if (!res.ok) throw new Error(`unduh media gagal: HTTP ${res.status}`);
      fs.writeFileSync(dest, Buffer.from(await res.arrayBuffer()));
      return;
    } catch (err) {
      lastErr = err;
      if (attempt < 2) await new Promise(r => setTimeout(r, 3000));
    }
  }
  throw lastErr;
}

// Hasil selalu diunggah ke loket bot lewat chunkUploadUrl
// bertanda per job, potongan maupun job utuh. Bot yang menyambung
// bila perlu dan mengirim video final ke pengguna.
async function unggahHasil(job, outFile) {
  if (!job.chunkUploadUrl) throw new Error('URL unggah loket tidak ada di job');
  const ukuran = fs.statSync(outFile).size;
  if (ukuran > 1024 * 1048576) throw new Error('hasil terlalu besar buat loket 413');
  let lastErr;
  for (let coba = 1; coba <= 4; coba++) {
    try {
      const up = await fetch(job.chunkUploadUrl, { method: 'POST',
        headers: { 'content-type': 'video/mp4', 'content-length': String(ukuran) },
        body: fs.createReadStream(outFile), duplex: 'half',
        signal: AbortSignal.timeout(600_000) });
      const uj = await up.json().catch(() => ({}));
      if (!up.ok || !uj.ok) throw new Error(`unggah loket HTTP ${up.status}`);
      return ukuran;
    } catch (err) {
      lastErr = err;
      if (/HTTP 413|terlalu besar/.test(err.message)) break;
      if (coba < 4) await new Promise(r => setTimeout(r, coba * 5000));
    }
  }
  throw lastErr || new Error('unggah hasil ke loket gagal');
}

async function processJob(job) {
  const dir = path.join(TMP, job.id);
  fs.mkdirSync(dir, { recursive: true });
  const outFile = path.join(dir, 'hasil.mp4');
  const started = Date.now();
  let cancelled = false;

  // Kemajuan render buat estimasi berjalan (16 Des 2026, arahan
  // Awan): am-render melaporkan frame selesai lewat onProgress,
  // etaDetik dihitung dari kecepatan nyata potongan ini, campuran
  // rata-rata sejak render mulai dan kecepatan 30 detik terakhir
  // supaya segmen berat/ringan preset ikut terbaca. Dikirim lewat
  // heartbeat, antrean memakainya menggantikan taksiran awal.
  let kemajuan = null;
  let renderMulaiAt = null;
  let sampelFrame = [];
  const onProgress = (p) => {
    const frameSelesai = Number(p?.currentFrame) || 0;
    const frameTotal = Number(p?.totalFrames) || job.frameCount || 0;
    const persen = Number.isFinite(Number(p?.progressPct))
      ? Math.min(100, Math.max(0, Number(p.progressPct)))
      : (frameTotal ? frameSelesai / frameTotal * 100 : 0);
    let etaDetik = null;
    if (renderMulaiAt && frameSelesai >= 5 && frameTotal > frameSelesai) {
      const sekarang = Date.now();
      const jalanMs = sekarang - renderMulaiAt;
      if (jalanMs >= 5000) {
        if (!sampelFrame.length || sekarang - sampelFrame[sampelFrame.length - 1].t >= 5000) {
          sampelFrame.push({ t: sekarang, frame: frameSelesai });
          sampelFrame = sampelFrame.filter(s => sekarang - s.t <= 90_000);
        }
        const msPerFrameRata = jalanMs / frameSelesai;
        const lama = sampelFrame.find(s => sekarang - s.t >= 20_000 && frameSelesai > s.frame);
        const msPerFrameBaru = lama ? (sekarang - lama.t) / (frameSelesai - lama.frame) : null;
        const msPerFrame = msPerFrameBaru
          ? (msPerFrameRata + msPerFrameBaru) / 2 : msPerFrameRata;
        etaDetik = Math.round((frameTotal - frameSelesai) * msPerFrame / 1000);
      }
    }
    kemajuan = { persen: Math.round(persen * 10) / 10, frameSelesai, frameTotal,
      etaDetik, fase: 'render' };
  };

  const heartbeat = setInterval(async () => {
    try {
      const { job: fresh } = await queue('POST', `/jobs/${job.id}/heartbeat`,
        { workerId: WORKER_ID, ...(kemajuan ? { progress: kemajuan } : {}) });
      // Host tunnel loket bisa ganti di tengah render (restart
      // cloudflared): antrean menyegarkan URL job tiap heartbeat,
      // pakai yang terbaru buat unggah hasil.
      if (fresh.chunkUploadUrl) job.chunkUploadUrl = fresh.chunkUploadUrl;
      if (fresh.presetArchive?.url && job.presetArchive) job.presetArchive.url = fresh.presetArchive.url;
      if (fresh.status === 'cancelled') {
        // Render native tidak bisa dihentikan dari dalam proses, jadi
        // worker keluar dan systemd me-restart dalam keadaan bersih.
        // Di runner sekali jalan, proses keluar berarti runner mati.
        console.log(`job ${job.id} dibatalkan user, worker berhenti dan restart bersih`);
        process.exit(0);
      }
    } catch (err) { console.error('heartbeat gagal:', err.message); }
  }, 10_000);

  try {
    console.log(`job ${job.id} kualitas ${job.quality} mulai di ${WORKER_ID}`);
    const localPhotos = [];
    const slotDihapus = [];
    for (const [i, photo] of (job.photos || []).entries()) {
      if (photo.hapus) { slotDihapus.push(photo.slotId); continue; }
      const dest = path.join(dir, `media-${i}.${photo.kind === 'video' ? 'mp4' : 'jpg'}`);
      await downloadMedia(photo, dest);
      localPhotos.push({ slotId: photo.slotId, dest });
    }

    const render = (async () => {
      // API penafsir link kadang gagal sesaat (502/fetch failed) untuk
      // paket besar, coba lagi dua kali sebelum job dinyatakan gagal.
      // Jalur cepat: unduh arsip preset dari loket lewat tunnel,
      // verifikasi checksum, muat lokal. Gagal apa pun, fallback link.
      let loadedLocal = false;
      let folderFont = null;
      if (job.presetArchive?.url) {
        try {
          const t0 = Date.now();
          const res = await fetch(job.presetArchive.url, { signal: AbortSignal.timeout(180_000) });
          if (!res.ok) throw new Error(`HTTP ${res.status}`);
          const buf = Buffer.from(await res.arrayBuffer());
          const sha = crypto.createHash('sha256').update(buf).digest('hex');
          if (sha !== job.presetArchive.sha256) throw new Error('checksum beda');
          const tgz = path.join(dir, 'preset.tgz');
          fs.writeFileSync(tgz, buf);
          const dest = path.join(dir, 'preset');
          fs.mkdirSync(dest, { recursive: true });
          await execFileP('tar', ['-xzf', tgz, '-C', dest], { timeout: 120_000, killSignal: 'SIGKILL' });
          // project.json dari loket menyimpan path absolut mesin loket.
          // Di mesin worker lain path itu tidak ada, pemetaan media rusak
          // dan foto tidak menempel. Tulis ulang ke folder hasil ekstrak.
          try {
            const metaPath = path.join(dest, 'project.json');
            const meta = JSON.parse(fs.readFileSync(metaPath, 'utf8'));
            if (Array.isArray(meta.files)) {
              meta.files = meta.files.map(([name, filePath]) =>
                [name, path.join(dest, 'media', path.basename(String(filePath)))]);
              fs.writeFileSync(metaPath, JSON.stringify(meta));
            }
          } catch {}
          // Muat FOLDER-nya, bukan project.xml: folder membawa project.json
        // yang memetakan media, tanpa itu foto pengganti tidak menempel
        // dan audio hilang.
        await AM.loadPreset(dest);
          // Verifikasi pemetaan media terbaca: slot berkas video yang
          // terbaca sebagai image berarti project.json tidak terpakai,
          // foto pengganti tidak akan menempel dan audio hilang.
          // Kejadian nyata 12 Des 2026: potongan kedua balik ke foto
          // bawaan tanpa suara. Kalau begitu, buang cache, muat link.
          const badSlots = AM.getMediaSlots().filter(sl => /\.mp4$/i.test(sl.id) && sl.type === 'image');
          if (badSlots.length) throw new Error(`pemetaan media cache rusak (${badSlots.length} slot video terbaca image)`);
          folderFont = path.join(dest, 'fonts');
          loadedLocal = true;
          console.log(`preset dari cache loket ${(buf.length/1048576).toFixed(1)} MB, unduh+muat ${((Date.now()-t0)/1000).toFixed(1)} detik`);
        } catch (err) {
          console.log('cache loket gagal, muat dari link:', String(err.message).slice(0, 120));
        }
      }
      if (!loadedLocal && /^xml:[a-f0-9]{64}$/.test(String(job.presetUrl || ''))) {
        throw new Error('arsip preset XML gagal dimuat, tidak ada link cadangan');
      }
      let loadErr;
      for (let attempt = 0; !loadedLocal && attempt < 3; attempt++) {
        try { await AM.loadPreset(job.presetUrl, job.projectName || undefined); loadErr = null; break; }
        catch (err) {
          loadErr = err;
          console.log(`loadPreset gagal percobaan ${attempt + 1}: ${String(err.message).slice(0, 120)}`);
          if (attempt < 2) await new Promise(r => setTimeout(r, 5000));
        }
      }
      if (loadErr) throw loadErr;
      // Font preset dari arsip loket folder fonts/: tanpa didaftarkan
      // teks lirik jatuh ke font bawaan (kasus Awan 18 Des 2026,
      // Heavitas hilang). Nama yang diminta getFonts, berkasnya
      // nama font impor persis atau google-<keluarga>-<berat>.ttf.
      try {
        const berkasFont = folderFont && fs.existsSync(folderFont)
          ? fs.readdirSync(folderFont) : [];
        for (const f of AM.getFonts()) {
          if (f.loaded) continue;
          let namaBerkas = String(f.name).replace(/^imported\?name=/, '');
          const mg = String(f.name).match(/^googlefonts\?name=([^&]+)(?:&weight=(\d+))?(?:&italic=(\d))?/);
          if (mg) {
            namaBerkas = `google-${decodeURIComponent(mg[1]).replace(/[^A-Za-z0-9]+/g, '')}-${mg[2] || 400}${mg[3] === '1' ? '-italic' : ''}.ttf`;
          }
          const cocok = berkasFont.find(b => b === namaBerkas)
            || berkasFont.find(b => b.toLowerCase() === namaBerkas.toLowerCase());
          if (cocok) {
            const fontPersisten = salinFontPersisten(path.join(folderFont, cocok));
            await AM.loadFont(f.name, fontPersisten);
            console.log('font preset dimuat:', f.name);
          } else {
            console.log('font preset tidak ada di arsip:', f.name);
          }
        }
      } catch (err) {
        console.log('muat font preset gagal:', String(err.message).slice(0, 120));
      }
      const info = AM.getState();
      for (const p of localPhotos) await AM.applyMedia(p.slotId, p.dest);
      // Hapus media slot (/amset n hapus): layer pemakai slot
      // disembunyikan, efeknya (chromakey, shadow) ikut hilang dan
      // struktur preset utuh. Layer tidak ketemu (media bersarang),
      // cadangan ganti medianya PNG transparan 1x1.
      for (const slotId of slotDihapus) {
        const layerSlot = AM.getLayers().filter(l => l.mediaId === slotId);
        if (layerSlot.length) {
          for (const l of layerSlot) AM.setLayerVisibility(l.key, false);
          console.log('slot dihapus, layer disembunyikan:', slotId, layerSlot.length);
        } else {
          const kosong = path.join(dir, 'transparan.png');
          fs.writeFileSync(kosong, Buffer.from(
            'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8DwHwAFAAH/q842iQAAAABJRU5ErkJggg==',
            'base64'));
          await AM.applyMedia(slotId, kosong);
          console.log('slot dihapus, media jadi transparan:', slotId);
        }
      }
      console.log(`slot terbaca: ${AM.getMediaSlots().map(sl => sl.type).join(',')}, foto diterapkan ${localPhotos.length}`);
      // Layar intro promosi kreator: grup embedScene di detik awal yang
      // namanya sendiri menyuruh menghapus, misalnya "100% AMAN, KALO UDH
      // BACA HAPUS AJA" (preset xverrprst, 12 Des 2026). Sembunyikan
      // supaya video langsung mulai dari isinya, bukan layar hitam promo.
      try {
        for (const l of AM.getLayers()) {
          if (l.type === 'embedScene' && l.startMs === 0 && l.endMs <= 5000
              && /hapus|aman|wajib|promo/i.test(l.name || '')) {
            AM.setLayerVisibility(l.key, false);
            console.log('intro promo disembunyikan:', l.name);
          }
        }
      } catch (err) { console.log('sembunyi intro gagal:', String(err.message).slice(0, 120)); }
      for (const t of job.texts || []) {
        try { await AM.setText(t.key, t.text); }
        catch (err) { console.log('setText gagal:', String(err.message).slice(0, 120)); }
      }
      // Tinggi target digeser sampai lebar hasilnya genap, H.264 menolak
      // dimensi ganjil. Contoh 360p portrait 9:16 lebarnya 202,5, jadi
      // dipakai tinggi 362 yang lebarnya 204.
      const evenHeight = (target) => {
        for (let h = target; h < target + 8; h += 2) {
          if (Math.round((h * info.width) / info.height) % 2 === 0) return h;
        }
        return target;
      };
      const opts = job.quality === '360' ? { height: evenHeight(360) }
        : job.quality === '480' ? { height: evenHeight(480) }
        : job.quality === 'orig' ? { resolution: info.width }
        : { resolution: Number(job.quality.split('-')[0]) };
      if (job.quality.endsWith('-120')) opts.fps = 120;
      else if (job.quality.endsWith('-60')) opts.fps = 60;
      if (job.chunkCount > 1) { opts.startMs = job.startMs; opts.durationMs = job.durationMs; }
      // Preset tanpa audio bawaan: tanpa ini am-render menolak render
      // "All audio sources are missing" (kejadian 13 Des 2026).
      if (!info.hasAudio) opts.audio = false;
      try {
        renderMulaiAt = Date.now(); sampelFrame = []; kemajuan = null;
        return await AM.renderVideo({ outputFile: outFile, overwrite: true, ...opts, onProgress });
      } catch (err) {
        // Preset ber-audio pun bisa gagal di potongan yang segmen audionya
        // kosong, atau layout channel audionya tidak didukung FFmpeg
        // (mis. "2 channels (LFE+LFE2)" + auto_aresample, Member 91
        // 15 Des 2026), atau audio bersarang yang di-retime
        // ("Retimed nested audio is unsupported", Member 54 15 Des 2026).
        // Ulangi sunyi; audio final dipasang loket dari
        // trek utuh cache, atau crossfade potongan lain saat digabung.
        if (!/audio sources are missing|channel layout.*not supported|auto_aresample|retimed nested audio/i.test(err.message)) throw err;
        console.log('audio potongan bermasalah, ulangi render sunyi:', String(err.message).slice(0, 160));
        renderMulaiAt = Date.now(); sampelFrame = []; kemajuan = null;
        return AM.renderVideo({ outputFile: outFile, overwrite: true, ...opts, audio: false, onProgress });
      }
    })();

    // Keterbatasan: Promise.race tidak bisa membunuh render native yang macet.
    // Kalau timeout, job ditandai gagal lalu proses keluar supaya systemd
    // me-restart worker dalam keadaan bersih.
    let timer;
    const timeout = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('TIMEOUT_RENDER')), Math.max(TIMEOUT_MS[job.quality] || TIMEOUT_MS['720'], job.timeoutMs || 0));
    });
    let result;
    try {
      result = await Promise.race([render, timeout]);
    } finally { clearTimeout(timer); }

    if (cancelled) {
      console.log(`job ${job.id} dibatalkan user, hasil tidak dikirim`);
      return;
    }

    const renderSeconds = Math.round((Date.now() - started) / 1000);
    // Render selesai, tinggal unggah/kirim: estimasi jangan balik ke
    // taksiran awal yang jauh lebih besar.
    kemajuan = { persen: 100, frameSelesai: job.frameCount || 0,
      frameTotal: job.frameCount || 0, etaDetik: 20, fase: 'kirim' };
    const sizeBytes = await unggahHasil(job, outFile);
    await queue('POST', `/jobs/${job.id}/complete`, {
      workerId: WORKER_ID,
      result: { chunkIndex: job.chunkIndex, uploaded: true,
        width: result.width, height: result.height,
        frameCount: result.frameCount, renderSeconds,
        sizeBytes, workerId: WORKER_ID },
    });
    console.log(`job ${job.id} selesai dalam ${renderSeconds} detik`);
  } catch (err) {
    console.error(`job ${job.id} gagal:`, err.message);
    await queue('POST', `/jobs/${job.id}/fail`, { workerId: WORKER_ID, error: err.message }).catch(() => {});
    if (err.message === 'TIMEOUT_RENDER') {
      console.error('render timeout, worker keluar untuk di-restart systemd');
      process.exit(1);
    }
    if (/ENOENT.*worker-tmp.*preset[/\\]fonts/i.test(err.message)) {
      // Pertahanan terakhir bila registry font proses lama masih
      // menunjuk folder sementara job sebelumnya. Laporkan job ini
      // gagal dulu, lalu keluar supaya systemd me-restart bersih dan
      // jalur yang sama tidak menggagalkan member berikutnya.
      console.error('registry font worker keracunan path sementara, worker keluar untuk di-restart bersih');
      process.exit(1);
    }
    if (/GLES error|GL_INVALID|1281 !== 0/i.test(err.message)) {
      // Konteks grafis native sesudah error GLES (Member 32 16 Des
      // 2026) tidak bisa dipercaya lagi di proses yang sama. Keluar
      // supaya systemd me-restart worker bersih; potongannya sendiri
      // diantrekan ulang antrean ke worker lain. Di runner sekali
      // jalan proses memang berakhir sesudah job ini.
      console.error('error GLES, worker keluar untuk di-restart bersih');
      process.exit(1);
    }
  } finally {
    clearInterval(heartbeat);
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

console.log(`worker ${WORKER_ID} siap, antrean ${QUEUE}`);
// Mode sekali jalan (GitHub runner): klaim satu job, kerjakan, lalu keluar
// supaya runner mati sendiri. Klaim dicoba beberapa kali karena job mungkin
// baru saja diambil worker InstaBox.
if (process.env.ONCE === '1') {
  for (let i = 0; i < 6; i++) {
    const { job } = await queue('POST', '/claim', { workerId: WORKER_ID }).catch(() => ({ job: null }));
    if (job) { await processJob(job); process.exit(0); }
    await sleep(10_000);
  }
  console.log('tidak ada job untuk runner, keluar');
  process.exit(0);
}
while (true) {
  try {
    const { job } = await queue('POST', '/claim', { workerId: WORKER_ID });
    if (job) await processJob(job);
    else await sleep(10_000);
  } catch (err) {
    // Antrean/Telegram tidak terjangkau bukan alasan crash: tunggu lalu coba lagi.
    console.error('loop worker error:', err.message);
    await sleep(15_000);
  }
}
