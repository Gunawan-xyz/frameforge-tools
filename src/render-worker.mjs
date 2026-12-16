// Lumina Render - worker render (Fase 2, Jalur B Cloudflare).
// Jalan di tiap InstaBox. Mengambil job dari antrean Cloudflare,
// mengunduh foto user dari Telegram, render, kirim MP4 langsung ke user.
// Env wajib: TELEGRAM_BOT_TOKEN, QUEUE_URL, QUEUE_SECRET, WORKER_ID.

import { AM } from 'am-render';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
const execFileP = promisify(execFile);

const { TELEGRAM_BOT_TOKEN: TOKEN, QUEUE_URL, QUEUE_SECRET, WORKER_ID } = process.env;
for (const [name, value] of Object.entries({ TELEGRAM_BOT_TOKEN: TOKEN, QUEUE_URL, QUEUE_SECRET, WORKER_ID })) {
  if (!value) { console.error(`${name} belum diset`); process.exit(1); }
}
const API = `https://api.telegram.org/bot${TOKEN}`;
const QUEUE = QUEUE_URL.replace(/\/$/, '');
const TMP = path.resolve('data', 'worker-tmp');
fs.mkdirSync(TMP, { recursive: true });

const TIMEOUT_MS = { '360': 15 * 60_000, '480': 15 * 60_000, '720': 40 * 60_000, '1080': 90 * 60_000, '720-60': 80 * 60_000, '1080-60': 180 * 60_000, '720-120': 240 * 60_000, '1080-120': 360 * 60_000, 'orig': 90 * 60_000 };
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

async function queue(method, pathname, body) {
  const res = await fetch(`${QUEUE}${pathname}`, {
    method,
    headers: { 'content-type': 'application/json', authorization: `Bearer ${QUEUE_SECRET}` },
    body: body ? JSON.stringify(body) : undefined,
  });
  const json = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(`antrean ${pathname}: ${json.error || res.status}`);
  return json;
}

async function tg(method, body) {
  const res = await fetch(`${API}/${method}`, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
  });
  const json = await res.json();
  if (!json.ok) throw new Error(`${method}: ${json.description}`);
  return json.result;
}

async function downloadPhoto(fileId, dest) {
  // Fetch sesaat gagal pernah membatalkan satu potongan dari 12 dan
  // seluruh pesanan ikut gagal (12 Des 2026). Coba tiga kali.
  let lastErr;
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const file = await tg('getFile', { file_id: fileId });
      const res = await fetch(`https://api.telegram.org/file/bot${TOKEN}/${file.file_path}`);
      if (!res.ok) throw new Error(`unduh foto gagal: HTTP ${res.status}`);
      fs.writeFileSync(dest, Buffer.from(await res.arrayBuffer()));
      return;
    } catch (err) {
      lastErr = err;
      if (attempt < 2) await new Promise(r => setTimeout(r, 3000));
    }
  }
  throw lastErr;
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
    for (const [i, photo] of (job.photos || []).entries()) {
      const dest = path.join(dir, `media-${i}.${photo.kind === 'video' ? 'mp4' : 'jpg'}`);
      await downloadPhoto(photo.fileId, dest);
      localPhotos.push({ slotId: photo.slotId, dest });
    }

    const render = (async () => {
      // API penafsir link kadang gagal sesaat (502/fetch failed) untuk
      // paket besar, coba lagi dua kali sebelum job dinyatakan gagal.
      // Jalur cepat: unduh arsip preset dari loket lewat tunnel,
      // verifikasi checksum, muat lokal. Gagal apa pun, fallback link.
      let loadedLocal = false;
      if (job.presetArchive?.url) {
        try {
          const t0 = Date.now();
          const res = await fetch(job.presetArchive.url);
          if (!res.ok) throw new Error(`HTTP ${res.status}`);
          const buf = Buffer.from(await res.arrayBuffer());
          const sha = crypto.createHash('sha256').update(buf).digest('hex');
          if (sha !== job.presetArchive.sha256) throw new Error('checksum beda');
          const tgz = path.join(dir, 'preset.tgz');
          fs.writeFileSync(tgz, buf);
          const dest = path.join(dir, 'preset');
          fs.mkdirSync(dest, { recursive: true });
          await execFileP('tar', ['-xzf', tgz, '-C', dest]);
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
          loadedLocal = true;
          console.log(`preset dari cache loket ${(buf.length/1048576).toFixed(1)} MB, unduh+muat ${((Date.now()-t0)/1000).toFixed(1)} detik`);
        } catch (err) {
          console.log('cache loket gagal, muat dari link:', String(err.message).slice(0, 120));
        }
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
      const info = AM.getState();
      for (const p of localPhotos) await AM.applyMedia(p.slotId, p.dest);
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
    if (job.chunkCount > 1) {
      // Potongan diunggah langsung ke loket lewat tunnel, pengguna tidak
      // melihat pesan potongan. Gagal unggah, cadangan lewat Telegram.
      if (job.chunkUploadUrl) {
        try {
          let up = null, upErr = null;
          for (let coba = 1; coba <= 4; coba++) {
            try {
              up = await fetch(job.chunkUploadUrl, { method: 'POST',
                headers: { 'content-type': 'video/mp4' }, body: fs.readFileSync(outFile),
                signal: AbortSignal.timeout(120_000) });
              if (!up.ok) throw new Error(`HTTP ${up.status}`);
              break;
            } catch (e) { upErr = e; up = null; await new Promise(r => setTimeout(r, coba * 5000)); }
          }
          if (!up) throw upErr || new Error('unggah gagal');
          await queue('POST', `/jobs/${job.id}/complete`, {
            workerId: WORKER_ID,
            result: { chunkIndex: job.chunkIndex, uploaded: true,
              width: result.width, height: result.height,
              frameCount: result.frameCount, renderSeconds, workerId: WORKER_ID },
          });
          console.log(`job potongan ${job.id} selesai dalam ${renderSeconds} detik, terunggah ke loket`);
          return;
        } catch (err) {
          console.log('unggah potongan ke loket gagal, cadangan Telegram:', String(err.message).slice(0, 120));
        }
      }
      const form = new FormData();
      form.append('chat_id', String(job.chatId));
      form.append('caption', `Potongan render ${job.chunkIndex + 1}/${job.chunkCount}, akan disambung dan pesan ini dihapus otomatis.`);
      form.append('document', new Blob([fs.readFileSync(outFile)], { type: 'video/mp4' }), `potongan-${job.chunkIndex}.mp4`);
      const res = await fetch(`${API}/sendDocument`, { method: 'POST', body: form });
      const sent = await res.json();
      if (!sent.ok) throw new Error(`sendDocument: ${sent.description}`);
      await queue('POST', `/jobs/${job.id}/complete`, {
        workerId: WORKER_ID,
        result: { chunkIndex: job.chunkIndex, fileId: (sent.result.document || sent.result.video).file_id,
          messageId: sent.result.message_id, width: result.width, height: result.height,
          frameCount: result.frameCount, renderSeconds, workerId: WORKER_ID },
      });
      console.log(`job potongan ${job.id} selesai dalam ${renderSeconds} detik`);
      return;
    }
    const form = new FormData();
    form.append('chat_id', String(job.chatId));
    form.append('caption', `*Selesai\\.* ${result.width}x${result.height}, ${result.frameCount} frame, render ${renderSeconds} detik di ${WORKER_ID.startsWith('runner') ? 'Worker Bantuan' : { 'instabox-lyra': 'Worker 1', 'instabox-awan': 'Worker 2', 'instabox-awanophile': 'Worker 3', 'instabox-worker': 'Worker 4' }[WORKER_ID.replace(/-\d+$/, '')] || 'Worker'}\\.`);
    form.append('parse_mode', 'MarkdownV2');
    form.append('video', new Blob([fs.readFileSync(outFile)], { type: 'video/mp4' }), 'lumina-render.mp4');
    const res = await fetch(`${API}/sendVideo`, { method: 'POST', body: form });
    const sent = await res.json();
    if (!sent.ok) throw new Error(`sendVideo: ${sent.description}`);

    await queue('POST', `/jobs/${job.id}/complete`, {
      workerId: WORKER_ID,
      result: { width: result.width, height: result.height, frameCount: result.frameCount, renderSeconds, workerId: WORKER_ID, fileId: sent.result.video?.file_id },
    });
    console.log(`job ${job.id} selesai dalam ${renderSeconds} detik`);
  } catch (err) {
    console.error(`job ${job.id} gagal:`, err.message);
    await queue('POST', `/jobs/${job.id}/fail`, { workerId: WORKER_ID, error: err.message }).catch(() => {});
    if (err.message === 'TIMEOUT_RENDER') {
      console.error('render timeout, worker keluar untuk di-restart systemd');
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
