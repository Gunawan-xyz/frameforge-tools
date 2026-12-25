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

import { AM as AM_BAWAAN, createAM } from 'am-render';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import zlib from 'node:zlib';

// Bundle engine publik bisa berubah dan menolak preset dengan
// "no compatible production preset bundle" (20 Des 2026). Snapshot
// engine terakhir yang terbukti jalan disimpan di repo sebagai
// engine-snapshot.tgz, diekstrak workflow ke engine-snapshot/, dan
// dipakai sebagai distDir cadangan hanya bila bundle publik gagal.
// AM_DIST_DIR bisa menunjuk snapshot eksplisit.
const AM_CACHE_DIR = path.resolve(process.env.AM_CACHE_DIR || '.am-render-cache');
const AM_SNAPSHOT_DIR = process.env.AM_DIST_DIR
  ? path.resolve(process.env.AM_DIST_DIR)
  : path.resolve('engine-snapshot');
let AM = process.env.AM_DIST_DIR
  ? createAM({ cacheDir: AM_CACHE_DIR, distDir: AM_SNAPSHOT_DIR })
  : AM_BAWAAN;
let amSudahPin = Boolean(process.env.AM_DIST_DIR);
async function muatPresetAm(sumber, projectName) {
  try {
    return await AM.loadPreset(sumber, projectName);
  } catch (err) {
    if (amSudahPin || !/no compatible production preset bundle/i.test(String(err?.message || err))) {
      throw err;
    }
    if (!fs.existsSync(path.join(AM_SNAPSHOT_DIR, 'manifest.json'))) throw err;
    console.log('bundle engine publik tidak kompatibel, pakai snapshot engine:', AM_SNAPSHOT_DIR);
    AM = createAM({ cacheDir: AM_CACHE_DIR, distDir: AM_SNAPSHOT_DIR });
    amSudahPin = true;
    return AM.loadPreset(sumber, projectName);
  }
}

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

// === TAHAP2-MULAI ===
// Blok Tahap 2 worker, identik di worker CPU dan GPU: unduhan
// streaming berbatas ukuran, ekstrak tar preset tersaring, hash
// berkas, dan retensi font hash. Tanpa dependensi baru, hanya
// modul bawaan Node (fs, path, crypto, zlib).
const MB_BYTES = 1048576;
// Batas unduhan per jenis. Media dan audio kiriman user dibatasi
// bot 20 MB saat masuk, batas worker diberi ruang di atasnya tapi
// tetap tegas supaya URL loket yang salah atau berkas raksasa
// tidak memenuhi RAM/disk mesin render. Arsip preset sejalan
// batas total hasil ekstrak tar di bawah.
const BATAS_UNDUH_BYTES = {
  media: 64 * MB_BYTES,
  audio: 32 * MB_BYTES,
  arsip: 512 * MB_BYTES,
};
const BATAS_TAR = { entri: 2000, totalBytes: 512 * MB_BYTES, header: 10000 };

function galatBatasUkuran(pesan) {
  const err = new Error(pesan);
  err.batasUkuran = true;
  return err;
}

function catatDegradasi(daftar, item) {
  const bersih = { jenis: String(item.jenis || 'degradasi') };
  if (item.nama != null) bersih.nama = String(item.nama).slice(0, 200);
  if (item.pesan != null) bersih.pesan = String(item.pesan).slice(0, 200);
  daftar.push(bersih);
  console.log('degradasi', JSON.stringify(bersih));
  return bersih;
}

// Unduh streaming ke berkas, tidak pernah menampung seluruh isi
// di RAM. Melewati batas (content-length maupun isi nyata saat
// streaming) langsung gagal dengan pesan jelas dan berkas
// sebagian dibuang. Mengembalikan ukuran dan sha256 isi.
async function unduhStreaming(url, dest, opsi = {}) {
  const jenis = opsi.jenis || 'media';
  const batasBytes = opsi.batasBytes || BATAS_UNDUH_BYTES[jenis];
  if (!batasBytes) throw new Error(`jenis unduhan tidak dikenal: ${jenis}`);
  const label = opsi.label || jenis;
  const res = await fetch(url, { signal: AbortSignal.timeout(opsi.timeoutMs || 120_000) });
  if (!res.ok) throw new Error(`unduh ${label} gagal: HTTP ${res.status}`);
  const dinyatakan = Number(res.headers.get('content-length'));
  if (Number.isFinite(dinyatakan) && dinyatakan > batasBytes) {
    try { await res.body?.cancel(); } catch {}
    throw galatBatasUkuran(
      `unduhan ${label} ${(dinyatakan / MB_BYTES).toFixed(1)} MB melewati batas ${(batasBytes / MB_BYTES).toFixed(0)} MB`);
  }
  if (!res.body) throw new Error(`unduh ${label} gagal: badan respons kosong`);
  const sementara = `${dest}.unduh-${process.pid}-${crypto.randomBytes(4).toString('hex')}`;
  const hash = crypto.createHash('sha256');
  let sizeBytes = 0;
  const ws = fs.createWriteStream(sementara, { flags: 'wx' });
  // Error tulis (disk penuh, folder hilang) wajib tertangkap di
  // sini; tanpa pendengar, event error WriteStream menjatuhkan
  // seluruh proses worker.
  let galatTulis = null;
  ws.on('error', (err) => { galatTulis = err; });
  try {
    for await (const potong of res.body) {
      const buf = Buffer.isBuffer(potong) ? potong : Buffer.from(potong);
      sizeBytes += buf.length;
      if (sizeBytes > batasBytes) {
        throw galatBatasUkuran(
          `unduhan ${label} melewati batas ${(batasBytes / MB_BYTES).toFixed(0)} MB saat streaming`);
      }
      hash.update(buf);
      if (!ws.write(buf)) {
        await new Promise(r => { ws.once('drain', r); ws.once('error', r); });
      }
      if (galatTulis) throw galatTulis;
    }
    await new Promise((resolve) => { ws.end(resolve); });
    if (galatTulis) throw galatTulis;
    fs.renameSync(sementara, dest);
  } catch (err) {
    ws.destroy();
    fs.rmSync(sementara, { force: true });
    throw err;
  }
  return { sizeBytes, sha256: hash.digest('hex') };
}

async function sha256Berkas(berkas) {
  const hash = crypto.createHash('sha256');
  for await (const potong of fs.createReadStream(berkas)) hash.update(potong);
  return hash.digest('hex');
}

// Saring satu path entri tar. Menolak path absolut, drive letter
// bertitik dua, backslash, dan komponen .. supaya hasil ekstrak
// tidak pernah keluar folder tujuan. Mengembalikan komponen
// bersih tanpa '.' dan segmen kosong.
function saringPathTar(namaMentah) {
  const nama = String(namaMentah ?? '');
  if (!nama || nama.includes('\0')) throw new Error('entri tar tanpa nama sah');
  if (nama.startsWith('/') || nama.startsWith('\\')) {
    throw new Error(`entri tar path absolut ditolak: ${nama.slice(0, 120)}`);
  }
  if (/^[A-Za-z]:/.test(nama)) {
    throw new Error(`entri tar drive letter ditolak: ${nama.slice(0, 120)}`);
  }
  if (nama.includes('\\')) {
    throw new Error(`entri tar backslash ditolak: ${nama.slice(0, 120)}`);
  }
  const komponen = [];
  for (const segmen of nama.split('/')) {
    if (segmen === '' || segmen === '.') continue;
    if (segmen === '..') {
      throw new Error(`entri tar komponen .. ditolak: ${nama.slice(0, 120)}`);
    }
    komponen.push(segmen);
  }
  if (!komponen.length) throw new Error(`entri tar path kosong ditolak: ${nama.slice(0, 120)}`);
  return komponen;
}

function bacaTeksTar(blok, mulai, panjang) {
  const mentah = blok.subarray(mulai, mulai + panjang);
  const akhir = mentah.indexOf(0);
  return mentah.subarray(0, akhir === -1 ? panjang : akhir).toString('utf8');
}

function bacaUkuranTar(blok) {
  const mentah = blok.subarray(124, 136);
  if (mentah[0] & 0x80) {
    // Ukuran base-256 gaya GNU untuk berkas sangat besar.
    let nilai = 0n;
    mentah.forEach((byte, i) => { nilai = (nilai << 8n) | BigInt(i === 0 ? byte & 0x7f : byte); });
    if (nilai > BigInt(Number.MAX_SAFE_INTEGER)) throw new Error('entri tar ukuran tidak masuk akal');
    return Number(nilai);
  }
  const teks = mentah.toString('ascii').replace(/\0.*$/, '').trim();
  if (!/^[0-7]+$/.test(teks)) throw new Error('entri tar ukuran rusak');
  return parseInt(teks, 8);
}

function cekChecksumTar(blok) {
  const teks = blok.subarray(148, 156).toString('ascii').replace(/\0.*$/, '').trim();
  if (!/^[0-7]+$/.test(teks)) throw new Error('header tar checksum rusak');
  const dinyatakan = parseInt(teks, 8);
  let takBertanda = 0;
  let bertanda = 0;
  for (let i = 0; i < 512; i++) {
    const byte = i >= 148 && i < 156 ? 0x20 : blok[i];
    takBertanda += byte;
    bertanda += byte > 127 ? byte - 256 : byte;
  }
  if (dinyatakan !== takBertanda && dinyatakan !== bertanda) {
    throw new Error('header tar checksum tidak cocok, arsip rusak');
  }
}

// Ekstrak tar.gz preset secara manual dan streaming. Hanya
// berkas reguler dan folder yang ditulis, mode tar diabaikan.
// Symlink, hardlink, device, fifo, sparse, dan tipe lain
// ditolak. Jumlah entri dan total ukuran hasil ekstrak dibatasi
// sebelum isi ditulis, jadi arsip jahat atau zip-bomb berhenti
// di header, bukan sesudah disk penuh.
async function ekstrakTarGzAman(tgz, dest, opsi = {}) {
  const batasEntri = opsi.batasEntri || BATAS_TAR.entri;
  const batasTotal = opsi.batasTotalBytes || BATAS_TAR.totalBytes;
  const batasHeader = opsi.batasHeader || BATAS_TAR.header;
  fs.mkdirSync(dest, { recursive: true });
  if (fs.lstatSync(dest).isSymbolicLink()) throw new Error('folder tujuan ekstrak adalah symlink');
  const akar = path.resolve(dest);
  let jumlahEntri = 0;
  let jumlahHeader = 0;
  let totalBytes = 0;
  const sudahAda = new Set();
  let namaPanjang = null;
  let pathPax = null;
  let sisa = Buffer.alloc(0);
  let aktif = null;

  const siapkanFolder = (komponen) => {
    let kini = akar;
    for (const segmen of komponen) {
      kini = path.join(kini, segmen);
      let st = null;
      try { st = fs.lstatSync(kini); } catch {}
      if (st) {
        if (st.isSymbolicLink() || !st.isDirectory()) {
          throw new Error(`jalur ekstrak terhalang bukan folder: ${komponen.join('/')}`);
        }
      } else {
        fs.mkdirSync(kini, { mode: 0o755 });
      }
    }
    return kini;
  };

  const mulaiEntri = (blok) => {
    jumlahHeader++;
    if (jumlahHeader > batasHeader) {
      throw galatBatasUkuran(`arsip tar melewati batas ${batasHeader} header`);
    }
    cekChecksumTar(blok);
    const tipe = String.fromCharCode(blok[156] || 0x30);
    const ukuran = bacaUkuranTar(blok);
    let nama = bacaTeksTar(blok, 0, 100);
    const prefix = bacaTeksTar(blok, 345, 155);
    if (prefix) nama = `${prefix}/${nama}`;
    if (namaPanjang != null) { nama = namaPanjang; namaPanjang = null; }
    if (pathPax != null) { nama = pathPax; pathPax = null; }
    const data = { tipe, ukuran, tersisa: ukuran,
      bantalan: (512 - (ukuran % 512)) % 512, ws: null, kumpul: null, nama };
    if (tipe === 'L' || tipe === 'x' || tipe === 'g') {
      if (ukuran > MB_BYTES) throw new Error('header tar panjang/pax terlalu besar');
      data.kumpul = [];
      return data;
    }
    if (tipe === '1') throw new Error(`entri tar hardlink ditolak: ${nama.slice(0, 120)}`);
    if (tipe === '2') throw new Error(`entri tar symlink ditolak: ${nama.slice(0, 120)}`);
    if (tipe !== '0' && tipe !== '\0' && tipe !== '5') {
      throw new Error(`entri tar tipe ${JSON.stringify(tipe)} ditolak: ${nama.slice(0, 120)}`);
    }
    const komponen = saringPathTar(nama);
    jumlahEntri++;
    if (jumlahEntri > batasEntri) {
      throw galatBatasUkuran(`arsip tar melewati batas ${batasEntri} entri`);
    }
    const kunci = komponen.join('/');
    if (tipe === '5') {
      siapkanFolder(komponen);
      sudahAda.add(kunci);
      return data;
    }
    totalBytes += ukuran;
    if (totalBytes > batasTotal) {
      throw galatBatasUkuran(
        `total hasil ekstrak tar melewati batas ${(batasTotal / MB_BYTES).toFixed(0)} MB`);
    }
    if (sudahAda.has(kunci)) throw new Error(`entri tar duplikat ditolak: ${kunci.slice(0, 120)}`);
    sudahAda.add(kunci);
    siapkanFolder(komponen.slice(0, -1));
    const target = path.resolve(akar, ...komponen);
    if (target !== akar && !target.startsWith(akar + path.sep)) {
      throw new Error(`entri tar keluar folder tujuan: ${nama.slice(0, 120)}`);
    }
    let st = null;
    try { st = fs.lstatSync(target); } catch {}
    if (st) throw new Error(`entri tar menimpa berkas yang sudah ada ditolak: ${kunci.slice(0, 120)}`);
    data.ws = fs.createWriteStream(target, { flags: 'wx', mode: 0o644 });
    data.galatTulis = null;
    data.ws.on('error', (err) => { data.galatTulis = err; });
    return data;
  };

  const selesaiEntri = async (data) => {
    if (data.ws) {
      await new Promise((resolve) => { data.ws.end(resolve); });
      if (data.galatTulis) throw data.galatTulis;
    }
    if (data.kumpul) {
      const isi = Buffer.concat(data.kumpul);
      if (data.tipe === 'L') {
        namaPanjang = isi.toString('utf8').replace(/\0.*$/, '');
      } else if (data.tipe === 'x') {
        // Rekaman pax: "<panjang> kunci=nilai\n" berurutan.
        let pos = 0;
        const teks = isi.toString('utf8');
        while (pos < teks.length) {
          const spasi = teks.indexOf(' ', pos);
          if (spasi === -1) break;
          const panjang = Number(teks.slice(pos, spasi));
          if (!Number.isInteger(panjang) || panjang <= 0) break;
          const rekaman = teks.slice(spasi + 1, pos + panjang - 1);
          const sama = rekaman.indexOf('=');
          if (sama > 0) {
            const kunci = rekaman.slice(0, sama);
            const nilai = rekaman.slice(sama + 1);
            if (kunci.startsWith('GNU.sparse')) {
              throw new Error('entri tar sparse ditolak');
            }
            if (kunci === 'path') pathPax = nilai;
            if (kunci === 'linkpath') throw new Error('entri tar link pax ditolak');
          }
          pos += panjang;
        }
      }
    }
  };

  const sumber = fs.createReadStream(tgz).pipe(zlib.createGunzip());
  try {
    for await (const potong of sumber) {
      sisa = sisa.length ? Buffer.concat([sisa, potong]) : potong;
      for (;;) {
        if (aktif) {
          if (aktif.tersisa > 0) {
            if (!sisa.length) break;
            const ambil = Math.min(aktif.tersisa, sisa.length);
            const bagian = sisa.subarray(0, ambil);
            sisa = sisa.subarray(ambil);
            aktif.tersisa -= ambil;
            if (aktif.ws) {
              if (!aktif.ws.write(bagian)) {
                await new Promise(r => { aktif.ws.once('drain', r); aktif.ws.once('error', r); });
              }
              if (aktif.galatTulis) throw aktif.galatTulis;
            } else if (aktif.kumpul) {
              aktif.kumpul.push(Buffer.from(bagian));
            }
            continue;
          }
          if (aktif.bantalan > 0) {
            if (!sisa.length) break;
            const ambil = Math.min(aktif.bantalan, sisa.length);
            sisa = sisa.subarray(ambil);
            aktif.bantalan -= ambil;
            continue;
          }
          const beres = aktif;
          aktif = null;
          await selesaiEntri(beres);
          continue;
        }
        if (sisa.length < 512) break;
        const blok = sisa.subarray(0, 512);
        sisa = sisa.subarray(512);
        if (blok.every(b => b === 0)) continue;
        aktif = mulaiEntri(blok);
      }
    }
  } catch (err) {
    if (aktif?.ws) aktif.ws.destroy();
    throw err;
  }
  if (aktif && (aktif.tersisa > 0 || aktif.bantalan > 0)) {
    if (aktif.ws) aktif.ws.destroy();
    throw new Error('arsip tar terpotong di tengah entri');
  }
  if (aktif) await selesaiEntri(aktif);
  if (sisa.length && !sisa.every(b => b === 0)) {
    throw new Error('arsip tar terpotong di header terakhir');
  }
  return { entri: jumlahEntri, totalBytes };
}

// Retensi folder font: hanya berkas pola nama kita sendiri
// (lumina-<sha256>.ttf/otf) yang umurnya lewat batas yang
// dihapus. Berkas lain, termasuk symlink berpola sama, tidak
// disentuh.
function bersihFontHash(folder, opsi = {}) {
  const umurMs = opsi.umurMs ?? 7 * 24 * 3600_000;
  const sekarang = opsi.sekarang ?? Date.now();
  const pola = opsi.pola || /^lumina-[a-f0-9]{64}\.(ttf|otf)$/i;
  let terhapus = 0;
  let daftar = [];
  try { daftar = fs.readdirSync(folder); } catch { return 0; }
  for (const nama of daftar) {
    if (!pola.test(nama)) continue;
    const berkas = path.join(folder, nama);
    try {
      const st = fs.lstatSync(berkas);
      if (!st.isFile() || st.isSymbolicLink()) continue;
      if (sekarang - st.mtimeMs > umurMs) {
        fs.rmSync(berkas, { force: true });
        terhapus++;
      }
    } catch {}
  }
  return terhapus;
}
// === TAHAP2-SELESAI ===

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
      return await unduhStreaming(photo.url, dest, {
        jenis: 'media',
        label: photo.kind === 'video' ? 'media video' : 'media foto',
        timeoutMs: 120_000,
      });
    } catch (err) {
      lastErr = err;
      // Melewati batas ukuran tidak akan sembuh dengan coba ulang.
      if (err.batasUkuran) break;
      if (attempt < 2) await new Promise(r => setTimeout(r, 3000));
    }
  }
  throw lastErr;
}

// Hasil selalu diunggah ke loket bot lewat chunkUploadUrl
// bertanda per job, potongan maupun job utuh. Bot yang menyambung
// bila perlu dan mengirim video final ke pengguna.
// Potongan 8 MB (24 Des 2026): unggah hasil 4K gagal dua kali di
// potongan ke-7 ukuran 32 MB kena 502 tunnel Cloudflare, retry
// 4 kali jeda pendek habis sebelum tunnel pulih dan render ulang
// dari nol. Potongan kecil membuat tiap retry murah, percobaan
// 8 kali jeda bertahap sampai 2 menit menutup gangguan tunnel
// beberapa menit tanpa membuang render yang sudah selesai.
const POTONGAN_UPLOAD = 8 * 1048576;
const AMBANG_CHUNK_UPLOAD = 50 * 1048576;
async function sha256Rentang(berkas, mulai, akhir) {
  const hash = crypto.createHash('sha256');
  for await (const d of fs.createReadStream(berkas, { start: mulai, end: akhir })) hash.update(d);
  return hash.digest('hex');
}
async function bacaResponsUpload(up) {
  const teks = await up.text().catch(() => '');
  let uj = {}; try { uj = JSON.parse(teks); } catch {}
  const pesan = uj.error || teks.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 200);
  return { uj, pesan };
}
async function unggahHasilPotongan(job, outFile, ukuran, sha256) {
  const u = new URL(job.chunkUploadUrl);
  const exp = u.searchParams.get('exp') || '';
  const token = u.searchParams.get('token') || '';
  const jumlah = Math.ceil(ukuran / POTONGAN_UPLOAD);
  for (let i = 0; i < jumlah; i++) {
    const mulai = i * POTONGAN_UPLOAD;
    const akhir = Math.min(ukuran, mulai + POTONGAN_UPLOAD) - 1;
    const shaPotongan = await sha256Rentang(outFile, mulai, akhir);
    let lastErr;
    for (let coba = 1; coba <= 8; coba++) {
      try {
        const up = await fetch(`${QUEUE}/jobs/${job.id}/upload-potongan/${i}`, {
          method: 'POST',
          headers: { authorization: `Bearer ${QUEUE_SECRET}`,
            'content-type': 'video/mp4', 'content-length': String(akhir - mulai + 1),
            'x-lumina-sha256': sha256, 'x-lumina-size': String(ukuran),
            'x-lumina-worker-id': String(WORKER_ID).replace(/[^\x21-\x7e]/g, '-'),
            'x-lumina-chunk-count': String(jumlah),
            'x-lumina-chunk-size': String(POTONGAN_UPLOAD),
            'x-lumina-chunk-sha256': shaPotongan,
            'x-lumina-loket-exp': exp, 'x-lumina-loket-token': token },
          body: fs.createReadStream(outFile, { start: mulai, end: akhir }),
          duplex: 'half', signal: AbortSignal.timeout(600_000) });
        const { uj, pesan } = await bacaResponsUpload(up);
        if (!up.ok || !uj.ok) throw new Error(`unggah potongan ${i} HTTP ${up.status}${pesan ? ' ' + pesan : ''}`);
        if (i === jumlah - 1 && !uj.lengkap) throw new Error('potongan terakhir belum lengkap di antrean');
        lastErr = null;
        break;
      } catch (err) {
        lastErr = err;
        if (/HTTP 4\d\d/.test(err.message) && !/HTTP 408|HTTP 409|HTTP 429/.test(err.message)) break;
        if (coba < 8) await new Promise(r => setTimeout(r, Math.min(120_000, 5000 * 2 ** (coba - 1)) + Math.random() * 3000));
      }
    }
    if (lastErr) throw lastErr;
  }
  return { sizeBytes: ukuran, sha256, uploaded: true };
}

async function unggahHasil(job, outFile) {
  if (!job.chunkUploadUrl) throw new Error('URL unggah loket tidak ada di job');
  const ukuran = fs.statSync(outFile).size;
  if (ukuran > 1024 * 1048576) throw new Error('hasil terlalu besar buat loket 413');
  // Header integritas buat loket yang sudah mendukung verifikasi;
  // loket lama mengabaikan header ekstra ini, jadi tetap kompatibel.
  const sha256 = await sha256Berkas(outFile);
  if (ukuran > AMBANG_CHUNK_UPLOAD) return unggahHasilPotongan(job, outFile, ukuran, sha256);
  const headers = { 'content-type': 'video/mp4', 'content-length': String(ukuran),
    'x-lumina-sha256': sha256, 'x-lumina-size': String(ukuran),
    'x-lumina-worker-id': String(WORKER_ID).replace(/[^\x21-\x7e]/g, '-') };
  let lastErr;
  for (let coba = 1; coba <= 8; coba++) {
    try {
      const up = await fetch(job.chunkUploadUrl, { method: 'POST',
        headers,
        body: fs.createReadStream(outFile), duplex: 'half',
        signal: AbortSignal.timeout(600_000) });
      const uj = await up.json().catch(() => ({}));
      if (!up.ok || !uj.ok) throw new Error(`unggah loket HTTP ${up.status}`);
      return { sizeBytes: ukuran, sha256, uploaded: true };
    } catch (err) {
      lastErr = err;
      if (/HTTP 413|terlalu besar/.test(err.message)) break;
      if (coba < 8) await new Promise(r => setTimeout(r, Math.min(120_000, 5000 * 2 ** (coba - 1)) + Math.random() * 3000));
    }
  }
  console.log('unggah direct gagal, fallback chunk antrean:', lastErr?.message);
  return unggahHasilPotongan(job, outFile, ukuran, sha256);
}

// Ganti font teks jalur Free (20 Des 2026): am-render tidak punya
// API ganti font layer, jadi atribut font di project.xml folder
// arsip dibedah sebelum preset dimuat, pola sama worker GPU.
// Pencocokan layer isi asli dulu, cadangan urutan akhiran kunci.
// Font tidak sah atau layer tidak ketemu melempar error, job
// gagal terang, bukan sukses dengan font bawaan diam-diam.
function terapkanFontXml(folderPreset, texts) {
  const berfont = (texts || []).filter(t => t.font);
  if (!berfont.length) return;
  const xmlPath = path.join(folderPreset, 'project.xml');
  let xml = fs.readFileSync(xmlPath, 'utf8');
  const elemen = [...xml.matchAll(/<text\b[^>]*>[\s\S]*?<\/text>/g)];
  const unesc = (x) => String(x).replace(/&lt;/g, '<').replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, '&');
  const isiDari = (el) => {
    const c = el.match(/<content\b[^>]*>([\s\S]*?)<\/content>/);
    return c ? unesc(c[1]) : null;
  };
  const terpakai = new Set();
  for (const t of berfont) {
    if (!(/^googlefonts\?name=[^"&]+&weight=\d+(&italic=1)?$/.test(String(t.font)) || /^imported\?name=lumina-custom-[a-f0-9]{32}\.(ttf|otf)$/.test(String(t.font)))) {
      throw new Error(`font pilihan tidak sah buat teks ${t.key}`);
    }
    let indeks = -1;
    if (t.original != null) {
      indeks = elemen.findIndex((el, i) => !terpakai.has(i) && isiDari(el[0]) === String(t.original));
    }
    if (indeks === -1) {
      const urut = Number(String(t.key).split('/').pop());
      if (Number.isInteger(urut) && urut >= 1 && elemen[urut - 1] && !terpakai.has(urut - 1)) {
        indeks = urut - 1;
      }
    }
    if (indeks === -1) throw new Error(`layer teks ${t.key} tidak ketemu buat ganti font`);
    terpakai.add(indeks);
    const lama = elemen[indeks][0];
    const attrFont = `font="${String(t.font).replace(/&/g, '&amp;')}"`;
    const baru = /\bfont="[^"]*"/.test(lama)
      ? lama.replace(/\bfont="[^"]*"/, attrFont)
      : lama.replace(/^(<text\b)/, `$1 ${attrFont}`);
    xml = xml.replace(lama, baru);
    console.log('font teks diganti:', t.key, t.font);
  }
  fs.writeFileSync(xmlPath, xml);
}

async function processJob(job) {
  const dir = path.join(TMP, job.id);
  fs.mkdirSync(dir, { recursive: true });
  const outFile = path.join(dir, 'hasil.mp4');
  const started = Date.now();
  let cancelled = false;
  const degradasi = [];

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
          const tgz = path.join(dir, 'preset.tgz');
          const unduhanArsip = await unduhStreaming(job.presetArchive.url, tgz, {
            jenis: 'arsip', label: 'arsip preset', timeoutMs: 180_000,
          });
          if (unduhanArsip.sha256 !== job.presetArchive.sha256) throw new Error('checksum beda');
          const dest = path.join(dir, 'preset');
          fs.mkdirSync(dest, { recursive: true });
          await ekstrakTarGzAman(tgz, dest);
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
          terapkanFontXml(dest, job.texts);
          // Muat FOLDER-nya, bukan project.xml: folder membawa project.json
        // yang memetakan media, tanpa itu foto pengganti tidak menempel
        // dan audio hilang.
        await muatPresetAm(dest);
          // Verifikasi pemetaan media terbaca: slot berkas video yang
          // terbaca sebagai image berarti project.json tidak terpakai,
          // foto pengganti tidak akan menempel dan audio hilang.
          // Kejadian nyata 12 Des 2026: potongan kedua balik ke foto
          // bawaan tanpa suara. Kalau begitu, buang cache, muat link.
          // Slot video bawaan yang diisi foto member memang terbaca
          // image, itu bukan pemetaan rusak (Member 388, 25 Des 2026:
          // slot snaptik .mp4 diisi foto, arsip ditolak dua kali).
          const slotDiisiMember = new Set((job.photos || []).map(p => p.slotId));
          const badSlots = AM.getMediaSlots().filter(sl => /\.mp4$/i.test(sl.id)
            && sl.type === 'image' && !slotDiisiMember.has(sl.id));
          // Preset XML memang tanpa media bawaan (Member 198, 21 Des
          // 2026): slot overlay video kosong terbaca image karena
          // project.json files kosong, bukan pemetaan cache rusak.
          // Renderer memakai media contoh buat slot itu dan audio
          // kosong jatuh ke render sunyi, jadi jangan digagalkan.
          const presetXml = /^xml:[a-f0-9]{64}$/.test(String(job.presetUrl || ''));
          if (!presetXml && badSlots.length) throw new Error(`pemetaan media cache rusak (${badSlots.length} slot video terbaca image)`);
          folderFont = path.join(dest, 'fonts');
          loadedLocal = true;
          console.log(`preset dari cache loket ${(unduhanArsip.sizeBytes/1048576).toFixed(1)} MB, unduh+muat ${((Date.now()-t0)/1000).toFixed(1)} detik`);
        } catch (err) {
          console.log('cache loket gagal, muat dari link:', String(err.message).slice(0, 120));
          catatDegradasi(degradasi, { jenis: 'arsip-preset-gagal', pesan: err.message });
        }
      }
      if (!loadedLocal && (job.texts || []).some(t => t.font)) {
        throw new Error('arsip preset gagal dimuat, ganti font tidak bisa diterapkan dari link');
      }
      if (!loadedLocal && /^xml:[a-f0-9]{64}$/.test(String(job.presetUrl || ''))) {
        throw new Error('arsip preset XML gagal dimuat, tidak ada link cadangan');
      }
      let loadErr;
      for (let attempt = 0; !loadedLocal && attempt < 3; attempt++) {
        try { await muatPresetAm(job.presetUrl, job.projectName || undefined); loadErr = null; break; }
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
          try {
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
              catatDegradasi(degradasi, { jenis: 'font-hilang', nama: f.name });
            }
          } catch (err) {
            console.log('muat font preset gagal:', f.name, String(err.message).slice(0, 120));
            catatDegradasi(degradasi, { jenis: 'font-gagal-muat', nama: f.name, pesan: err.message });
          }
        }
      } catch (err) {
        console.log('muat font preset gagal:', String(err.message).slice(0, 120));
        catatDegradasi(degradasi, { jenis: 'font-gagal-muat', pesan: err.message });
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
      // Teks yang eksplisit diminta user wajib teraplikasi.
      // Gagal satu saja job dinyatakan gagal, bukan sukses diam
      // dengan teks bawaan preset.
      const teksGagal = [];
      for (const t of job.texts || []) {
        try { await AM.setText(t.key, t.text); }
        catch (err) {
          console.log('setText gagal:', t.key, String(err.message).slice(0, 120));
          teksGagal.push(t.key);
          catatDegradasi(degradasi, { jenis: 'teks-gagal', nama: t.key, pesan: err.message });
        }
      }
      if (teksGagal.length) {
        throw new Error(`teks user gagal diterapkan: ${teksGagal.join(', ')}`);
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
    const unggahan = await unggahHasil(job, outFile);
    await queue('POST', `/jobs/${job.id}/complete`, {
      workerId: WORKER_ID,
      result: { chunkIndex: job.chunkIndex, uploaded: unggahan.uploaded,
        width: result.width, height: result.height,
        frameCount: result.frameCount, renderSeconds,
        sizeBytes: unggahan.sizeBytes, sha256: unggahan.sha256,
        degradasi, workerId: WORKER_ID },
    });
    console.log(`job ${job.id} selesai dalam ${renderSeconds} detik`);
  } catch (err) {
    console.error(`job ${job.id} gagal:`, err.message);
    await queue('POST', `/jobs/${job.id}/fail`, { workerId: WORKER_ID, error: err.message, degradasi }).catch(() => {});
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
