# shadow chief of staff

ini proyek usil buat belajar gimana pesan dari chat bisa diolah jadi tugas, komitmen, risiko, dan keputusan. event masuk lewat webhook, disimpan di sqlite, lalu diproses buat nyari hal penting seperti tugas, komitmen, risiko, keputusan, dan pertanyaan yang belum dijawab. hasilnya tidak langsung dieksekusi. hasilnya diajukan dulu sebagai keputusan yang harus disetujui manusia.

catatan penting: ini masih tahap awal. belum ada llm sama sekali. ekstraksinya murni rule based (keyword dan pola untuk cue bahasa indonesia dan inggris). aksi eksternal juga belum ada, yang ada cuma ledger lokal di tabel work_items.

## fitur

- terima event dari webhook adapter, termasuk verifikasi signature hmac sha256 kalau secret diset
- dedup otomatis, event yang dikirim ulang tidak akan dobel
- antrian kerja dengan retry, exponential backoff, dan dead letter
- rekonstruksi konteks percakapan dari relasi reply_to dan target_event_id, diurutkan berdasarkan waktu kejadian
- pipeline intelijen: noise filter, routing, ekstraksi, validasi, lalu verifikasi bukti (quote harus benar-benar ada di event)
- decision registry dengan lifecycle, rbac per workspace, dan audit trail
- eksekusi terkontrol dengan lease, dan bukti direvalidasi sebelum eksekusi
- follow-up deterministik (overdue, mendekati deadline, komitmen belum selesai, pertanyaan belum dijawab, dan lain lain)
- replay, rebuild, backup dan restore, health check, serta tooling evaluasi

## requirement

- python 3.11 atau lebih baru
- pydantic 2.8 sampai sebelum 3.0
- sqlite (sudah ada di standard library python)

## instalasi

```powershell
git clone <url-repo-ini>
cd ai-chief-main
uv sync
```

kalau tidak pakai uv, pakai pip:

```powershell
pip install -e .
pip install pytest pytest-asyncio hypothesis
```

## konfigurasi

semua setting dibaca dari environment variable dengan prefix SCOS_. nama variabelnya harus persis seperti di tabel (kapital), karena itu memang nama env var-nya.

| variabel | default | keterangan |
|---|---|---|
| SCOS_DATABASE_PATH | scos.db | lokasi file sqlite, lebih aman pakai path absolut |
| SCOS_WEBHOOK_SECRET | kosong | secret untuk signature webhook, minimal 16 karakter |
| SCOS_WEBHOOK_REQUIRE_TIMESTAMP | false | wajib timestamp di signature |
| SCOS_WEBHOOK_TOLERANCE_SECONDS | 300 | batas selisih waktu untuk timestamp |
| SCOS_AUTH_SECRET | kosong | secret untuk token akses, minimal 32 karakter |
| SCOS_AUTH_MAX_TOKEN_TTL_SECONDS | 3600 | batas masa berlaku token |
| SCOS_WORKER_COUNT | 2 | jumlah worker |
| SCOS_MAX_ATTEMPTS | 3 | jumlah percobaan sebelum masuk dead letter |
| SCOS_POLICY_AUTO_ACTION_TYPES | kosong | jenis aksi yang boleh auto approve |
| SCOS_POLICY_CALIBRATED_PROVIDERS | kosong | provider yang skornya dianggap terkalibrasi. rule_based tidak masuk sini secara default, jadi tidak pernah auto |
| SCOS_DECISION_TTL_HOURS | 168 | masa berlaku sebuah keputusan |
| SCOS_LOG_LEVEL | INFO | level log |

buat ngecek konfigurasi:

```powershell
uv run scos config check
```

## cara pakai

perintah utama:

| perintah | fungsi |
|---|---|
| scos ingest | baca json per baris dari stdin lalu masukkan ke antrian |
| scos list --workspace ws1 | lihat status event |
| scos replay --workspace ws1 --event-id ID | replay satu event |
| scos requeue --workspace ws1 --event-id ID | ulang event yang ada di dead letter |
| scos context sync --workspace ws1 | sinkron indeks konteks |
| scos context conversations --workspace ws1 | lihat daftar percakapan |
| scos intel run --workspace ws1 | jalankan pipeline intelijen |
| scos intel candidates --workspace ws1 | lihat kandidat tugas, komitmen, risiko, dan lainnya |
| scos followups evaluate --workspace ws1 | hitung saran follow-up |
| scos ops health | cek kesehatan sistem (exit 0 ok, 1 degraded, 2 failing) |
| scos db backup --output backup.db | backup database |
| scos eval run | jalankan evaluasi di dataset yang ada |

contoh alur dasar. isi file events.jsonl satu json per baris, contohnya:

```json
{"workspace_id":"ws1","source_event_id":"m1","channel_id":"general","thread_id":"t1","sender":{"id":"u1","display_name":"budi"},"occurred_at":"2026-01-10T09:00:00+00:00","content":"tolong kirim laporan besok ya"}
```

lalu jalankan:

```powershell
$env:SCOS_DATABASE_PATH = "C:\data\scos.db"
Get-Content events.jsonl | uv run scos ingest
uv run scos intel run --workspace ws1
uv run scos intel candidates --workspace ws1
```

alur keputusan dan persetujuan. token dibutuhkan untuk perintah yang butuh identitas, dan SCOS_AUTH_SECRET harus sudah diset:

```powershell
uv run scos access bootstrap --workspace ws1 --admin admin1
uv run scos auth issue --workspace ws1 --actor admin1
$env:SCOS_TOKEN = "isi-token-dari-perintah-auth-issue"
uv run scos decisions register --workspace ws1
uv run scos decisions list --workspace ws1
uv run scos decisions approve --workspace ws1 --decision-id ID --version N
uv run scos decisions execute --workspace ws1 --decision-id ID
```

kalau ada error di urutan perintah, cek dengan `uv run scos decisions --help`.

## struktur folder

| path | isi |
|---|---|
| src/shadow_chief_of_staff/core | model event, status, kontrak, error, dan port |
| src/shadow_chief_of_staff/application | service: ingestion, processor, replay, context, intelligence, decisions, execution, followups, ops |
| src/shadow_chief_of_staff/infrastructure | implementasi sqlite, antrian in-memory, logging, metrics, dan ledger lokal |
| src/shadow_chief_of_staff/integrations | webhook adapter |
| src/shadow_chief_of_staff/apps | cli scos |
| src/shadow_chief_of_staff/evaluation | dataset, runner, benchmark, dan baseline |
| tests | test pytest |
| docs | catatan desain per tahap |

## test

```powershell
uv run pytest
```

## batasan

- cuma satu proses dan satu file sqlite. tidak cocok untuk multi proses atau penulisan konkuren
- antrian ada di memori. kalau crash, event tetap aman di database dan akan di-requeue saat start
- belum ada llm. ekstraksi rule based hanya mengenali cue tertentu. angka akurasi di dataset kecil hanya gambaran, bukan angka produksi
- belum ada integrasi aksi eksternal, eksekusi cuma menulis ke ledger lokal
- belum ada http server, tls, rate limit, retention, atau enkripsi at rest
- belum ada scheduler. semua dijalankan lewat perintah manual
- identitas dan role diisi oleh caller. operator cli mengandalkan kepercayaan filesystem dan shell

detail tiap tahap ada di docs/stage1-event-infrastructure.md
