Buatkan aplikasi web fullstack "Cloud Drive Mini" di dalam workspace ini menggunakan Node.js (Express), MongoDB Atlas, dan Google Cloud Storage (@google-cloud/storage), yang dikemas dengan Docker agar siap dijalankan pada VM Google Compute Engine di balik Application Load Balancer.

Lakukan langkah-langkah berikut secara berurutan:

1. Inisialisasi & Instalasi Dependencies:
   - Buat file `package.json` dengan script `"start": "node server.js"` dan pasang library `express`, `multer`, `mongodb`, `@google-cloud/storage`, dan `dotenv` menggunakan `npm install`.

2. Backend Server (`server.js`):
   - Gunakan Express yang berjalan pada `PORT = process.env.PORT || 8080` (`0.0.0.0`) dan menyajikan file statis dari folder `public/`.
   - Konfigurasikan `multer` dengan `memoryStorage()` dan batas ukuran file maksimal `10 MB`.
   - Inisialisasi Google Cloud Storage (`new Storage()`) menggunakan `process.env.GCS_BUCKET_NAME` (tanpa file JSON key hardcode, agar otomatis menggunakan IAM Service Account yang tertaut pada VM Compute Engine).
   - Hubungkan ke MongoDB Atlas menggunakan `process.env.MONGODB_URI` (database `cloud_drive_db`, collection `files`).
   - Buat 4 endpoint API:
     * `GET /api/server-info`: Mengembalikan JSON `{ hostname: os.hostname(), bucket: process.env.GCS_BUCKET_NAME }` untuk membuktikan pembagian trafik Load Balancer antar VM/container.
     * `GET /api/files`: Mengambil semua metadata file dari MongoDB yang diurutkan berdasarkan `uploadedAt` terbaru (`-1`).
     * `POST /api/upload`: Menerima form-data `title` dan `file`, mengunggah buffer file ke Google Cloud Storage bucket dengan nama unik `${Date.now()}-${originalname}`, lalu menyimpan metadata (`title`, `originalName`, `gcsFileName`, `sizeKB`, `url: https://storage.googleapis.com/${bucketName}/${uniqueName}`, `uploadedByVM: os.hostname()`, `uploadedAt: new Date()`) ke MongoDB.
     * `DELETE /api/files/:id`: Menghapus file fisik dari Google Cloud Storage berdasarkan `gcsFileName` serta menghapus dokumen metadatanya dari MongoDB berdasarkan `ObjectId(id)`.

3. Frontend UI (`public/index.html`):
   - Buat halaman web tunggal yang bersih dan responsif menggunakan Tailwind CSS CDN dengan judul "Cloud Drive Mini".
   - Tampilkan kartu status di bagian atas yang memanggil `/api/server-info` untuk menampilkan nama instance/container (`hostname`) yang sedang melayani request.
   - Buat form upload berkas (input Judul/Keterangan dan input File maksimal 10MB) yang mengirim request `POST` ke `/api/upload` dengan indikator loading saat proses upload berlangsung.
   - Tampilkan daftar berkas tersimpan secara real-time dari `/api/files` lengkap dengan ukuran file, nama VM pengunggah, tombol "Buka / Unduh" (mengarah ke URL publik GCS), dan tombol "Hapus".

4. Konfigurasi Docker & Environment:
   - Buat `Dockerfile` berbasis `node:20-alpine` yang menyalin `package.json`, menjalankan `npm install --production`, menyalin seluruh kode proyek, mengekspos port `8080`, dan menjalankan `CMD ["node", "server.js"]`.
   - Buat `.dockerignore` yang mengecualikan `node_modules`, `.git`, dan `*.zip`.
   - Buat template `.env` berisi:
     PORT=8080
     GCS_BUCKET_NAME=nama-bucket-anda-disini
     MONGODB_URI=mongodb+srv://<username>:<password>@<cluster>.mongodb.net/cloud_drive_db?retryWrites=true&w=majority

Pastikan semua file tersimpan dengan rapi dan tidak ada error sintaks pada `server.js`.