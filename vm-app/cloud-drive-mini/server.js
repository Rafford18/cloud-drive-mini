require('dotenv').config();
const express = require('express');
const multer = require('multer');
const { MongoClient, ObjectId } = require('mongodb');
const { Storage } = require('@google-cloud/storage');
const os = require('os');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 8080;

// --- Multer (memory storage, max 10MB) ---
const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 10 * 1024 * 1024 }, // 10 MB
});

// --- Google Cloud Storage ---
const storage = new Storage();
const bucketName = process.env.GCS_BUCKET_NAME;
const bucket = storage.bucket(bucketName);

// --- MongoDB ---
let db;
const mongoClient = new MongoClient(process.env.MONGODB_URI);

async function connectMongo() {
  await mongoClient.connect();
  db = mongoClient.db('cloud_drive_db');
  console.log('Connected to MongoDB Atlas');
}

// --- Static files ---
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// =====================
//  API ENDPOINTS
// =====================

// GET /api/server-info
app.get('/api/server-info', (req, res) => {
  res.json({
    hostname: os.hostname(),
    bucket: bucketName,
  });
});

// GET /api/files
app.get('/api/files', async (req, res) => {
  try {
    const files = await db
      .collection('files')
      .find()
      .sort({ uploadedAt: -1 })
      .toArray();
    res.json(files);
  } catch (err) {
    console.error('GET /api/files error:', err);
    res.status(500).json({ error: 'Failed to fetch files' });
  }
});

// POST /api/upload
app.post('/api/upload', upload.single('file'), async (req, res) => {
  try {
    const { title } = req.body;
    if (!req.file) return res.status(400).json({ error: 'No file uploaded' });

    const originalName = req.file.originalname;
    const uniqueName = `${Date.now()}-${originalName}`;
    const gcsFile = bucket.file(uniqueName);

    await gcsFile.save(req.file.buffer, {
      contentType: req.file.mimetype,
      resumable: false,
    });

    const url = `https://storage.googleapis.com/${bucketName}/${uniqueName}`;
    const sizeKB = (req.file.size / 1024).toFixed(2);

    const metadata = {
      title,
      originalName,
      gcsFileName: uniqueName,
      sizeKB: parseFloat(sizeKB),
      url,
      uploadedByVM: os.hostname(),
      uploadedAt: new Date(),
    };

    const result = await db.collection('files').insertOne(metadata);
    res.status(201).json({ ...metadata, _id: result.insertedId });
  } catch (err) {
    console.error('POST /api/upload error:', err);
    res.status(500).json({ error: 'Upload failed' });
  }
});

// DELETE /api/files/:id
app.delete('/api/files/:id', async (req, res) => {
  try {
    const { id } = req.params;
    const doc = await db.collection('files').findOne({ _id: new ObjectId(id) });
    if (!doc) return res.status(404).json({ error: 'File not found' });

    // Delete from GCS
    await bucket.file(doc.gcsFileName).delete();

    // Delete from MongoDB
    await db.collection('files').deleteOne({ _id: new ObjectId(id) });

    res.json({ message: 'File deleted successfully' });
  } catch (err) {
    console.error('DELETE /api/files/:id error:', err);
    res.status(500).json({ error: 'Delete failed' });
  }
});

// =====================
//  START SERVER
// =====================
connectMongo()
  .then(() => {
    app.listen(PORT, '0.0.0.0', () => {
      console.log(`Cloud Drive Mini running on http://0.0.0.0:${PORT}`);
      console.log(`Hostname: ${os.hostname()} | Bucket: ${bucketName}`);
    });
  })
  .catch((err) => {
    console.error('Failed to connect to MongoDB:', err);
    process.exit(1);
  });

