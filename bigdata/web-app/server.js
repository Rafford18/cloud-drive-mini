'use strict';

require('dotenv').config();

const express = require('express');
const cors = require('cors');
const helmet = require('helmet');
const morgan = require('morgan');
const multer = require('multer');
const os = require('os');
const path = require('path');
const { v4: uuidv4 } = require('uuid');
const { Storage } = require('@google-cloud/storage');
const { MongoClient } = require('mongodb');

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------
const PORT = parseInt(process.env.PORT || '8080', 10);
const INSTANCE_NAME = process.env.INSTANCE_NAME || os.hostname();
const GCP_PROJECT_ID = process.env.GCP_PROJECT_ID || undefined;
const GCS_BUCKET_NAME = process.env.GCS_BUCKET_NAME || 'minidrive-yehezkiel-2026';
const MONGODB_URI = process.env.MONGODB_URI;
const MONGODB_DB_NAME = process.env.MONGODB_DB_NAME || 'cloud_drive';
const MONGODB_COLLECTION = process.env.MONGODB_COLLECTION || 'files';
const MAX_FILE_SIZE_MB = parseInt(process.env.MAX_FILE_SIZE_MB || '50', 10);

// ---------------------------------------------------------------------------
// GCP Cloud Storage (Application Default Credentials / IAM Service Account)
// ---------------------------------------------------------------------------
// Never hardcode JSON key files. On GCE VMs, @google-cloud/storage
// automatically retrieves credentials from the VM metadata server.
const storage = new Storage(GCP_PROJECT_ID ? { projectId: GCP_PROJECT_ID } : {});
const bucket = storage.bucket(GCS_BUCKET_NAME);

// ---------------------------------------------------------------------------
// MongoDB Atlas Client
// ---------------------------------------------------------------------------
let mongoClient;
let filesCollection;
let dbConnected = false;

async function connectMongo() {
  if (!MONGODB_URI) {
    console.warn('[WARN] MONGODB_URI is not set. Running without MongoDB connection.');
    return;
  }

  mongoClient = new MongoClient(MONGODB_URI, {
    maxPoolSize: 20,
    serverSelectionTimeoutMS: 5000,
  });

  await mongoClient.connect();
  const db = mongoClient.db(MONGODB_DB_NAME);
  filesCollection = db.collection(MONGODB_COLLECTION);

  // Ensure indexes for fast operational queries
  await Promise.all([
    filesCollection.createIndex({ fileId: 1 }, { unique: true }),
    filesCollection.createIndex({ uploadedAt: -1 }),
    filesCollection.createIndex({ folder: 1, uploadedAt: -1 }),
    filesCollection.createIndex({ category: 1 }),
    filesCollection.createIndex({ ownerId: 1 }),
  ]);

  dbConnected = true;
  console.log(`[MongoDB] Connected to ${MONGODB_DB_NAME}.${MONGODB_COLLECTION}`);
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
function sanitizeFilename(filename) {
  return path
    .basename(filename)
    .replace(/[^a-zA-Z0-9._-]/g, '_')
    .replace(/_{2,}/g, '_');
}

function classifyMimeType(mimeType = '') {
  if (mimeType.startsWith('image/')) return 'image';
  if (mimeType.startsWith('video/')) return 'video';
  if (mimeType.startsWith('audio/')) return 'audio';
  if (
    mimeType === 'application/pdf' ||
    mimeType.includes('word') ||
    mimeType.includes('document') ||
    mimeType.includes('spreadsheet') ||
    mimeType.includes('presentation') ||
    mimeType.startsWith('text/')
  ) {
    return 'document';
  }
  if (
    mimeType.includes('zip') ||
    mimeType.includes('tar') ||
    mimeType.includes('gzip') ||
    mimeType.includes('compressed')
  ) {
    return 'archive';
  }
  return 'other';
}

function requireDb(req, res, next) {
  if (!dbConnected || !filesCollection) {
    return res.status(503).json({
      error: 'Database unavailable. Check MONGODB_URI configuration.',
    });
  }
  return next();
}

// ---------------------------------------------------------------------------
// Express App Setup
// ---------------------------------------------------------------------------
const app = express();

app.set('trust proxy', true); // Behind GCP External Application Load Balancer
app.use(
  helmet({
    contentSecurityPolicy: false, // Allow inline scripts/styles in single-file UI
  })
);
app.use(cors());
app.use(morgan('combined'));
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const upload = multer({
  storage: multer.memoryStorage(),
  limits: {
    fileSize: MAX_FILE_SIZE_MB * 1024 * 1024,
  },
});

// ---------------------------------------------------------------------------
// Health Check Endpoints (for GCP External Application Load Balancer)
// ---------------------------------------------------------------------------
async function healthHandler(req, res) {
  let mongoStatus = 'disconnected';
  if (mongoClient && dbConnected) {
    try {
      await mongoClient.db(MONGODB_DB_NAME).command({ ping: 1 });
      mongoStatus = 'connected';
    } catch {
      mongoStatus = 'error';
    }
  }

  const healthy = mongoStatus === 'connected';
  res.status(healthy ? 200 : 200).json({
    status: healthy ? 'ok' : 'degraded',
    service: 'cloud-drive-mini',
    instance: INSTANCE_NAME,
    hostname: os.hostname(),
    gcsBucket: GCS_BUCKET_NAME,
    mongodb: mongoStatus,
    uptimeSeconds: Math.floor(process.uptime()),
    timestamp: new Date().toISOString(),
  });
}

app.get('/health', healthHandler);
app.get('/api/health', healthHandler);

// ---------------------------------------------------------------------------
// File API Endpoints
// ---------------------------------------------------------------------------

// List files with search, folder, and category filters
app.get('/api/files', requireDb, async (req, res, next) => {
  try {
    const { search, folder, category } = req.query;
    const limit = Math.min(parseInt(req.query.limit || '100', 10), 500);
    const skip = Math.max(parseInt(req.query.skip || '0', 10), 0);

    const query = {};
    if (folder && folder !== 'all') {
      query.folder = folder;
    }
    if (category && category !== 'all') {
      query.category = category;
    }
    if (search && search.trim()) {
      query.originalName = { $regex: search.trim(), $options: 'i' };
    }

    const [files, total] = await Promise.all([
      filesCollection
        .find(query, { projection: { _id: 0 } })
        .sort({ uploadedAt: -1 })
        .skip(skip)
        .limit(limit)
        .toArray(),
      filesCollection.countDocuments(query),
    ]);

    res.json({
      instance: INSTANCE_NAME,
      total,
      count: files.length,
      files,
    });
  } catch (err) {
    next(err);
  }
});

// Storage statistics from MongoDB Atlas
app.get('/api/stats', requireDb, async (req, res, next) => {
  try {
    const [summaryAgg, categoryAgg, folderAgg] = await Promise.all([
      filesCollection
        .aggregate([
          {
            $group: {
              _id: null,
              totalFiles: { $sum: 1 },
              totalBytes: { $sum: '$sizeBytes' },
              totalDownloads: { $sum: '$downloadCount' },
            },
          },
        ])
        .toArray(),
      filesCollection
        .aggregate([
          {
            $group: {
              _id: '$category',
              count: { $sum: 1 },
              bytes: { $sum: '$sizeBytes' },
            },
          },
          { $sort: { bytes: -1 } },
        ])
        .toArray(),
      filesCollection
        .aggregate([
          {
            $group: {
              _id: '$folder',
              count: { $sum: 1 },
              bytes: { $sum: '$sizeBytes' },
            },
          },
          { $sort: { count: -1 } },
        ])
        .toArray(),
    ]);

    const summary = summaryAgg[0] || {
      totalFiles: 0,
      totalBytes: 0,
      totalDownloads: 0,
    };

    res.json({
      instance: INSTANCE_NAME,
      gcsBucket: GCS_BUCKET_NAME,
      totalFiles: summary.totalFiles,
      totalBytes: summary.totalBytes,
      totalDownloads: summary.totalDownloads,
      byCategory: categoryAgg,
      byFolder: folderAgg,
    });
  } catch (err) {
    next(err);
  }
});

// Upload file to GCS & save metadata to MongoDB Atlas
app.post('/api/files/upload', requireDb, upload.single('file'), async (req, res, next) => {
  try {
    if (!req.file) {
      return res.status(400).json({ error: 'No file provided in field "file".' });
    }

    const fileId = uuidv4();
    const safeName = sanitizeFilename(req.file.originalname);
    const folder = (req.body.folder || 'root')
      .trim()
      .replace(/[^a-zA-Z0-9_-]/g, '_') || 'root';
    const ownerId = (req.body.ownerId || 'anonymous').trim().slice(0, 64);
    const gcsObjectPath = `uploads/${folder}/${fileId}-${safeName}`;

    const gcsFile = bucket.file(gcsObjectPath);
    await gcsFile.save(req.file.buffer, {
      resumable: false,
      metadata: {
        contentType: req.file.mimetype,
        metadata: {
          fileId,
          ownerId,
          folder,
          uploadedVia: INSTANCE_NAME,
        },
      },
    });

    const now = new Date();
    const doc = {
      fileId,
      originalName: req.file.originalname,
      safeName,
      gcsBucket: GCS_BUCKET_NAME,
      gcsObjectPath,
      mimeType: req.file.mimetype,
      category: classifyMimeType(req.file.mimetype),
      sizeBytes: req.file.size,
      folder,
      ownerId,
      instanceServedBy: INSTANCE_NAME,
      downloadCount: 0,
      uploadedAt: now,
      updatedAt: now,
    };

    await filesCollection.insertOne(doc);

    const { _id, ...responseDoc } = doc;
    res.status(201).json({
      message: 'File uploaded successfully',
      file: responseDoc,
    });
  } catch (err) {
    next(err);
  }
});

// Stream file download from GCS & increment downloadCount
app.get('/api/files/:fileId/download', requireDb, async (req, res, next) => {
  try {
    const { fileId } = req.params;
    const doc = await filesCollection.findOne({ fileId });

    if (!doc) {
      return res.status(404).json({ error: 'File metadata not found.' });
    }

    const gcsFile = bucket.file(doc.gcsObjectPath);
    const [exists] = await gcsFile.exists();
    if (!exists) {
      return res.status(404).json({ error: 'File object missing from GCS.' });
    }

    await filesCollection.updateOne(
      { fileId },
      { $inc: { downloadCount: 1 }, $set: { updatedAt: new Date() } }
    );

    res.setHeader('Content-Type', doc.mimeType || 'application/octet-stream');
    res.setHeader(
      'Content-Disposition',
      `attachment; filename="${encodeURIComponent(doc.originalName)}"`
    );
    if (doc.sizeBytes) {
      res.setHeader('Content-Length', doc.sizeBytes);
    }

    const readStream = gcsFile.createReadStream();
    readStream.on('error', (streamErr) => next(streamErr));
    readStream.pipe(res);
  } catch (err) {
    next(err);
  }
});

// Delete file from GCS & MongoDB Atlas
app.delete('/api/files/:fileId', requireDb, async (req, res, next) => {
  try {
    const { fileId } = req.params;
    const doc = await filesCollection.findOne({ fileId });

    if (!doc) {
      return res.status(404).json({ error: 'File not found.' });
    }

    const gcsFile = bucket.file(doc.gcsObjectPath);
    try {
      await gcsFile.delete({ ignoreNotFound: true });
    } catch (gcsErr) {
      console.warn(`[GCS] Delete warning for ${doc.gcsObjectPath}:`, gcsErr.message);
    }

    await filesCollection.deleteOne({ fileId });

    res.json({
      message: 'File deleted successfully',
      fileId,
      instance: INSTANCE_NAME,
    });
  } catch (err) {
    next(err);
  }
});

// Error handler
app.use((err, req, res, _next) => {
  console.error('[ERROR]', err);
  if (err instanceof multer.MulterError && err.code === 'LIMIT_FILE_SIZE') {
    return res.status(413).json({
      error: `File exceeds maximum size limit of ${MAX_FILE_SIZE_MB} MB.`,
    });
  }
  return res.status(500).json({
    error: err.message || 'Internal Server Error',
  });
});

// ---------------------------------------------------------------------------
// Startup & Graceful Shutdown
// ---------------------------------------------------------------------------
let server;

async function start() {
  try {
    await connectMongo();
  } catch (err) {
    console.error('[MongoDB] Initial connection failed:', err.message);
  }

  server = app.listen(PORT, '0.0.0.0', () => {
    console.log(
      `[Server] Cloud Drive Mini listening on port ${PORT} (instance: ${INSTANCE_NAME}, bucket: ${GCS_BUCKET_NAME})`
    );
  });
}

async function shutdown(signal) {
  console.log(`[Server] Received ${signal}. Shutting down gracefully...`);
  if (server) {
    server.close(async () => {
      if (mongoClient) {
        await mongoClient.close();
      }
      process.exit(0);
    });
  } else {
    process.exit(0);
  }
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

start();
