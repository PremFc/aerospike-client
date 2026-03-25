require('dotenv').config();
const express = require('express');
const Aerospike = require('aerospike');

const app = express();
app.use(express.json());

const {
  AEROSPIKE_HOST = 'localhost',
  AEROSPIKE_PORT = 3000,
  AEROSPIKE_NAMESPACE = 'test',
  AEROSPIKE_USERNAME = '',
  AEROSPIKE_PASSWORD = '',
  AEROSPIKE_TIMEOUT_SECONDS = 10,
  AEROSPIKE_CONNECTION_QUEUE_SIZE = 256,
  PORT = 8080
} = process.env;

/* ---------------- CONFIG ---------------- */

const aerospikeHosts = AEROSPIKE_HOST
  .split(',')
  .map(h => h.trim())
  .filter(Boolean);

const config = {
  hosts: aerospikeHosts.map(addr => ({
    addr,
    port: Number(AEROSPIKE_PORT)
  })),
  user: AEROSPIKE_USERNAME || undefined,
  password: AEROSPIKE_PASSWORD || undefined,
  connTimeoutMs: Number(AEROSPIKE_TIMEOUT_SECONDS) * 1000,
  connectionQueueSize: Number(AEROSPIKE_CONNECTION_QUEUE_SIZE)
};

let client;

function extractSetNames(infoText) {
  if (!infoText || typeof infoText !== 'string') {
    return [];
  }

  return infoText
    .split(/[\n;]/)
    .map(part => part.trim())
    .filter(Boolean)
    .map(part => {
      const match = part.match(/(?:^|:)set=([^:;]+)/);
      return match ? match[1] : null;
    })
    .filter(Boolean);
}

/* ---------------- ROUTES ---------------- */

/* Get all sets */

app.get('/sets', async (req, res) => {
  try {
    const infoByNode = await client.infoAll(`sets/${AEROSPIKE_NAMESPACE}`);
    const uniqueSets = new Set();

    Object.values(infoByNode || {}).forEach(info => {
      extractSetNames(String(info)).forEach(setName => uniqueSets.add(setName));
    });

    // Fallback for single-node or unexpected empty response
    if (uniqueSets.size === 0) {
      const info = await client.infoAny(`sets/${AEROSPIKE_NAMESPACE}`);
      extractSetNames(String(info)).forEach(setName => uniqueSets.add(setName));
    }

    const sets = Array.from(uniqueSets).sort();

    res.json({
      namespace: AEROSPIKE_NAMESPACE,
      count: sets.length,
      sets
    });

  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

/* Create */

app.post('/records/:set', async (req, res) => {
  const { set } = req.params;
  const { key, bins } = req.body;

  if (!key || !bins)
    return res.status(400).json({
      error: 'Key and bins required'
    });

  try {

    // Persist a copy of the user key in a reserved bin so scans can
    // return an identifier even when the server doesn't include user
    // keys in scan responses.
    const storedBins = Object.assign({}, bins, { _userKey: key });

    const recordKey = new Aerospike.Key(AEROSPIKE_NAMESPACE, set, key);

    await client.put(recordKey, storedBins);

    res.status(201).json({
      message: 'Record created',
      key,
      set
    });

  } catch (err) {
    res.status(500).json({
      error: err.message
    });
  }
});

/* Read */

app.get('/records/:set/:key', async (req, res) => {
  const { set, key } = req.params;

  try {
    const recordKey =
      new Aerospike.Key(
        AEROSPIKE_NAMESPACE,
        set,
        key
      );

    const record = await client.get(recordKey);

    // extract user key (if available) or digest
    const userKey = record.key && record.key.key
      ? (Buffer.isBuffer(record.key.key) ? record.key.key.toString() : record.key.key)
      : null;
    // fallback to reserved bin when userKey isn't present in record.key
    const userKeyFallback = record.bins && record.bins._userKey ? record.bins._userKey : null;
    const digest = record.key && record.key.digest
      ? Buffer.from(record.key.digest).toString('hex')
      : null;

    res.json({
      key,
      set,
      userKey: userKey || userKeyFallback,
      digest,
      bins: record.bins
    });

  } catch (err) {
    if (
      err.code ===
      Aerospike.status.AEROSPIKE_ERR_RECORD_NOT_FOUND
    ) {
      res.status(404).json({
        error: 'Record not found'
      });
    } else {
      res.status(500).json({
        error: err.message
      });
    }
  }
});

/* Update */

app.put('/records/:set/:key', async (req, res) => {
  const { set, key } = req.params;
  const { bins } = req.body;

  if (!bins)
    return res.status(400).json({
      error: 'Bins required'
    });

  try {
    const recordKey =
      new Aerospike.Key(
        AEROSPIKE_NAMESPACE,
        set,
        key
      );

    // Ensure we keep a copy of the user key so scans can include it
    const storedBins = Object.assign({}, bins, { _userKey: key });

    await client.put(recordKey, storedBins);

    res.json({
      message: 'Record updated',
      key,
      set
    });

  } catch (err) {
    res.status(500).json({
      error: err.message
    });
  }
});

/* Clear Set */

app.post('/records/:set/clear', async (req, res) => {
  const { set } = req.params;
  let responded = false;

  try {
    const scan = client.scan(AEROSPIKE_NAMESPACE, set);
    scan.nobins = true;

    const keys = [];

    const stream = scan.foreach();

    stream.on('data', record => {
      if (record && record.key) {
        keys.push(record.key);
      }
    });

    stream.on('error', err => {
      if (!responded) {
        responded = true;
        res.status(500).json({
          error: err.message
        });
      }
    });

    stream.on('end', async () => {
      if (responded) {
        return;
      }

      let deleted = 0;
      let failed = 0;

      for (const recordKey of keys) {
        try {
          await client.remove(recordKey);
          deleted++;
        } catch (err) {
          failed++;
        }
      }

      if (!responded) {
        responded = true;
        res.json({
          message: 'Set clear completed',
          namespace: AEROSPIKE_NAMESPACE,
          set,
          scanned: keys.length,
          deleted,
          failed
        });
      }
    });

  } catch (err) {
    res.status(500).json({
      error: err.message
    });
  }
});

/* Delete */

app.delete('/records/:set/:key', async (req, res) => {
  const { set, key } = req.params;

  try {
    const recordKey =
      new Aerospike.Key(
        AEROSPIKE_NAMESPACE,
        set,
        key
      );

    await client.remove(recordKey);

    res.json({
      message: 'Record deleted',
      key,
      set
    });

  } catch (err) {
    if (
      err.code ===
      Aerospike.status.AEROSPIKE_ERR_RECORD_NOT_FOUND
    ) {
      res.status(404).json({
        error: 'Record not found'
      });
    } else {
      res.status(500).json({
        error: err.message
      });
    }
  }
});

/* Pagination Scan */

app.get('/records/:set', async (req, res) => {
  const { set } = req.params;

  const limit =
    parseInt(req.query.limit, 10) || 10;

  const offset =
    parseInt(req.query.offset, 10) || 0;

  const records = [];
  let skipped = 0;
  let responded = false;

  try {
    const scan =
      client.scan(
        AEROSPIKE_NAMESPACE,
        set
      );

    scan.concurrent = true;
    scan.nobins = false;

    const stream =
      scan.foreach();

    stream.on('data', record => {

      if (skipped < offset) {
        skipped++;
        return;
      }

      if (records.length < limit) {
        const userKey = record.key && record.key.key
          ? (Buffer.isBuffer(record.key.key) ? record.key.key.toString() : record.key.key)
          : null;
        const digest = record.key && record.key.digest
          ? Buffer.from(record.key.digest).toString('hex')
          : null;

        // fallback to reserved bin when userKey isn't present
        const userKeyFallback = record.bins && record.bins._userKey ? record.bins._userKey : null;

        records.push({
          key: userKey || userKeyFallback || null,
          digest,
          bins: record.bins
        });
      }
    });

    stream.on('error', err => {
      if (!responded) {
        responded = true;

        res.status(500).json({
          error: err.message
        });
      }
    });

    stream.on('end', () => {
      if (!responded) {
        responded = true;

        res.json({
          set,
          limit,
          offset,
          count: records.length,
          records
        });
      }
    });

  } catch (err) {
    if (!responded) {
      res.status(500).json({
        error: err.message
      });
    }
  }
});

/* ---------------- START SERVER ---------------- */

async function start() {
  try {
    client =
      await Aerospike.connect(config);

    console.log(
      "Connected to Aerospike"
    );

    app.listen(PORT, () => {
      console.log(
        `Server running on port ${PORT}`
      );
    });

  } catch (err) {
    console.error(
      "Failed to connect:",
      err
    );

    process.exit(1);
  }
}

start();