const express = require('express');
const { createServer } = require('http');
const { WebSocketServer } = require('ws');
const { v4: uuidv4 } = require('uuid');
const path = require('path');
const fs = require('fs');
require('dotenv').config();

const { pool, initDb } = require('./db');
const { redisPublisher, createSubscriber } = require('./redis');
const { startExport } = require('./worker');

const app = express();
app.use(express.json());

// Serve frontend dashboard
app.use(express.static(path.join(__dirname, '../public')));

// --- API Endpoints ---

// 1. Health check
app.get('/health', (req, res) => {
    res.status(200).send('OK');
});

// 2. Initiate Export
app.post('/api/exports', async (req, res) => {
    const exportId = uuidv4();

    try {
        // Save initial state to DB
        await pool.query(
            `INSERT INTO export_jobs (id, status, progress, created_at) 
       VALUES ($1, 'queued', '{"total": 0, "processed": 0, "percentage": 0, "etaSeconds": null}', NOW())`,
            [exportId]
        );

        // Call worker function asynchronously. It shouldn't block.
        startExport(exportId);

        // Return 202 Accepted
        return res.status(202).json({ exportId });
    } catch (error) {
        console.error('Error starting export:', error);
        return res.status(500).json({ error: 'Internal Server Error' });
    }
});

// 3. List recent exports
app.get('/api/exports', async (req, res) => {
    try {
        const result = await pool.query(
            `SELECT id as "exportId", status, created_at as "createdAt", completed_at as "completedAt" 
       FROM export_jobs 
       ORDER BY created_at DESC 
       LIMIT 20`
        );

        res.status(200).json({ exports: result.rows });
    } catch (error) {
        console.error('Error fetching exports:', error);
        res.status(500).json({ error: 'Internal Server Error' });
    }
});

// 4. Download file
app.get('/api/exports/:exportId/download', async (req, res) => {
    const { exportId } = req.params;

    try {
        const result = await pool.query(`SELECT status, file_path FROM export_jobs WHERE id = $1`, [exportId]);
        if (result.rows.length === 0) {
            return res.status(404).json({ error: 'Export not found' });
        }

        const job = result.rows[0];
        if (job.status !== 'completed' || !job.file_path) {
            return res.status(400).json({ error: 'Export is not completed yet' });
        }

        const filePath = path.resolve(job.file_path);
        if (!fs.existsSync(filePath)) {
            return res.status(404).json({ error: 'File not found on disk' });
        }

        res.setHeader('Content-Type', 'text/csv');
        res.setHeader('Content-Disposition', `attachment; filename="export-${exportId}.csv"`);

        const readStream = fs.createReadStream(filePath);
        readStream.pipe(res);
    } catch (error) {
        console.error('Error downloading export:', error);
        res.status(500).json({ error: 'Internal Server Error' });
    }
});

// --- HTTP Server & WebSockets ---
const server = createServer(app);
const wss = new WebSocketServer({ noServer: true });

// Upgrade HTTP to WS
server.on('upgrade', (request, socket, head) => {
    const pathname = request.url;
    const match = pathname.match(/^\/ws\/exports\/([a-zA-Z0-9-]+)$/);

    if (match) {
        const exportId = match[1];
        wss.handleUpgrade(request, socket, head, (ws) => {
            wss.emit('connection', ws, request, exportId);
        });
    } else {
        socket.destroy();
    }
});

// WebSocket Connection Logic
wss.on('connection', async (ws, request, exportId) => {
    console.log(`WS Client connected for export: ${exportId}`);

    // The 'ws' module automatically handles standard Ping frames by responding with Pong frames.
    // We'll also handle text-based ping/pong as a fallback and implement explicit ping response just in case.
    ws.on('ping', () => {
        ws.pong();
    });
    ws.on('message', (message) => {
        const text = message.toString();
        if (text === 'ping') {
            ws.send('pong');
            return;
        }

        try {
            const data = JSON.parse(text);
            if (data.action === 'cancel') {
                console.log(`Cancelling export ${exportId}`);
                // Publish cancellation to worker
                redisPublisher.publish(`export-control:${exportId}`, JSON.stringify({ action: 'cancel' }));

                // Respond immediately per spec
                const msg = {
                    exportId,
                    status: 'cancelled',
                    timestamp: new Date().toISOString()
                };
                ws.send(JSON.stringify(msg));

                // Also update db here safely or let worker do it, we'll let worker do it but client message is sent here.
            }
        } catch (e) {
            // Ignore invalid JSON
        }
    });

    // Check current status in DB to send immediate state if it's already done/failed
    try {
        const result = await pool.query(`SELECT status, file_path, duration_seconds FROM export_jobs WHERE id = $1`, [exportId]);
        if (result.rows.length > 0) {
            const job = result.rows[0];
            if (job.status === 'completed') {
                const stats = fs.statSync(job.file_path);
                ws.send(JSON.stringify({
                    exportId,
                    status: 'completed',
                    downloadUrl: `/api/exports/${exportId}/download`,
                    fileSize: stats.size,
                    durationSeconds: parseFloat(job.duration_seconds)
                }));
            } else if (job.status === 'failed') {
                ws.send(JSON.stringify({
                    exportId,
                    status: 'failed',
                    error: 'Export failed prior to connection',
                    timestamp: new Date().toISOString()
                }));
            } else if (job.status === 'cancelled') {
                ws.send(JSON.stringify({
                    exportId,
                    status: 'cancelled',
                    timestamp: new Date().toISOString()
                }));
            }
        }
    } catch (e) {
        console.error("Error fetching initial state for WS", e);
    }

    // Subscribe to Redis updates
    const subscriber = createSubscriber();
    subscriber.subscribe(`export-progress:${exportId}`, (err) => {
        if (err) console.error(`Failed to subscribe to export-progress:${exportId}`, err);
    });

    subscriber.on('message', (channel, message) => {
        if (channel === `export-progress:${exportId}`) {
            // Forward to WS client
            if (ws.readyState === ws.OPEN) {
                ws.send(message);
            }
        }
    });

    ws.on('close', () => {
        console.log(`WS Client disconnected for export: ${exportId}`);
        subscriber.unsubscribe(`export-progress:${exportId}`);
        subscriber.quit();
    });
});

const PORT = process.env.PORT || 8080;

server.listen(PORT, async () => {
    await initDb();
    console.log(`Server is running on port ${PORT}`);
});
