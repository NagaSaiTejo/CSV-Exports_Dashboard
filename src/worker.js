const fs = require('fs');
const path = require('path');
const QueryStream = require('pg-query-stream');
const { pool } = require('./db');
const { redisPublisher, createSubscriber } = require('./redis');
const { createObjectCsvStringifier } = require('csv-writer');

async function startExport(exportId) {
    const filePath = path.join(__dirname, `../exports/export-${exportId}.csv`);
    const controlChannel = `export-control:${exportId}`;
    let isCancelled = false;

    // Sub for cancellation
    const subscriber = createSubscriber();
    subscriber.subscribe(controlChannel);
    subscriber.on('message', (channel, message) => {
        if (channel === controlChannel) {
            try {
                const data = JSON.parse(message);
                if (data.action === 'cancel') {
                    isCancelled = true;
                }
            } catch (e) { }
        }
    });

    const startTime = Date.now();
    let processed = 0;
    let total = 0;
    let lastPublishTime = Date.now(); // Start tracking immediately

    const client = await pool.connect();

    try {
        // Set processing state
        await client.query(`UPDATE export_jobs SET status = 'processing' WHERE id = $1`, [exportId]);

        // Get total count (for ETA calculation)
        const countRes = await client.query('SELECT COUNT(*) FROM users');
        total = parseInt(countRes.rows[0].count, 10);

        const query = new QueryStream('SELECT id, name, email, created_at FROM users');
        const stream = client.query(query);

        const fileStream = fs.createWriteStream(filePath);
        const csvStringifier = createObjectCsvStringifier({
            header: [
                { id: 'id', title: 'id' },
                { id: 'name', title: 'name' },
                { id: 'email', title: 'email' },
                { id: 'created_at', title: 'created_at' }
            ]
        });

        // Write CSV header
        fileStream.write(csvStringifier.getHeaderString());

        for await (const row of stream) {
            if (isCancelled) {
                await client.query(`UPDATE export_jobs SET status = 'cancelled' WHERE id = $1`, [exportId]);
                stream.destroy();
                return; // Finally block cleans up
            }

            fileStream.write(csvStringifier.stringifyRecords([row]));
            processed++;

            const now = Date.now();
            if (now - lastPublishTime >= 2000) { // publish every 2s per requirements
                lastPublishTime = now;
                const percentage = total > 0 ? Math.round((processed / total) * 100) : 0;
                const elapsedSeconds = (now - startTime) / 1000;
                const speed = processed / elapsedSeconds;
                const remaining = total - processed;
                const etaSeconds = speed > 0 ? Math.round(remaining / speed) : null;

                const msg = {
                    exportId,
                    status: 'processing',
                    progress: { total, processed, percentage, etaSeconds },
                    timestamp: new Date().toISOString()
                };

                // Keep DB state up to date
                await pool.query(`UPDATE export_jobs SET progress = $1 WHERE id = $2`, [msg.progress, exportId]);
                redisPublisher.publish(`export-progress:${exportId}`, JSON.stringify(msg));
            }
        }

        fileStream.end();

        // Ensure file is completely written before resolving success
        await new Promise((resolve, reject) => {
            fileStream.on('finish', resolve);
            fileStream.on('error', reject);
        });

        const durationSeconds = (Date.now() - startTime) / 1000;
        const stats = fs.statSync(filePath);

        // Update DB
        await client.query(
            `UPDATE export_jobs SET status = 'completed', completed_at = NOW(), file_path = $1, duration_seconds = $2 WHERE id = $3`,
            [filePath, durationSeconds, exportId]
        );

        // Publisher final completion event
        const finalMsg = {
            exportId,
            status: 'completed',
            downloadUrl: `/api/exports/${exportId}/download`,
            fileSize: stats.size,
            durationSeconds
        };
        redisPublisher.publish(`export-progress:${exportId}`, JSON.stringify(finalMsg));

    } catch (err) {
        console.error("Worker error for export:", exportId, err);
        // Handle failure
        await client.query(`UPDATE export_jobs SET status = 'failed', error = $1 WHERE id = $2`, [err.message, exportId]);
        const failMsg = {
            exportId,
            status: 'failed',
            error: err.message,
            timestamp: new Date().toISOString()
        };
        redisPublisher.publish(`export-progress:${exportId}`, JSON.stringify(failMsg));
    } finally {
        subscriber.unsubscribe();
        subscriber.quit();
        client.release();
    }
}

module.exports = { startExport };
