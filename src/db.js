const { Pool } = require('pg');
require('dotenv').config();

const pool = new Pool({
  connectionString: process.env.DATABASE_URL
});

// Initialize jobs table for state management
const initDb = async () => {
  const client = await pool.connect();
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS export_jobs (
        id VARCHAR(255) PRIMARY KEY,
        status VARCHAR(50) NOT NULL DEFAULT 'queued',
        progress JSONB DEFAULT '{"total": 0, "processed": 0, "percentage": 0, "etaSeconds": null}',
        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        completed_at TIMESTAMP WITH TIME ZONE,
        file_path VARCHAR(255),
        duration_seconds NUMERIC,
        error TEXT
      );
    `);
    console.log('Database initialized: export_jobs table ready.');
  } catch (err) {
    console.error('Error initializing database:', err);
  } finally {
    client.release();
  }
};

module.exports = {
  pool,
  initDb
};
