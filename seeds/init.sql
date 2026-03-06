-- Create users table
CREATE TABLE IF NOT EXISTS users (
  id SERIAL PRIMARY KEY,
  name VARCHAR(255) NOT NULL,
  email VARCHAR(255) NOT NULL UNIQUE,
  created_at TIMESTAMP DEFAULT NOW()
);

-- Insert 100,000 mock records using generate_series
INSERT INTO users (name, email)
SELECT 
  'User ' || i,
  'user' || i || '@example.com'
FROM generate_series(1, 100000) AS s(i);
