# Live Dashboard for Streaming CSV Exports

## Overview
This project is a backend service providing large CSV exports with live real-time progress updates via WebSockets. The system efficiently handles data extraction without memory exhaustion by streaming from a PostgreSQL database. A background worker tracks progress continuously, which is then broadcast to connected web clients separated by a Redis Pub/Sub architecture.

## Architecture
The application involves three primary components to scale easily and decouple the operations:
1. **Web / API Server (Node.js)**
   - Exposes REST endpoints (`POST /api/exports`, `GET /api/exports`, etc.).
   - Exposes a WebSocket server for client connections to receive progress on export jobs.
   - Forwards progress updates received from the Redis message bus to WebSocket clients.
2. **Background Worker (Node.js)**
   - Streams database rows progressively using `pg-query-stream` in chunks.
   - Pushes progress and ETA states using a publish-subscribe (Pub/Sub) pattern into Redis.
3. **Data Stores (PostgreSQL & Redis)**
   - **PostgreSQL**: Stores the main application data (seeded with 100,000 users) and jobs' persistency info.
   - **Redis**: Handles lightweight inter-process communication via Pub/Sub to relay real-time status.

## Prerequisites
- Docker and Docker Compose installed.

## Setup Instructions

1. Clone this repository.
2. Copy `.env.example` to `.env`:
   ```bash
   cp .env.example .env
   ```
3. Boot the environment. This single command builds the application, initialize the db (and seeds 100k users), and sets up Redis.
   ```bash
   docker-compose up --build
   ```

## Using the Application
Once the containers are successfully healthy, the application will be bound to port `8080` locally.
- Access the web dashboard locally on your browser:
  http://localhost:8080/
- To simply check health:
  http://localhost:8080/health

From the dashboard, press **Start Export** to invoke an export job which is handled seamlessly in the background while broadcasting the progress live to the web page.

## Endpoints

**HTTP REST**
* `POST /api/exports`: Initiates a new CSV export (returns an `exportId`).
* `GET /api/exports`: Fetch recent 20 export objects and completion statuses.
* `GET /api/exports/:exportId/download`: Download the fully processed CSV.
* `GET /health`: Healthcheck verifying readiness of the system components.

**WebSocket**
* `ws://localhost:8080/ws/exports/:exportId`: Establishes the real-time tunnel.

## License
MIT
