# sse-example

Example Spring Boot 4.2.0 (Java 25) application using `sse-sdk` (`SseClient`) with:

- **Redis Pub/Sub** (`sse.sdk.backend=redis`)
- **MongoDB collection** (`stream_items`) storing event state & serving snapshots via `SseSnapshotProvider`
- **Continuous background updates** (`ContinuousStreamScheduler`)
- **All `SseClient` operations**: `subscribe`, `subscribe(key, provider)`, `subscribeAsync`, `subscribeAsync(key, provider)`, `subscribeAll`, `subscribeAllAsync`, `publish`, `publishAsync`, `subscriberCount`, `totalSubscriberCount`
- **Static Web Dashboard** (`/index.html`, `/styles.css`, `/app.js`)

## Run Locally

1. Install `sse-sdk` into your local Maven repository from the repo root:
   ```bash
   mvn install -DskipTests
   ```
2. Start Redis and MongoDB:
   ```bash
   cd sse-example
   docker compose up -d
   ```
3. Start the example application:
   ```bash
   mvn spring-boot:run
   ```
4. Open `http://localhost:8080/` in your browser.
