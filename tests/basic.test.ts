import { test, beforeEach } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import request from "supertest";

process.env.TRANSCRIPTION_LATENCY_MS = "10";
process.env.TRANSCRIPTION_FAILURE_RATE = "0";

const { createApp, initDb, processOneJob } = await import("../src/app.js");

let app: ReturnType<typeof createApp>;

beforeEach(() => {
  const dir = mkdtempSync(join(tmpdir(), "transcribe-"));
  process.env.DB_PATH = join(dir, "test.db");
  initDb();
  app = createApp();
});

test("create job", async () => {
  const r = await request(app)
    .post("/jobs")
    .send({ audio_url: "https://example.com/audio.mp3", language: "en" });
  assert.equal(r.status, 201);
  assert.equal(r.body.status, "queued");
});

test("get job", async () => {
  const created = await request(app)
    .post("/jobs")
    .send({ audio_url: "https://example.com/audio.mp3" });
  const jobId = created.body.id;

  const r = await request(app).get(`/jobs/${jobId}`);
  assert.equal(r.status, 200);
  assert.equal(r.body.status, "queued");
});

test("process completes job", async () => {
  const server = createServer((_req, res) => {
    res.writeHead(200, { "Content-Type": "application/octet-stream" });
    res.end(Buffer.from("fake audio data"));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;

  const created = await request(app)
    .post("/jobs")
    .send({ audio_url: `http://127.0.0.1:${port}/audio.mp3` });
  const jobId = created.body.id;

  await processOneJob();

  const r = await request(app).get(`/jobs/${jobId}`);
  assert.equal(r.body.status, "done");

  await new Promise<void>((resolve) => server.close(() => resolve()));
});

test("process marks failed jobs with the error details", async () => {
  const server = createServer((_req, res) => {
    res.writeHead(200, { "Content-Type": "application/octet-stream" });
    res.end(Buffer.from("fake audio data"));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;

  const created = await request(app)
    .post("/jobs")
    .send({ audio_url: `http://127.0.0.1:${port}/audio.mp3` });
  const jobId = created.body.id;

  const previousFailureRate = process.env.TRANSCRIPTION_FAILURE_RATE;
  process.env.TRANSCRIPTION_FAILURE_RATE = "1";

  try {
    await processOneJob();

    const r = await request(app).get(`/jobs/${jobId}`);
    assert.equal(r.body.status, "failed");
    assert.match(r.body.error, /transcription model unavailable/);
  } finally {
    if (previousFailureRate === undefined) {
      delete process.env.TRANSCRIPTION_FAILURE_RATE;
    } else {
      process.env.TRANSCRIPTION_FAILURE_RATE = previousFailureRate;
    }
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

test("jobs are claimed atomically when processed concurrently", async () => {
  const server = createServer((_req, res) => {
    setTimeout(() => {
      res.writeHead(200, { "Content-Type": "application/octet-stream" });
      res.end(Buffer.from("fake audio data"));
    }, 50);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;

  const created = await request(app)
    .post("/jobs")
    .send({ audio_url: `http://127.0.0.1:${port}/audio.mp3` });
  const jobId = created.body.id;

  const [first, second] = await Promise.all([processOneJob(), processOneJob()]);
  assert.ok(first === jobId || second === jobId);
  assert.equal(first === null || second === null, true);

  const r = await request(app).get(`/jobs/${jobId}`);
  assert.equal(r.body.status, "done");

  await new Promise<void>((resolve) => server.close(() => resolve()));
});

test("process retries transient download failures", async () => {
  let attempts = 0;
  const server = createServer((_req, res) => {
    attempts += 1;

    if (attempts === 1) {
      res.writeHead(500, { "Content-Type": "text/plain" });
      res.end("temporary failure");
      return;
    }

    res.writeHead(200, { "Content-Type": "application/octet-stream" });
    res.end(Buffer.from("fake audio data"));
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;

  const created = await request(app)
    .post("/jobs")
    .send({ audio_url: `http://127.0.0.1:${port}/audio.mp3` });
  const jobId = created.body.id;

  await processOneJob();

  const r = await request(app).get(`/jobs/${jobId}`);
  assert.equal(r.body.status, "done");
  assert.equal(attempts, 2);

  await new Promise<void>((resolve) => server.close(() => resolve()));
});

test("list jobs", async () => {
  await request(app).post("/jobs").send({ audio_url: "https://example.com/a.mp3" });
  await request(app).post("/jobs").send({ audio_url: "https://example.com/b.mp3" });

  const r = await request(app).get("/jobs");
  assert.equal(r.body.length, 2);
});

test("invalid job returns 404", async () => {
  const r = await request(app).get("/jobs/9999");
  assert.equal(r.status, 404);
});
