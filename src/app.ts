import express from "express";
import { randomBytes } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { transcribeAudio } from "./transcription.js";

interface JobRow {
  id: number;
  audio_url: string;
  language: string | null;
  status: string;
  result: string | null;
  error: string | null;
  created_at: string;
  claimed_at: string | null;
  claimed_by: string | null;
  completed_at: string | null;
}

const WORKER_ID = randomBytes(4).toString("hex");
const DOWNLOAD_TIMEOUT_MS = parseInt(process.env.DOWNLOAD_TIMEOUT_MS ?? "30000", 10);
const MAX_RETRIES = parseInt(process.env.MAX_RETRY_ATTEMPTS ?? "3", 10);
const RETRY_DELAY_MS = parseInt(process.env.RETRY_DELAY_MS ?? "250", 10);

function dbPath(): string {
  return process.env.DB_PATH ?? "transcribe.db";
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function isRetryableError(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }

  const message = error.message.toLowerCase();
  return (
    message.includes("transcription model unavailable") ||
    message.includes("fetch failed") ||
    message.includes("network") ||
    message.includes("timed out") ||
    error.name === "AbortError" ||
    /download failed with status (429|5\d\d)/i.test(error.message)
  );
}

function getDb(): DatabaseSync {
  return new DatabaseSync(dbPath());
}

export function initDb(): void {
  const db = getDb();
  db.exec(`
    CREATE TABLE IF NOT EXISTS jobs (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      audio_url TEXT NOT NULL,
      language TEXT,
      status TEXT DEFAULT 'queued',
      result TEXT,
      error TEXT,
      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
      claimed_at TEXT,
      claimed_by TEXT,
      completed_at TEXT
    )
  `);
  db.close();
}

export function createApp(): express.Express {
  const app = express();
  app.use(express.json());

  app.post("/jobs", (req, res) => {
    const audioUrl = typeof req.body.audio_url === "string" ? req.body.audio_url.trim() : "";
    const language = typeof req.body.language === "string" && req.body.language.trim() ? req.body.language.trim() : "en";

    if (!audioUrl) {
      return res.status(400).json({ error: "audio_url required" });
    }

    if (!/^https?:\/\//i.test(audioUrl)) {
      return res.status(400).json({ error: "audio_url must be a valid http or https URL" });
    }

    console.log(`New job: url=${audioUrl}, language=${language}`);

    const db = getDb();
    const info = db
      .prepare("INSERT INTO jobs (audio_url, language) VALUES (?, ?)")
      .run(audioUrl, language);
    db.close();

    return res.status(201).json({ id: info.lastInsertRowid, status: "queued" });
  });

  app.get("/jobs/:id", (req, res) => {
    const db = getDb();
    const job = db.prepare("SELECT * FROM jobs WHERE id = ?").get(req.params.id) as
      | JobRow
      | undefined;
    db.close();

    if (!job) {
      return res.status(404).json({ error: "not found" });
    }

    return res.json(job);
  });

  app.get("/jobs", (req, res) => {
    const db = getDb();
    const jobs = db
      .prepare("SELECT id, status, created_at FROM jobs ORDER BY created_at DESC LIMIT 100")
      .all();
    db.close();
    res.json(jobs);
  });

  return app;
}

export async function processOneJob(): Promise<number | null> {
  const db = getDb();

  const job = db
    .prepare(`
      UPDATE jobs
      SET status = 'running',
          claimed_at = CURRENT_TIMESTAMP,
          claimed_by = ?
      WHERE id = (
        SELECT id FROM jobs WHERE status = 'queued' ORDER BY id LIMIT 1
      )
      RETURNING *
    `)
    .get(WORKER_ID) as JobRow | undefined;

  if (!job) {
    db.close();
    return null;
  }

  let lastError: unknown = null;

  for (let attempt = 1; attempt <= MAX_RETRIES; attempt += 1) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), DOWNLOAD_TIMEOUT_MS);

    try {
      const resp = await fetch(job.audio_url, { signal: controller.signal });
      if (!resp.ok) {
        throw new Error(`download failed with status ${resp.status}: ${resp.statusText}`);
      }

      const audioData = Buffer.from(await resp.arrayBuffer());
      const result = transcribeAudio(audioData, job.language ?? "en");

      db.prepare(`
        UPDATE jobs SET status = 'done',
                        result = ?,
                        error = NULL,
                        completed_at = CURRENT_TIMESTAMP
        WHERE id = ?
      `).run(result, job.id);

      clearTimeout(timeout);
      db.close();
      return job.id;
    } catch (e) {
      lastError = e;
      clearTimeout(timeout);

      if (attempt < MAX_RETRIES && isRetryableError(e)) {
        console.warn(
          `Transient failure for job ${job.id} on attempt ${attempt}. Retrying in ${RETRY_DELAY_MS * attempt}ms.`
        );
        await delay(RETRY_DELAY_MS * attempt);
        continue;
      }

      const message = e instanceof Error ? e.message : String(e);
      console.error(`Transcription failed for job ${job.id}: ${message}`);

      db.prepare(`
        UPDATE jobs SET status = 'failed',
                        error = ?,
                        result = NULL,
                        completed_at = CURRENT_TIMESTAMP
        WHERE id = ?
      `).run(message, job.id);

      db.close();
      return job.id;
    }
  }

  const message = lastError instanceof Error ? lastError.message : String(lastError);
  console.error(`Transcription failed for job ${job.id}: ${message}`);

  db.prepare(`
    UPDATE jobs SET status = 'failed',
                    error = ?,
                    result = NULL,
                    completed_at = CURRENT_TIMESTAMP
    WHERE id = ?
  `).run(message, job.id);

  db.close();
  return job.id;
}
