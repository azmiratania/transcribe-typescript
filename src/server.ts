import { createApp, initDb, processOneJob } from "./app.js";

initDb();

const port = parseInt(process.env.PORT ?? "8080", 10);

createApp().listen(port, "127.0.0.1", () => {
  console.log(`transcribe listening on http://127.0.0.1:${port}`);
});

async function workerLoop(): Promise<void> {
  while (true) {
    try {
      const jobId = await processOneJob();
      if (jobId === null) {
        await new Promise((resolve) => setTimeout(resolve, 1000));
      }
    } catch (e) {
      console.error(`Worker loop error: ${(e as Error).message}`);
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
  }
}

void workerLoop();
