function sleepSync(ms: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

export function transcribeAudio(audioData: Buffer, language = "en"): string {
  const latencyMs = parseInt(process.env.TRANSCRIPTION_LATENCY_MS ?? "500", 10);
  const failureRate = parseFloat(process.env.TRANSCRIPTION_FAILURE_RATE ?? "0.10");

  sleepSync(latencyMs);

  if (Math.random() < failureRate) {
    throw new Error("transcription model unavailable");
  }

  return `[${language}] mock transcription of ${audioData.length} bytes`;
}
