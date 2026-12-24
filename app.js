import "dotenv/config";
import { appendLog } from "./src/file-utils.js";
import { requestCookerShutdown, runCooker } from "./cooker.mjs";

process.on("SIGINT", () => {
  requestCookerShutdown("interrupted", "SIGINT received.", 130);
});
process.on("SIGTERM", () => {
  requestCookerShutdown("interrupted", "SIGTERM received.", 143);
});

function handleFatal(error) {
  console.error(error);
  process.exitCode = 1;
  if (!requestCookerShutdown("partial_error", String(error))) {
    process.exitCode = 1;
  }
}

process.on("uncaughtException", handleFatal);
process.on("unhandledRejection", handleFatal);

try {
  const result = await runCooker();
  process.exitCode = result.exitCode;
} catch (error) {
  await appendLog(`Fatal crash: ${error.message}`);
  console.error(error);
  process.exitCode = 1;
}
