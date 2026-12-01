import { defineConfig } from "@playwright/test";

const baseURL = "http://127.0.0.1:4197";
export default defineConfig({
  testDir: "./checks",
  use: { baseURL },
  webServer: {
    command:
      "vite preview --config vite.config.ts --host 127.0.0.1 --port 4197 --strictPort",
    url: baseURL,
  },
});
