// Builds and starts an ephemeral local cardiscope instance, seeds it with demo
// metrics via tools/video/capture/seed_demo.go, and captures all 14 retina
// 1440x900 @2x PNGs expected by the Remotion compositions into public/captures/.
import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { ensureBrowser } from "@remotion/renderer";

const VIDEO_DIR = path.resolve(import.meta.dirname, "..");
const REPO_ROOT = path.resolve(VIDEO_DIR, "../..");
const OUT_DIR = process.env.OUT_DIR || path.join(VIDEO_DIR, "public", "captures");

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function getFreePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.unref();
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      server.close(() => resolve(addr.port));
    });
  });
}

async function waitForHTTP(url, timeoutMs = 15000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    try {
      const res = await fetch(url);
      if (res.ok) return;
    } catch {
      // retry until ready
    }
    await sleep(150);
  }
  throw new Error(`Timed out waiting for ${url}`);
}

async function waitForCDP(port, timeoutMs = 15000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/json/list`);
      if (res.ok) {
        const targets = await res.json();
        const page = targets.find((t) => t.type === "page");
        if (page && page.webSocketDebuggerUrl) return page.webSocketDebuggerUrl;
      }
    } catch {
      // retry until ready
    }
    await sleep(150);
  }
  throw new Error("Timed out waiting for Chrome DevTools Protocol");
}

class CDP {
  constructor(wsUrl) {
    if (typeof globalThis.WebSocket !== "function") {
      throw new Error(
        "Global WebSocket is unavailable; run npm run capture with Node.js 22.13+.",
      );
    }
    this.ws = new globalThis.WebSocket(wsUrl);
    this.id = 0;
    this.pending = new Map();
    this.ready = new Promise((resolve, reject) => {
      this.ws.addEventListener("open", resolve);
      this.ws.addEventListener("error", reject);
    });
    this.ws.addEventListener("message", (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.id && this.pending.has(msg.id)) {
        const { resolve, reject } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) reject(new Error(JSON.stringify(msg.error)));
        else resolve(msg.result);
      }
    });
  }

  async send(method, params = {}) {
    await this.ready;
    const id = ++this.id;
    const promise = new Promise((resolve, reject) =>
      this.pending.set(id, { resolve, reject }),
    );
    this.ws.send(JSON.stringify({ id, method, params }));
    return promise;
  }

  async eval(expression) {
    const res = await this.send("Runtime.evaluate", {
      expression,
      awaitPromise: true,
      returnByValue: true,
    });
    if (res.exceptionDetails) {
      throw new Error(
        `JS exception: ${JSON.stringify(res.exceptionDetails, null, 2)}`,
      );
    }
    return res.result?.value;
  }

  async shot(filename) {
    await sleep(450);
    const { data } = await this.send("Page.captureScreenshot", {
      format: "png",
      fromSurface: true,
    });
    const outPath = path.join(OUT_DIR, filename);
    fs.writeFileSync(outPath, Buffer.from(data, "base64"));
    console.log("Captured:", path.relative(VIDEO_DIR, outPath));
  }

  close() {
    this.ws.close();
  }
}

async function resolveBrowserBinary() {
  if (process.env.CHROME_BIN) {
    return process.env.CHROME_BIN;
  }
  const browser = await ensureBrowser();
  if (!browser.path) {
    throw new Error(
      "Could not locate a headless Chromium binary. Set CHROME_BIN to a Chrome or Chromium executable.",
    );
  }
  return browser.path;
}

function runSeed(baseUrl, mode) {
  execFileSync(
    "go",
    ["run", "./tools/video/capture", "-url", baseUrl, "-mode", mode],
    { cwd: REPO_ROOT, stdio: "inherit" },
  );
}

async function run() {
  fs.mkdirSync(OUT_DIR, { recursive: true });

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "cardiscope-capture-"));
  const binPath = path.join(tmpDir, "cardiscope");
  const dataDir = path.join(tmpDir, "data");
  fs.mkdirSync(dataDir, { recursive: true });

  let appProc;
  let chromeProc;

  try {
    console.log("Building cardiscope...");
    execFileSync("go", ["build", "-o", binPath, "./cmd/cardiscope"], {
      cwd: REPO_ROOT,
      stdio: "inherit",
    });

    const appPort = await getFreePort();
    const baseUrl = `http://127.0.0.1:${appPort}`;

    appProc = spawn(
      binPath,
      ["-listen", `127.0.0.1:${appPort}`, "-data-dir", dataDir],
      { cwd: REPO_ROOT, stdio: "ignore" },
    );
    await waitForHTTP(`${baseUrl}/`);

    runSeed(baseUrl, "seed");

    const chromeBin = await resolveBrowserBinary();
    const cdpPort = await getFreePort();
    const chromeArgs = [
      ...(path.basename(chromeBin).includes("headless_shell")
        ? []
        : ["--headless=new"]),
      "--disable-gpu",
      "--no-sandbox",
      `--remote-debugging-port=${cdpPort}`,
      "--window-size=1440,900",
      "--hide-scrollbars",
      "about:blank",
    ];
    chromeProc = spawn(chromeBin, chromeArgs, { stdio: "ignore" });

    const wsUrl = await waitForCDP(cdpPort);
    const cdp = new CDP(wsUrl);
    await cdp.send("Page.enable");
    await cdp.send("Runtime.enable");
    await cdp.send("Emulation.setDeviceMetricsOverride", {
      width: 1440,
      height: 900,
      deviceScaleFactor: 2,
      mobile: false,
    });
    await cdp.send("Emulation.setEmulatedMedia", {
      features: [{ name: "prefers-color-scheme", value: "light" }],
    });

    // Phase 1: before drop rules
    await cdp.send("Page.navigate", { url: `${baseUrl}/` });
    await sleep(1800);
    await cdp.shot("overview-before.png");

    await cdp.eval(`
      (() => {
        document.getElementById('btn-open-exposition-modal').click();
        const ta = document.querySelector('dialog[open] textarea, .modal textarea, textarea[id*="exposition"]');
        if (ta) {
          ta.value = [
            '# HELP api_gateway_requests_total Total HTTP requests handled',
            '# TYPE api_gateway_requests_total counter',
            'api_gateway_requests_total{service="gateway",status="200",env="prod",pod_uid="pod-gat-01a2"} 14820',
            'api_gateway_requests_total{service="checkout",status="200",env="prod",pod_uid="pod-che-04f9"} 9412',
            'api_gateway_requests_total{service="payments",status="500",env="prod",pod_uid="pod-pay-09c3"} 41',
            '# HELP queue_depth_messages Current pending messages in each queue',
            '# TYPE queue_depth_messages gauge',
            'queue_depth_messages{queue="orders",cluster="eu-a",env="prod"} 218',
            'queue_depth_messages{queue="webhooks",cluster="eu-a",env="prod"} 94',
          ].join('\\n');
          ta.dispatchEvent(new Event('input', { bubbles: true }));
        }
      })()
    `);
    await sleep(300);
    await cdp.shot("paste-modal.png");
    await cdp.eval(
      `document.getElementById('btn-close-exposition-modal')?.click()`,
    );

    // Phase 2: apply walkthrough drop rules and capture after-state views
    runSeed(baseUrl, "apply-rules");

    await cdp.send("Page.navigate", { url: `${baseUrl}/` });
    await sleep(1800);
    await cdp.shot("overview-after.png");

    await cdp.eval(`
      (async () => {
        document.getElementById('tab-labels').click();
        await new Promise(r => setTimeout(r, 700));
        const rows = [...document.querySelectorAll('#view-labels tbody tr')];
        const target = rows.find(r => r.textContent.includes('pod_uid')) || rows[0];
        if (target) target.click();
        await new Promise(r => setTimeout(r, 700));
      })()
    `);
    await cdp.shot("labels.png");

    await cdp.eval(`
      (async () => {
        document.getElementById('tab-overview').click();
        await new Promise(r => setTimeout(r, 500));
        const rows = [...document.querySelectorAll('#view-overview tbody tr')];
        const target = rows.find(r => r.textContent.includes('queue_depth_messages'));
        if (target) target.click();
        await new Promise(r => setTimeout(r, 1200));
      })()
    `);
    await cdp.shot("metric-detail-before.png");

    await cdp.eval(`
      (async () => {
        const afterBtn = [...document.querySelectorAll('#view-metric-detail button, button[data-rule-mode="after"]')]
          .find(b => b.textContent.trim().toLowerCase().includes('after'));
        if (afterBtn) afterBtn.click();
        await new Promise(r => setTimeout(r, 1000));
      })()
    `);
    await cdp.shot("metric-detail-after.png");

    await cdp.eval(`
      (async () => {
        document.getElementById('btn-metric-back')?.click();
        await new Promise(r => setTimeout(r, 500));
        const rows = [...document.querySelectorAll('#view-overview tbody tr')];
        const target = rows.find(r => r.textContent.includes('http_request_duration_seconds'));
        if (target) target.click();
        await new Promise(r => setTimeout(r, 1200));
      })()
    `);
    await cdp.shot("metric-detail-native-hist.png");

    await cdp.eval(`
      (async () => {
        document.getElementById('tab-explore').click();
        await new Promise(r => setTimeout(r, 500));
        const ta = document.getElementById('explore-query-input');
        ta.value = 'sum by (service) (rate(api_gateway_requests_total[5m]))';
        ta.dispatchEvent(new Event('input', { bubbles: true }));
        document.getElementById('explore-mode-after')?.click();
        document.getElementById('btn-explore-run').click();
        await new Promise(r => setTimeout(r, 1200));
      })()
    `);
    await cdp.shot("explore.png");

    await cdp.eval(`
      (async () => {
        document.getElementById('tab-rules').click();
        await new Promise(r => setTimeout(r, 700));
      })()
    `);
    await cdp.shot("rules.png");

    await cdp.eval(`
      (async () => {
        document.getElementById('tab-output').click();
        await new Promise(r => setTimeout(r, 800));
      })()
    `);
    await cdp.shot("output-alloy.png");

    await cdp.eval(`
      (async () => {
        document.getElementById('subtab-otel')?.click();
        await new Promise(r => setTimeout(r, 700));
      })()
    `);
    await cdp.shot("output-otel.png");

    await cdp.eval(`
      (async () => {
        document.getElementById('subtab-adaptive')?.click();
        await new Promise(r => setTimeout(r, 700));
      })()
    `);
    await cdp.shot("output-adaptive.png");

    await cdp.eval(`
      (async () => {
        document.getElementById('subtab-terraform')?.click();
        await new Promise(r => setTimeout(r, 700));
      })()
    `);
    await cdp.shot("output-terraform.png");

    await cdp.eval(`
      (async () => {
        document.getElementById('tab-overview').click();
        await new Promise(r => setTimeout(r, 500));
        document.getElementById('theme-toggle').click();
        await new Promise(r => setTimeout(r, 500));
      })()
    `);
    await cdp.shot("overview-dark.png");

    cdp.close();
  } finally {
    if (chromeProc) chromeProc.kill("SIGTERM");
    if (appProc) appProc.kill("SIGTERM");
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
