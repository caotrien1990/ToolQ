#!/usr/bin/env node
const cp = require("child_process");
const path = require("path");
const fs = require("fs");
const os = require("os");

const blocked = new Set([
  "observation_add",
  "observation_record_event",
  "memory_add",
]);

const allowed = new Set([
  "__IMPORTANT",
  "search",
  "timeline",
  "get_observations",
  "observation_search",
  "observation_context",
  "observation_generation_status",
  "memory_search",
  "memory_context",
  "smart_search",
  "smart_unfold",
  "smart_outline",
  "build_corpus",
  "list_corpora",
  "prime_corpus",
  "query_corpus",
  "rebuild_corpus",
  "reprime_corpus",
]);

function resolveServer() {
  const candidates = [
    path.join(os.homedir(), ".codex", "plugins", "cache", "personal", "claude-mem", "13.6.2", "scripts", "mcp-server.cjs"),
    path.join(os.homedir(), ".claude", "plugins", "cache", "thedotmack", "claude-mem", "13.6.2", "scripts", "mcp-server.cjs"),
  ];
  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) return candidate;
  }
  throw new Error("claude-mem mcp-server.cjs not found");
}

function writeJson(stream, msg) {
  stream.write(JSON.stringify(msg) + "\n");
}

function logTransportError(message) {
  process.stderr.write("[claude-mem-query-only] " + message + "\n");
}

function hasZodV3(candidate) {
  return (
    fs.existsSync(path.join(candidate, "package.json")) &&
    fs.existsSync(path.join(candidate, "v3", "index.js"))
  );
}

function resolveZodPackage(serverFile) {
  const packageRoot = path.dirname(path.dirname(serverFile));
  const candidates = [
    path.join(packageRoot, "node_modules", "zod"),
    path.join(os.homedir(), ".bun", "install", "global", "node_modules", "zod"),
  ];
  const bunCache = path.join(os.homedir(), ".bun", "install", "cache");
  if (fs.existsSync(bunCache)) {
    const cached = fs
      .readdirSync(bunCache)
      .filter((entry) => entry.startsWith("zod@"))
      .sort((a, b) => b.localeCompare(a, undefined, { numeric: true }));
    for (const entry of cached) candidates.push(path.join(bunCache, entry));
  }
  return candidates.find(hasZodV3) || null;
}

function prepareChildEnvironment(serverFile) {
  const toolqRoot = path.resolve(__dirname, "..");
  const dataDir = process.env.CLAUDE_MEM_DATA_DIR || toolqRoot;
  const packageVersion = path.basename(path.dirname(path.dirname(serverFile))) || "unknown";
  const packageRoot = path.dirname(path.dirname(serverFile));
  const pluginNodeModules = path.join(packageRoot, "node_modules");
  let nodePathRoot = pluginNodeModules;

  if (!hasZodV3(path.join(pluginNodeModules, "zod"))) {
    const zodSource = resolveZodPackage(serverFile);
    if (!zodSource) {
      throw new Error(
        "missing zod/v3 runtime dependency; reinstall claude-mem dependencies before starting ToolQ"
      );
    }
    nodePathRoot = path.join(
      dataDir,
      ".runtime",
      `claude-mem-${packageVersion}`,
      "node_modules"
    );
    const zodLink = path.join(nodePathRoot, "zod");
    fs.mkdirSync(nodePathRoot, { recursive: true });
    if (!hasZodV3(zodLink)) {
      if (fs.existsSync(zodLink)) {
        throw new Error("invalid claude-mem zod runtime link: " + zodLink);
      }
      fs.symlinkSync(
        zodSource,
        zodLink,
        process.platform === "win32" ? "junction" : "dir"
      );
    }
  }

  const isolatedConfigDir =
    process.env.TOOLQ_CLAUDE_CONFIG_DIR ||
    path.join(dataDir, ".runtime", `claude-mem-${packageVersion}`, "claude-config");
  fs.mkdirSync(isolatedConfigDir, { recursive: true });
  const nodePath = process.env.NODE_PATH
    ? nodePathRoot + path.delimiter + process.env.NODE_PATH
    : nodePathRoot;

  return {
    ...process.env,
    CLAUDE_CONFIG_DIR: isolatedConfigDir,
    CLAUDE_MEM_DATA_DIR: dataDir,
    CLAUDE_MEM_WORKER_HOST: process.env.CLAUDE_MEM_WORKER_HOST || "127.0.0.1",
    CLAUDE_MEM_WORKER_PORT: process.env.CLAUDE_MEM_WORKER_PORT || "8085",
    NODE_PATH: nodePath,
  };
}

let serverPath;
let childEnv;
try {
  serverPath = resolveServer();
  childEnv = prepareChildEnvironment(serverPath);
} catch (err) {
  logTransportError("startup failed: " + (err && err.message ? err.message : String(err)));
  process.exit(1);
}

const child = cp.spawn(process.execPath, [serverPath], {
  stdio: ["pipe", "pipe", "pipe"],
  env: childEnv,
});

let childFailed = false;
child.on("error", (err) => {
  childFailed = true;
  logTransportError("child process error: " + (err && err.message ? err.message : String(err)));
  process.exitCode = 1;
});
child.stdin.on("error", (err) => {
  childFailed = true;
  if (!err || err.code !== "EPIPE") {
    logTransportError("child stdin error: " + (err && err.message ? err.message : String(err)));
  }
});
child.stderr.on("data", (data) => process.stderr.write(data));
child.on("close", (code, signal) => {
  if (signal) {
    logTransportError("child closed by signal " + signal);
    process.exit(1);
  }
  process.exit(childFailed ? 1 : (code == null ? 1 : code));
});

function handleChildLine(line) {
  if (!line.trim()) return;
  try {
    const msg = JSON.parse(line);
    if (msg.result && Array.isArray(msg.result.tools)) {
      msg.result.tools = msg.result.tools.filter(
        (tool) => allowed.has(tool.name) && !blocked.has(tool.name)
      );
    }
    writeJson(process.stdout, msg);
  } catch (err) {
    // stdout is the JSON-RPC transport. Never forward logs or malformed output
    // there because one non-JSON line corrupts the entire MCP session.
    const preview = line.replace(/[\r\n]+/g, " ").slice(0, 500);
    logTransportError("discarded non-JSON child stdout: " + preview);
  }
}

let childBuf = "";
child.stdout.on("data", (data) => {
  childBuf += data.toString("utf8");
  let idx;
  while ((idx = childBuf.indexOf("\n")) >= 0) {
    const line = childBuf.slice(0, idx);
    childBuf = childBuf.slice(idx + 1);
    handleChildLine(line);
  }
});
child.stdout.on("end", () => {
  if (childBuf.trim()) handleChildLine(childBuf);
  childBuf = "";
});

function sendToChild(line) {
  if (!child.stdin.writable) {
    childFailed = true;
    logTransportError("cannot forward request: child stdin is closed");
    return;
  }
  child.stdin.write(line + "\n");
}

let inputBuf = "";
process.stdin.on("data", (data) => {
  inputBuf += data.toString("utf8");
  let idx;
  while ((idx = inputBuf.indexOf("\n")) >= 0) {
    const line = inputBuf.slice(0, idx);
    inputBuf = inputBuf.slice(idx + 1);
    if (!line.trim()) continue;
    try {
      const msg = JSON.parse(line);
      const toolName = msg && msg.method === "tools/call" && msg.params && msg.params.name;
      if (blocked.has(toolName) || (toolName && !allowed.has(toolName))) {
        writeJson(process.stdout, {
          jsonrpc: "2.0",
          id: msg.id,
          error: {
            code: -32601,
            message: "claude-mem query-only wrapper blocked tool: " + toolName,
          },
        });
      } else {
        sendToChild(line);
      }
    } catch {
      sendToChild(line);
    }
  }
});

process.stdin.on("end", () => {
  if (child.stdin.writable) child.stdin.end();
});
for (const sig of ["SIGINT", "SIGTERM", "SIGHUP"]) {
  process.on(sig, () => {
    try { child.kill(sig); } catch {}
    process.exit(0);
  });
}
