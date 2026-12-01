/**
 * 把 requirements.txt 预装进内嵌 Python（desktop/python/）的 site-packages，
 * 使打包出的安装包含全部依赖：目标机器零安装、首启无需 pip。
 *
 * 用法：node scripts/prepare-deps.js
 * 前置：先跑 npm run fetch-python（目录不存在时本脚本自动代跑）。
 * 幂等：requirements.txt 内容不变且已装过（.deps-ok 标记）时跳过；--force 强制重装。
 */
const { spawnSync, spawn } = require("child_process");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const ROOT = path.join(__dirname, "..");
const PY_DIR = path.join(ROOT, "python");
const REQ = path.join(ROOT, "..", "requirements.txt");
// 开发/测试依赖不进安装包，减小体积
const DEV_ONLY = ["pytest", "pytest-", "ruff", "mypy", "black"];

function runtimeRequirements() {
  const lines = fs.readFileSync(REQ, "utf8").split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l && !l.startsWith("#"))
    .filter((l) => !DEV_ONLY.some((d) =>
      l.toLowerCase() === d.toLowerCase() || l.toLowerCase().startsWith(d)));
  if (!lines.length) throw new Error("requirements.txt 过滤后为空");
  return lines;
}

function pyExe() {
  const cands = process.platform === "win32"
    ? [path.join(PY_DIR, "python.exe")]
    : [path.join(PY_DIR, "bin", "python3")];
  return cands.find((p) => fs.existsSync(p)) || null;
}

function run(cmd, args, opts = {}) {
  const r = spawnSync(cmd, args, { stdio: "inherit", ...opts });
  if (r.status !== 0) throw new Error(`${path.basename(cmd)} ${args[0]}… 退出码 ${r.status}`);
}

async function main() {
  const force = process.argv.slice(2).includes("--force");
  if (!fs.existsSync(REQ)) throw new Error(`找不到 requirements.txt: ${REQ}`);

  let py = pyExe();
  if (!py) {
    console.log("未找到内嵌 Python，先执行 fetch-python…");
    run(process.execPath, [path.join(__dirname, "fetch-python.js")]);
    py = pyExe();
    if (!py) throw new Error("fetch-python 完成后仍找不到 python 可执行文件");
  }

  const reqs = runtimeRequirements();
  const reqHash = crypto.createHash("sha256")
    .update(reqs.join("\n")).digest("hex").slice(0, 16);
  const marker = path.join(PY_DIR, ".deps-ok");
  if (!force && fs.existsSync(marker) &&
      fs.readFileSync(marker, "utf8").trim() === reqHash) {
    console.log("内嵌 Python 依赖已是最新，跳过。--force 可强制重装");
    return;
  }

  console.log(`预装依赖到内嵌 Python: ${py}\n  包: ${reqs.join(", ")}`);
  run(py, ["-m", "pip", "install", "--no-cache-dir",
           "--prefix", PY_DIR, ...reqs]);

  // 校验：项目真正 import 的模块在内嵌 Python 里可用
  const check = spawnSync(py, ["-c",
    "import importlib.util,sys;" +
    "sys.exit(0 if all(importlib.util.find_spec(m) for m in" +
    " ['fastapi','uvicorn','httpx','yaml']) else 1)"],
    { stdio: "inherit" });
  if (check.status !== 0) throw new Error("依赖校验失败：内嵌 Python 无法 import 关键模块");

  fs.writeFileSync(marker, reqHash + "\n");
  console.log("完成：内嵌 Python 已包含全部依赖");
}

main().catch((e) => { console.error("失败:", e.message); process.exit(1); });
