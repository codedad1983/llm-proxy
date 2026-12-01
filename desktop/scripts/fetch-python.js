/**
 * 下载 python-build-standalone 并解压到 desktop/python/，供 electron-builder
 * 的 extraResources 打包，实现桌面版“全内嵌零依赖”（目标机器无需安装 Python）。
 *
 * 用法：
 *   node scripts/fetch-python.js                  # 按当前平台/架构自动选择
 *   node scripts/fetch-python.js --target win     # win | linux | mac
 *   node scripts/fetch-python.js --arch arm64     # x64 | arm64
 *
 * 已下载且版本一致时直接跳过；--force 强制重下。
 * 依赖系统 tar（Windows 10 1803+ / macOS / Linux 自带）。
 */
const { spawnSync } = require("child_process");
const fs = require("fs");
const path = require("path");
const https = require("https");

// 版本固定：升级时同步改这里（资产名可在 GitHub Release 页核对）
const PBS_RELEASE = "20261124";
const PY_VERSION = "3.12.16";

const ASSET = {
  "win-x64": "x86_64-pc-windows-msvc",
  "win-arm64": "aarch64-pc-windows-msvc",
  "linux-x64": "x86_64-unknown-linux-gnu",
  "linux-arm64": "aarch64-unknown-linux-gnu",
  "mac-arm64": "aarch64-apple-darwin",
  "mac-x64": "x86_64-apple-darwin",
};

function platformKey(argv) {
  const get = (name) => {
    const a = argv.find((s) => s.startsWith(`--${name}=`));
    return a ? a.split("=")[1] : null;
  };
  const osName = get("target") ||
    { win32: "win", linux: "linux", darwin: "mac" }[process.platform];
  const arch = get("arch") || (process.arch === "arm64" ? "arm64" : "x64");
  const key = `${osName}-${arch}`;
  if (!ASSET[key]) {
    console.error(`不支持的平台/架构: ${key}（支持: ${Object.keys(ASSET).join(", ")}）`);
    process.exit(1);
  }
  return key;
}

function download(url, dest) {
  return new Promise((resolve, reject) => {
    const grab = (u, depth) => {
      https.get(u, { headers: { "User-Agent": "llm-proxy-desktop" } }, (res) => {
        if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) {
          if (depth > 5) return reject(new Error("重定向次数过多"));
          res.resume();
          return grab(new URL(res.headers.location, u).toString(), depth + 1);
        }
        if (res.statusCode !== 200) {
          res.resume();
          return reject(new Error(`HTTP ${res.statusCode}: ${u}`));
        }
        const total = Number(res.headers["content-length"] || 0);
        let got = 0, lastPct = -10;
        const out = fs.createWriteStream(dest);
        res.on("data", (b) => {
          got += b.length;
          if (total) {
            const pct = Math.floor(got / total * 100);
            if (pct - lastPct >= 10) { lastPct = pct; process.stdout.write(`  ${pct}%\n`); }
          }
        });
        res.pipe(out);
        out.on("finish", () => out.close(() => resolve()));
        out.on("error", reject);
      }).on("error", reject)
        .setTimeout(60000, function () { this.destroy(new Error("下载超时: " + u)); });
    };
    grab(url, 0);
  });
}

// 多源：GitHub 直连 + npmmirror 镜像（国内网络更稳），每个源重试 2 次
function sourceUrls(asset) {
  return [
    `https://github.com/astral-sh/python-build-standalone/releases/download/${PBS_RELEASE}/${asset}`,
    `https://registry.npmmirror.com/-/binary/python-build-standalone/${PBS_RELEASE}/${asset}`,
  ];
}

async function downloadWithFallback(asset, tmp) {
  let lastErr = null;
  for (const url of sourceUrls(asset)) {
    for (let attempt = 1; attempt <= 2; attempt++) {
      try {
        console.log(`下载（第${attempt}次）${url}`);
        await download(url, tmp);
        return;
      } catch (e) {
        lastErr = e;
        console.log(`  失败: ${e.message}`);
        fs.rmSync(tmp, { force: true });
      }
    }
  }
  throw lastErr || new Error("所有下载源均失败");
}

// Windows 上 Node 直调的 `tar` 可能解析到 Git Bash 的 GNU tar（把 C:\ 当远程主机），
// 优先用系统 bsdtar；其余平台用自带 tar。
function tarBin() {
  if (process.platform === "win32") {
    const sys = path.join(process.env.SystemRoot || "C:\\Windows",
                          "System32", "tar.exe");
    if (fs.existsSync(sys)) return sys;
  }
  return "tar";
}

async function main() {
  const argv = process.argv.slice(2);
  const key = platformKey(argv);
  const dest = path.join(__dirname, "..", "python");
  const marker = path.join(dest, ".pbs-version");
  const want = `${PY_VERSION}+${PBS_RELEASE}-${key}`;
  const force = argv.includes("--force");

  if (!force && fs.existsSync(marker) &&
      fs.readFileSync(marker, "utf8").trim() === want) {
    console.log(`已存在内嵌 Python（${want}），跳过。--force 可强制重下`);
    return;
  }
  fs.rmSync(dest, { recursive: true, force: true });

  const asset = `cpython-${PY_VERSION}+${PBS_RELEASE}-${ASSET[key]}-install_only.tar.gz`;
  const tmp = path.join(__dirname, "..", `${asset}.tmp`);

  await downloadWithFallback(asset, tmp);

  const parent = path.dirname(dest);
  console.log("解压…");
  const r = spawnSync(tarBin(), ["-xzf", tmp, "-C", parent], { stdio: "inherit" });
  fs.rmSync(tmp, { force: true });
  if (r.status !== 0) throw new Error("tar 解压失败（需要系统自带 tar，Windows 10 1803+ 内置）");

  // install_only 布局：Windows 为 python/python.exe，Unix 为 python/bin/python3
  const exe = process.platform === "win32"
    ? path.join(dest, "python.exe")
    : path.join(dest, "bin", "python3");
  if (!fs.existsSync(exe)) {
    const alt = process.platform === "win32"
      ? path.join(dest, "bin", "python.exe")
      : path.join(dest, "python.exe");
    if (!fs.existsSync(alt)) throw new Error(`解压后未找到 python 可执行文件: ${dest}`);
  }
  const ver = spawnSync(exe, ["-V"], { encoding: "utf8" });
  console.log("内嵌 Python:", (ver.stdout || ver.stderr || "").trim());
  fs.writeFileSync(marker, want + "\n");
  console.log(`完成: ${dest}`);
}

main().catch((e) => { console.error("失败:", e.message); process.exit(1); });
