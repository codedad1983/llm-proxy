/**
 * LLM Proxy 桌面版（本地工作模式）
 *
 * 职责：
 *  1. 解析可用的 Python（打包内嵌 → 环境变量 → 系统 PATH）
 *  2. 首次运行自动 pip install -r requirements.txt
 *  3. 以 `python main.py --local` 启动侧车进程（仅绑 127.0.0.1）
 *  4. 健康检查通过后打开管理面板窗口
 *  5. 窗口/应用退出时回收子进程，避免留下孤儿进程
 *
 * 数据目录用 Electron userData，用户配置与安装位置解耦。
 */
const { app, BrowserWindow, shell, dialog, Menu } = require("electron");
const { spawn, execFileSync } = require("child_process");
const path = require("path");
const fs = require("fs");
const http = require("http");

const PROXY_PORT = Number(process.env.PROXY_PORT || 8000);
const ADMIN_PORT = Number(process.env.ADMIN_PORT || 8500);
const ADMIN_URL = `http://127.0.0.1:${ADMIN_PORT}/`;

let win = null;
let pyProc = null;
let quitting = false;

// ---------- Python 解析 ----------
function resourceRoot() {
  // 打包后：process.resourcesPath；开发时：desktop/
  return app.isPackaged ? process.resourcesPath : path.join(__dirname, "..");
}

function appSourceDir() {
  // 打包后 extraResources 把项目放到 resources/app；开发时直接指向仓库根
  return app.isPackaged
    ? path.join(resourceRoot(), "app")
    : path.join(__dirname, "..");
}

function candidatePythons() {
  const list = [];
  if (process.env.PYTHON_PATH) list.push(process.env.PYTHON_PATH);
  // 内嵌 Python：desktop/python/（打包时可选放入 python-build-standalone）
  const emb = app.isPackaged
    ? path.join(resourceRoot(), "python")
    : path.join(__dirname, "python");
  const exe = process.platform === "win32" ? "python.exe" : "python3";
  list.push(path.join(emb, exe), path.join(emb, "bin", exe));
  list.push(process.platform === "win32" ? "python" : "python3");
  list.push(process.platform === "win32" ? "py" : "python");
  return list;
}

function resolvePython() {
  for (const c of candidatePythons()) {
    if (!c) continue;
    const isAbs = path.isAbsolute(c);
    if (isAbs && !fs.existsSync(c)) continue;
    try {
      const out = execFileSync(c, ["-c", "import sys;print(sys.version)"], {
        encoding: "utf8",
        timeout: 15000,
      });
      const ver = (out || "").trim();
      const major = Number((ver.match(/^(\d+)/) || [])[1] || 0);
      if (major >= 3) {
        // 内嵌 python 目录命中即标记：依赖已随包预装，禁 pip --user 污染
        const embedded = isAbs &&
          path.dirname(c).toLowerCase().includes(path.join("resources", "python").toLowerCase());
        return { bin: c, version: ver.split("\n")[0], embedded };
      }
    } catch (e) {
      continue;
    }
  }
  return null;
}

// 依赖检测：能 import 项目关键模块就认为就绪
function depsReady(pyBin) {
  const code =
    "import importlib.util,sys;" +
    "mods=['fastapi','uvicorn','httpx','yaml'];" +
    "sys.exit(0 if all(importlib.util.find_spec(m) for m in mods) else 1)";
  try {
    execFileSync(pyBin, ["-c", code], { stdio: "pipe", timeout: 30000 });
    return true;
  } catch (e) {
    return false;
  }
}

function installDeps(pyBin, srcDir, onLine) {
  return new Promise((resolve, reject) => {
    const req = path.join(srcDir, "requirements.txt");
    onLine(`使用 Python: ${pyBin}`);
    onLine(`安装依赖: ${req}`);
    const p = spawn(pyBin, ["-m", "pip", "install", "-r", req, "--user"], {
      cwd: srcDir,
      env: process.env,
    });
    let stderrTail = "";
    const onData = (b) => onLine(String(b).trim());
    p.stdout.on("data", onData);
    p.stderr.on("data", (b) => {
      const s = String(b).trim();
      stderrTail = (stderrTail + "\n" + s).split("\n").slice(-40).join("\n");
      onLine(s);
    });
    p.on("error", reject);
    p.on("close", (code) =>
      code === 0 ? resolve() : reject(new Error(`pip 退出码 ${code}\n${stderrTail}`))
    );
  });
}

// ---------- 侧车进程 ----------
function portInUse(port) {
  return new Promise((resolve) => {
    const req = http.get(`http://127.0.0.1:${port}/health`, { timeout: 1200 }, (res) => {
      resolve(res.statusCode < 500);
    });
    req.on("error", () => resolve(false));
    req.on("timeout", () => { req.destroy(); resolve(false); });
  });
}

function startBackend(pyBin, srcDir, dataDir, onLine) {
  const env = {
    ...process.env,
    LOCAL_MODE: "1",
    DATA_DIR: dataDir,
    PROXY_HOST: "127.0.0.1",
    ADMIN_HOST: "127.0.0.1",
    PROXY_PORT: String(PROXY_PORT),
    ADMIN_PORT: String(ADMIN_PORT),
    PYTHONUNBUFFERED: "1",
    PYTHONIOENCODING: "utf-8",
  };
  pyProc = spawn(pyBin, ["main.py", "--local"], { cwd: srcDir, env });
  pyProc.stdout.on("data", (b) => onLine(String(b).trim()));
  pyProc.stderr.on("data", (b) => onLine(String(b).trim()));
  pyProc.on("exit", (code, sig) => {
    pyProc = null;
    onLine(`[后端退出] code=${code} sig=${sig}`);
    if (!quitting) {
      dialog.showErrorBox(
        "LLM Proxy 已退出",
        `后端进程异常退出（code=${code}）。请查看日志排查，常见原因是端口被占用。`
      );
      app.quit();
    }
  });
}

function waitHealthy(timeoutMs = 40000) {
  const t0 = Date.now();
  return new Promise((resolve, reject) => {
    const tick = () => {
      const req = http.get(ADMIN_URL + "api/status", { timeout: 1500 }, (res) => {
        res.resume();
        res.statusCode === 200 ? resolve() : retry();
      });
      req.on("error", retry);
      req.on("timeout", () => req.destroy());
    };
    const retry = () => {
      if (Date.now() - t0 > timeoutMs) return reject(new Error("后端启动超时"));
      setTimeout(tick, 500);
    };
    tick();
  });
}

// ---------- 窗口 ----------
function attachWindowHandlers() {
  // 外部链接交给系统浏览器
  win.webContents.setWindowOpenHandler(({ url }) => {
    shell.openExternal(url);
    return { action: "deny" };
  });
  win.on("closed", () => (win = null));
}

function splash(linesRef) {
  // 极简启动页：把后端日志直接呈现，便于排障
  const html = `<!doctype html><meta charset="utf-8">
  <style>body{font:13px/1.6 ui-monospace,Consolas,monospace;background:#0f172a;color:#e2e8f0;padding:20px;margin:0}
  h2{color:#38bdf8;font-size:15px} .box{white-space:pre-wrap;word-break:break-all}</style>
  <h2>LLM Proxy 本地模式 · 正在启动</h2>
  <div class="box">${linesRef.join("\n")}</div>`;
  return "data:text/html;charset=utf-8," + encodeURIComponent(html);
}

async function boot() {
  const bootLines = [];
  const push = (s) => {
    if (!s) return;
    bootLines.push(s);
    if (bootLines.length > 400) bootLines.shift();
    if (win && !win.isDestroyed() && win.__booting) {
      win.loadURL(splash(bootLines.slice(-24))).catch(() => {});
    }
    console.log("[boot]", s);
  };

  const srcDir = appSourceDir();
  const dataDir = path.join(app.getPath("userData"), "data");
  fs.mkdirSync(dataDir, { recursive: true });

  push(`应用目录: ${srcDir}`);
  push(`数据目录: ${dataDir}`);

  const py = resolvePython();
  if (!py) {
    dialog.showErrorBox(
      "未找到 Python",
      "本机没有找到可用的 Python 3（>=3.12）。\n\n" +
        "请安装 Python 并加入 PATH，或在启动前设置环境变量 PYTHON_PATH 指向 python 可执行文件。\n" +
        "下载地址：https://www.python.org/downloads/"
    );
    return app.quit();
  }
  push(`Python: ${py.bin} (${py.version})`);

  if (await portInUse(PROXY_PORT)) {
    dialog.showErrorBox(
      "端口被占用",
      `数据面端口 ${PROXY_PORT} 已有服务在监听，请先停止另一个 LLM Proxy 实例，` +
        `或设置 PROXY_PORT 环境变量后重启。`
    );
    return app.quit();
  }

  if (!depsReady(py.bin)) {
    if (py.embedded) {
      // 内嵌 Python 理论上已带依赖；真缺了说明安装包异常，直接报错引导重装
      dialog.showErrorBox(
        "安装包不完整",
        "内嵌 Python 缺少运行依赖（fastapi/uvicorn/httpx/pyyaml）。\n" +
          "请使用完整安装包（构建时经 prepare-deps 预装依赖），或重新安装本应用。"
      );
      return app.quit();
    }
    push("首次运行：安装 Python 依赖（可能需要几十秒）…");
    try {
      await installDeps(py.bin, srcDir, push);
      push("依赖安装完成");
    } catch (e) {
      dialog.showErrorBox("依赖安装失败", String(e.message || e));
      return app.quit();
    }
  }

  startBackend(py.bin, srcDir, dataDir, push);
  try {
    await waitHealthy();
  } catch (e) {
    push(String(e.message));
    dialog.showErrorBox(
      "后端启动失败",
      `管理面 ${ADMIN_URL} 未在预期时间内就绪。\n\n最近日志：\n${bootLines.slice(-20).join("\n")}`
    );
    return app.quit();
  }
  win.__booting = false;
  win.loadURL(ADMIN_URL);
}

function killBackend() {
  quitting = true;
  if (!pyProc) return;
  const p = pyProc;
  pyProc = null;
  try {
    if (process.platform === "win32") {
      // 用 taskkill 杀掉 python 及其子进程树，uvicorn 子进程一并回收
      execFileSync("taskkill", ["/PID", String(p.pid), "/T", "/F"], { stdio: "ignore" });
    } else {
      p.kill("SIGTERM");
      setTimeout(() => { try { p.kill("SIGKILL"); } catch (e) {} }, 3000);
    }
  } catch (e) {
    try { p.kill(); } catch (e2) {}
  }
}

const gotLock = app.requestSingleInstanceLock();
if (!gotLock) {
  app.quit();
} else {
  app.on("second-instance", () => {
    if (win) { if (win.isMinimized()) win.restore(); win.focus(); }
  });

  app.whenReady().then(() => {
    Menu.setApplicationMenu(
      Menu.buildFromTemplate([
        {
          label: "应用",
          submenu: [
            { label: "重新载入面板", click: () => win && win.loadURL(ADMIN_URL) },
            { label: "开发者工具", accelerator: "F12", click: () => win && win.webContents.openDevTools() },
            { label: "打开数据目录", click: () => shell.openPath(path.join(app.getPath("userData"), "data")) },
            { type: "separator" },
            { label: "退出", role: "quit" },
          ],
        },
      ])
    );
    win = new BrowserWindow({
      width: 1240, height: 840, minWidth: 820, minHeight: 520,
      autoHideMenuBar: true,
      title: "LLM Proxy（本地模式）", show: true,
      webPreferences: {
        preload: path.join(__dirname, "preload.js"),
        contextIsolation: true,
        nodeIntegration: false,
      },
    });
    win.__booting = true;
    attachWindowHandlers();
    win.loadURL(splash(["正在准备…"]));
    boot();
  });

  app.on("window-all-closed", () => app.quit());
  app.on("before-quit", killBackend);
  app.on("will-quit", killBackend);
  process.on("exit", killBackend);
}
