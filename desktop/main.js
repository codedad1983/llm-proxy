/**
 * LLM Proxy 桌面版
 *
 * 职责：
 *  1. 使用安装包内嵌的 Python（resources/python，构建时由 python-build-standalone 提供）
 *  2. 以 `python main.py` 启动侧车进程（仅绑 127.0.0.1）
 *  3. 健康检查通过后打开管理面板窗口
 *  4. 窗口/应用退出时回收子进程，避免留下孤儿进程
 *
 * 全内嵌零依赖：不探测、不借用、不安装系统 Python，目标机器无需任何运行时。
 * 数据目录用 Electron userData，用户配置与安装位置解耦。
 */
const { app, BrowserWindow, shell, dialog, Menu, Tray, nativeImage } = require("electron");
const { spawn, execFileSync } = require("child_process");
const path = require("path");
const fs = require("fs");
const http = require("http");

const PROXY_PORT = Number(process.env.LLM_PROXY_PORT || 8000);
const ADMIN_PORT = Number(process.env.LLM_PROXY_ADMIN_PORT || 8500);
const ADMIN_URL = `http://127.0.0.1:${ADMIN_PORT}/`;

let win = null;
let pyProc = null;
let quitting = false;
let tray = null;
let trayTipShown = false;

// ---------- 资源路径 ----------
function resourceRoot() {
  // 打包后：process.resourcesPath；开发时：仓库根
  return app.isPackaged ? process.resourcesPath : path.join(__dirname, "..");
}

function appSourceDir() {
  // 打包后 extraResources 把项目放到 resources/app；开发时直接指向仓库根
  return app.isPackaged
    ? path.join(resourceRoot(), "app")
    : path.join(__dirname, "..");
}

// ---------- 内嵌 Python（唯一来源，不回退系统 Python） ----------
function embeddedPython() {
  const root = resourceRoot();
  const pyDir = app.isPackaged
    ? path.join(root, "python")
    : path.join(__dirname, "python");
  const names = process.platform === "win32"
    ? ["python.exe"]
    : ["python3", "python"];
  const dirs = process.platform === "win32" ? [""] : ["bin", ""];
  for (const d of dirs) {
    for (const n of names) {
      const p = path.join(pyDir, d, n);
      if (fs.existsSync(p)) return p;
    }
  }
  return null;
}

function pythonWorks(pyBin) {
  try {
    const out = execFileSync(pyBin, ["-c", "import sys;print(sys.version)"], {
      encoding: "utf8",
      timeout: 20000,
    });
    const major = Number(((out || "").match(/^(\d+)/) || [])[1] || 0);
    return major >= 3 ? (out || "").trim().split("\n")[0] : null;
  } catch (e) {
    return null;
  }
}

// 依赖检测：能 import 项目关键模块就认为就绪（构建时已预装，正常必然通过）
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
    LLM_PROXY_DATA_DIR: dataDir,
    LLM_PROXY_HOST: "127.0.0.1",
    LLM_PROXY_ADMIN_HOST: "127.0.0.1",
    LLM_PROXY_PORT: String(PROXY_PORT),
    LLM_PROXY_ADMIN_PORT: String(ADMIN_PORT),
    PYTHONUNBUFFERED: "1",
    PYTHONIOENCODING: "utf-8",
  };
  pyProc = spawn(pyBin, ["main.py"], { cwd: srcDir, env });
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
  // 点「✕」= 隐藏到托盘，不退出应用（后端代理进程要继续服务）。
  // quitting 标志为 true（托盘菜单/菜单退出、后端崩溃退出）时放行真正关闭。
  win.on("close", (e) => {
    if (!quitting && tray) {
      e.preventDefault();
      win.hide();
      if (!trayTipShown) {
        trayTipShown = true;
        tray.displayBalloon({
          title: "LLM Proxy 仍在运行",
          content: `已最小化到托盘，代理端口 ${PROXY_PORT} 继续服务。\n双击托盘图标恢复窗口；托盘右键「退出」才会真正关闭。`,
          iconType: "info",
        });
      }
    }
  });
  win.on("minimize", () => {
    // 任务栏最小化保持原样即可；此处仅首次提示一次托盘用法
    if (tray && !trayTipShown) {
      trayTipShown = true;
      tray.displayBalloon({
        title: "提示",
        content: "关闭本窗口不会退出应用：将最小化到右下角托盘，代理继续服务。",
        iconType: "info",
      });
    }
  });
  win.on("closed", () => (win = null));
}

// ---------- 系统托盘（最小化到 Windows 通知区域） ----------
function trayIconPath() {
  // 打包后在 resources/icon-tray.png（extraResources），开发时在 desktop/build/
  return app.isPackaged
    ? path.join(process.resourcesPath, "icon-tray.png")
    : path.join(__dirname, "build", "icon-tray.png");
}

function showWindow() {
  if (!win || win.isDestroyed()) return;
  if (win.isMinimized()) win.restore();
  win.show();
  win.focus();
}

function createTray() {
  const iconPath = trayIconPath();
  if (!fs.existsSync(iconPath)) return; // 图标缺失：保持旧行为（关窗即退出）
  const img = nativeImage.createFromPath(iconPath);
  tray = new Tray(img);
  tray.setToolTip(`LLM Proxy（代理 :${PROXY_PORT} / 管理 :${ADMIN_PORT}）`);
  const menu = Menu.buildFromTemplate([
    { label: "显示主界面", click: showWindow },
    { type: "separator" },
    {
      label: "退出",
      click: () => {
        quitting = true; // 放行 window.close，避免 hide 拦截挡住退出
        app.quit();
      },
    },
  ]);
  tray.setContextMenu(menu);
  tray.on("double-click", showWindow);
  tray.on("click", showWindow); // 单击（Windows 默认为双击，点击事件都接）
}

function splash(linesRef) {
  // 极简启动页：把后端日志直接呈现，便于排障
  const html = `<!doctype html><meta charset="utf-8">
  <style>body{font:13px/1.6 ui-monospace,Consolas,monospace;background:#0f172a;color:#e2e8f0;padding:20px;margin:0}
  h2{color:#38bdf8;font-size:15px} .box{white-space:pre-wrap;word-break:break-all}</style>
  <h2>LLM Proxy · 正在启动</h2>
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

  const pyBin = embeddedPython();
  if (!pyBin) {
    dialog.showErrorBox(
      "安装包缺少内嵌 Python",
      "本应用为全内嵌零依赖版本，必须自带 Python 运行时（resources/python）。\n\n" +
        "当前安装包不完整，请重新下载完整安装包，或用 `npm run dist` 重新构建" +
        "（构建流程会自动下载 python-build-standalone 并预装全部依赖）。"
    );
    return app.quit();
  }
  const pyVer = pythonWorks(pyBin);
  if (!pyVer) {
    dialog.showErrorBox(
      "内嵌 Python 无法运行",
      `内嵌 Python 启动失败：\n${pyBin}\n\n` +
        "常见原因是安装包平台/架构与本机不符，或安全软件拦截。请重新安装完整安装包。"
    );
    return app.quit();
  }
  push(`内嵌 Python: ${pyBin} (${pyVer})`);

  if (!depsReady(pyBin)) {
    dialog.showErrorBox(
      "安装包不完整",
      "内嵌 Python 缺少运行依赖（fastapi / uvicorn / httpx / pyyaml）。\n" +
        "请使用完整安装包（构建时经 prepare-deps 预装依赖），或重新安装本应用。"
    );
    return app.quit();
  }

  if (await portInUse(PROXY_PORT)) {
    dialog.showErrorBox(
      "端口被占用",
      `数据面端口 ${PROXY_PORT} 已有服务在监听，请先停止另一个 LLM Proxy 实例，` +
        `或设置 LLM_PROXY_PORT 环境变量后重启。`
    );
    return app.quit();
  }

  startBackend(pyBin, srcDir, dataDir, push);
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
      title: "LLM Proxy", show: true,
      webPreferences: {
        preload: path.join(__dirname, "preload.js"),
        contextIsolation: true,
        nodeIntegration: false,
      },
    });
    win.__booting = true;
    attachWindowHandlers();
    createTray();
    win.loadURL(splash(["正在准备…"]));
    boot();
  });

  // 托盘存在时窗口关闭仅隐藏，应用常驻；无托盘（图标缺失）保持旧行为
  app.on("window-all-closed", () => {
    if (!tray) app.quit();
  });
  app.on("before-quit", () => {
    quitting = true;
    if (tray) { tray.destroy(); tray = null; }
    killBackend();
  });
  app.on("will-quit", killBackend);
  process.on("exit", killBackend);
}
