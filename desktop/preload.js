// 面板运行在本机 http://127.0.0.1 上，WebUI 自身即完整前端；
// 这里只暴露少量桌面信息，保持上下文隔离，不给页面开 Node 能力。
const { contextBridge } = require("electron");

contextBridge.exposeInMainWorld("desktop", {
  platform: process.platform,
  version: require("./package.json").version,
  isDesktop: true,
});
