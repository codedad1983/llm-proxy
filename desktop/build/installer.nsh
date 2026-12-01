# 自定义 NSIS 安装脚本片段（由 electron-builder 的 nsis.include 引入）
#
# 作用：把默认安装目录名固定为 LLM Proxy Desktop。
#
# electron-builder 默认用 productFilename（小写的 llm-proxy-desktop）作为安装子目录名，
# 这里覆盖为期望的大小写形式。配合 nsis.perMachine=true，安装向导的默认目标目录即为
#   %ProgramFiles%\LLM Proxy Desktop
#
# 本文件在 electron-builder 生成的 defines 之后被 include，因此先 !undef 再重新 !define，
# 避免「重复定义」警告（同时 nsis.warningsAsErrors=false 作为双保险，关掉 makensis 的 -WX）。
!ifdef APP_FILENAME
  !undef APP_FILENAME
!endif
!define APP_FILENAME "LLM Proxy Desktop"
