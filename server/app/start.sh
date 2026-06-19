#!/usr/bin/env bash
# 旅游大数据可视化后端启动脚本(在容器内运行)
# 用法: bash start.sh   (在 server/app 目录下)
set -e

PY=/opt/software/conda/envs/PyTorch/bin/python
cd "$(dirname "$0")"

# 依赖(首次运行时确保安装): fastapi uvicorn pymysql
$PY -c "import fastapi,uvicorn,pymysql" 2>/dev/null || \
  $PY -m pip install fastapi uvicorn pymysql

# 监听 0.0.0.0:8081 (该端口已映射到宿主机, 本地浏览器可访问)
exec $PY -m uvicorn main:app --host 0.0.0.0 --port 8081
