#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo "Operit QQ 桥接配置向导"
echo "所有 Token 只保存在这台服务器上，不要发给任何人。"
echo

read -r -p "手机 Tailscale IP（100. 开头）: " PHONE_IP
read -r -s -p "Operit Token（输入时不显示）: " OPERIT_TOKEN; echo

CHAT_ID=""
if [ -f /tmp/operit-bind.json ]; then
  CHAT_ID=$(python3 -c 'import json; print(json.load(open("/tmp/operit-bind.json")).get("chat_id",""))' 2>/dev/null || true)
fi
if [ -n "$CHAT_ID" ]; then
  echo "已从绑定测试结果读到 chat_id。"
else
  read -r -p "Operit 专用对话 chat_id: " CHAT_ID
fi

read -r -p "你的主 QQ 号（白名单）: " ALLOWED_QQ
read -r -p "给 AI 用的 QQ 小号: " BOT_QQ
read -r -s -p "LLBot Auth Token（输入时不显示）: " LLBOT_AUTH_TOKEN; echo
read -r -s -p "LLBot WebUI 密码（自己设一个，英文+数字）: " WEBUI_TOKEN; echo

ONEBOT_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
WEBUI_BIND_IP=$(tailscale ip -4 2>/dev/null | head -n 1 || echo "127.0.0.1")

umask 077
cat > .env <<EOF
OPERIT_BASE_URL=http://${PHONE_IP}:8094
OPERIT_TOKEN=${OPERIT_TOKEN}
OPERIT_CHAT_ID=${CHAT_ID}
OPERIT_AUTO_CREATE_CHAT=false
OPERIT_PER_SCOPE_CHAT=false
OPERIT_TIMEOUT_SECONDS=180
ONEBOT_MODE=reverse
ONEBOT_HOST=0.0.0.0
ONEBOT_PORT=6199
ONEBOT_PATH=/onebot/v11/ws
ONEBOT_TOKEN=${ONEBOT_TOKEN}
ALLOWED_QQ=${ALLOWED_QQ}
ALLOWED_GROUPS=
GROUP_REQUIRE_AT=true
ALLOW_GROUP_MEMBERS=false
INCLUDE_SENDER_CONTEXT=true
RATE_LIMIT_SECONDS=3
MAX_REPLY_CHARS=1500
ERROR_REPLY=（Operit 暂时没连上，稍后再试）
BOT_QQ=${BOT_QQ}
WEBUI_BIND_IP=${WEBUI_BIND_IP}
EOF

mkdir -p data llbot_config
printf '%s' "$LLBOT_AUTH_TOKEN" > llbot_config/auth_token.txt
printf '%s' "$WEBUI_TOKEN" > llbot_config/webui_token.txt
chmod 600 .env llbot_config/auth_token.txt llbot_config/webui_token.txt

echo
echo "配置写好了。LLBot WebUI 只绑定在 Tailscale 地址 ${WEBUI_BIND_IP}:3080"
echo "启动命令：sudo docker compose up -d --build"
