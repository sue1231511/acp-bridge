#!/bin/sh
# 安装 host-shell：在服务器本机执行命令的 MCP 服务，给 mcphub 当远程 MCP 用。
# 只监听 docker0 内网地址，并且只放行 mcphub 所在的内网段。
set -e
REPO_RAW="https://raw.githubusercontent.com/sue1231511/acp-bridge/main"
DIR=/root/host-shell
MCPHUB_PUBLIC="https://mcp.ottercathome.com/mcp"
MCPHUB_CONTAINER_PREFIX="t5t4ooy4u1m3tcawo1nlrmly"
PORT=8792

echo "== 1. 先确认 mcphub 公网入口需要密钥"
code=$(curl -s -m 15 -o /dev/null -w '%{http_code}' -X POST "$MCPHUB_PUBLIC" \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"0"}}}' || true)
if [ "$code" != "401" ] && [ "$code" != "403" ]; then
  echo "❌ 不带密钥访问 mcphub 返回了 HTTP $code，不是 401/403。"
  echo "   说明 mcphub 可能谁都能连。先在 mcphub 设置里打开 Bearer 鉴权，再重新运行这个脚本。"
  exit 1
fi
echo "   ✅ 不带密钥会被拒绝（HTTP $code）"

echo "== 2. 下载程序"
mkdir -p "$DIR"
TMP=$(mktemp --suffix=.py)
curl -fsSL "$REPO_RAW/host_shell_mcp.py?t=$(date +%s)" -o "$TMP"
python3 -m py_compile "$TMP"
mv "$TMP" "$DIR/host_shell_mcp.py"
chmod 644 "$DIR/host_shell_mcp.py"

echo "== 3. 生成配置"
DOCKER_IP=$(ip -4 addr show docker0 | awk '/inet /{split($2,a,"/");print a[1];exit}')
[ -n "$DOCKER_IP" ] || { echo "❌ 找不到 docker0 的地址"; exit 1; }
if [ ! -f "$DIR/shell.env" ]; then
  printf 'SHELL_TOKEN=%s\nSHELL_HOST=%s\nSHELL_PORT=%s\nSHELL_CWD=/root\n' \
    "$(openssl rand -hex 32)" "$DOCKER_IP" "$PORT" > "$DIR/shell.env"
fi
chmod 600 "$DIR/shell.env"

cat > /etc/systemd/system/host-shell.service << EOF
[Unit]
Description=host-shell MCP（在服务器本机执行命令）
After=network-online.target docker.service

[Service]
EnvironmentFile=$DIR/shell.env
Environment=HOME=/root
ExecStart=/usr/bin/python3 $DIR/host_shell_mcp.py
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now host-shell
systemctl restart host-shell
sleep 2
systemctl is-active --quiet host-shell || { journalctl -u host-shell -n 20 --no-pager; exit 1; }
echo "   ✅ host-shell 在运行，监听 $DOCKER_IP:$PORT"

echo "== 4. 防火墙：只放行 mcphub 所在的内网段"
HUB=$(docker ps --format '{{.Names}}' | grep "^$MCPHUB_CONTAINER_PREFIX" | head -1)
[ -n "$HUB" ] || { echo "❌ 找不到 mcphub 容器"; exit 1; }
HUB_IP=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}' "$HUB" | awk '{print $1}')
HUB_NET=$(echo "$HUB_IP" | awk -F. '{print $1"."$2"."$3".0/24"}')
ufw allow from "$HUB_NET" to "$DOCKER_IP" port "$PORT" proto tcp comment 'mcphub -> host-shell' >/dev/null
echo "   ✅ 已放行 $HUB_NET -> $DOCKER_IP:$PORT"

echo "== 5. 从 mcphub 容器里测一下能不能连上"
docker exec "$HUB" node -e "fetch('http://$DOCKER_IP:$PORT/health').then(r=>console.log('   ✅ 连通，HTTP',r.status)).catch(e=>{console.log('   ❌ 连不上：',e.message);process.exit(1)})"

. "$DIR/shell.env"
echo
echo "================ 在 mcphub 里添加这个服务 ================"
echo "类型：Streamable HTTP"
echo "地址：http://$DOCKER_IP:$PORT/mcp"
echo "请求头：Authorization = Bearer $SHELL_TOKEN"
echo "=========================================================="
echo "（这串 token 等于服务器的 root 权限，只填进 mcphub，不要发给任何人，也不要贴进聊天。）"
