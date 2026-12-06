#!/bin/sh
# 安装 host-shell：在服务器本机执行命令的 MCP 服务。
# 对外由 Coolify 上的 shell-mcp 连接器（sue1231511/shell-Claude）负责鉴权和转发；
# host-shell 自己只监听 docker0 内网地址，并且只放行 Coolify 的内网段。
set -e
REPO_RAW="https://raw.githubusercontent.com/sue1231511/acp-bridge/main"
DIR=/root/host-shell
PORT=8792

echo "== 1. 下载程序"
mkdir -p "$DIR"
TMP=$(mktemp --suffix=.py)
curl -fsSL "$REPO_RAW/host_shell_mcp.py?t=$(date +%s)" -o "$TMP"
python3 -m py_compile "$TMP"
mv "$TMP" "$DIR/host_shell_mcp.py"
chmod 644 "$DIR/host_shell_mcp.py"

echo "== 2. 生成配置"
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

echo "== 3. 防火墙：只放行 Coolify 的内网段"
COOLIFY_NET=$(docker network inspect coolify -f '{{range .IPAM.Config}}{{.Subnet}} {{end}}' | awk '{print $1}')
[ -n "$COOLIFY_NET" ] || { echo "❌ 找不到 coolify 网络"; exit 1; }
ufw allow from "$COOLIFY_NET" to "$DOCKER_IP" port "$PORT" proto tcp comment 'coolify -> host-shell' >/dev/null
echo "   ✅ 已放行 $COOLIFY_NET -> $DOCKER_IP:$PORT"

. "$DIR/shell.env"
echo
echo "================ 填进 Coolify 里 shell-mcp 应用的环境变量 ================"
echo "HOST_SHELL_URL=http://$DOCKER_IP:$PORT/mcp"
echo "HOST_SHELL_TOKEN=$SHELL_TOKEN"
echo "=========================================================================="
echo "（HOST_SHELL_TOKEN 等于服务器的 root 权限，只填进 Coolify，不要发给任何人，也不要贴进聊天。）"
