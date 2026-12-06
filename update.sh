#!/bin/sh
# acp-update：从 GitHub 拉最新的 acp_bridge.py，先检查语法，再替换并重启；新版起不来就自动换回旧版。
set -e
REPO_RAW="https://raw.githubusercontent.com/sue1231511/acp-bridge/main"
DEST=/root/acp-bridge/acp_bridge.py
TMP=$(mktemp --suffix=.py)

curl -fsSL "$REPO_RAW/acp_bridge.py?t=$(date +%s)" -o "$TMP"
python3 -m py_compile "$TMP"

if [ -f "$DEST" ] && cmp -s "$TMP" "$DEST"; then
  echo "已经是最新版，不用更新"
  rm -f "$TMP"
  exit 0
fi

[ -f "$DEST" ] && cp "$DEST" "$DEST.bak"
mv "$TMP" "$DEST"
chmod 644 "$DEST"
systemctl restart acp-bridge
sleep 4

if systemctl is-active --quiet acp-bridge; then
  echo "✅ 更新完成：$(grep -m1 -o 'acp-bridge/[0-9.]*' "$DEST")，小服务正在运行"
else
  echo "❌ 新版没跑起来，已经换回旧版。下面是报错："
  journalctl -u acp-bridge -n 20 --no-pager
  [ -f "$DEST.bak" ] && cp "$DEST.bak" "$DEST" && systemctl restart acp-bridge
  exit 1
fi
