#!/bin/bash
# 停服务、删单元、把官方 socket 还原（root），幂等。
set -u
SOCK=/var/run/trim_media.sock
REAL=/var/run/trim_media.real.sock
U=/etc/systemd/system

systemctl stop fnm-lite.service >/dev/null 2>&1
systemctl disable fnm-lite.service >/dev/null 2>&1
rm -f "$U/fnm-lite.service"
systemctl daemon-reload
systemctl reset-failed 2>/dev/null

# 官方进程仍监听同一 inode，mv 回去即可，无需重启官方后端
if [ -S "$REAL" ]; then
    rm -f "$SOCK"
    mv "$REAL" "$SOCK"
fi
# 确认官方后端可用
for i in $(seq 1 20); do
    if curl -s --max-time 2 --unix-socket "$SOCK" http://x/ >/dev/null 2>&1; then
        break
    fi
    sleep 0.5
done
exit 0
