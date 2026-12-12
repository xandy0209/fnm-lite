#!/bin/bash
# systemd ExecStartPre：把官方后端 socket 挪到 $REAL，原路径留给 MITM。
# 用 curl 退出码判断（0=有活监听，7=死文件），不看响应体。
SOCK=/var/run/trim_media.sock
REAL=/var/run/trim_media.real.sock

# 等官方后端绑出 socket，最多 30s（开机时可能启动较慢）
for i in $(seq 1 60); do
    if [ -S "$SOCK" ] || [ -S "$REAL" ]; then break; fi
    sleep 0.5
done

if [ -S "$SOCK" ]; then
    body=$(curl -s --max-time 2 --unix-socket "$SOCK" http://x/v/fnm/health 2>/dev/null)
    rc=$?
    if [ $rc -ne 0 ]; then
        rm -f "$SOCK"                      # 死文件
    elif echo "$body" | grep -q '"mitm":1'; then
        rm -f "$SOCK"                      # 旧 MITM 残留，删掉重绑
    else
        rm -f "$REAL"
        mv "$SOCK" "$REAL"                 # 官方活监听 → 保管
    fi
fi
exit 0
