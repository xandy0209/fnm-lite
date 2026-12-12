#!/bin/bash
# fnm-lite 安装：就位运行文件 → 写单元 → 启用 → 拉起（root），幂等。
# 由 cmd/main(start) 调用。PAYLOAD 是本脚本所在目录。
set -u
DIR=/usr/local/fnm_lite
SRC="$(cd "$(dirname "$0")" && pwd)"
LOG=$DIR/pkg.log

mkdir -p "$DIR/conf" "$DIR/data" "$DIR/ui"
# 就位运行文件（覆盖代码，但保留 conf/ 与 data/ 下的用户数据）
cp -f "$SRC/mitm.py"            "$DIR/mitm.py"
cp -f "$SRC/ensure_takeover.sh" "$DIR/ensure_takeover.sh"
cp -f "$SRC/setup_units.sh"     "$DIR/setup_units.sh"
cp -f "$SRC/teardown_units.sh"  "$DIR/teardown_units.sh"
cp -f "$SRC/pkg_uninstall.sh"   "$DIR/pkg_uninstall.sh"
# ui 页面全量拷贝（新加页面不用改这里）
for f in "$SRC"/ui/*; do
    [ -f "$f" ] && cp -f "$f" "$DIR/ui/"
done
chmod +x "$DIR"/*.sh 2>/dev/null

# 写单元 + 启用 + 拉起
bash "$DIR/setup_units.sh" >> "$LOG" 2>&1
systemctl enable fnm-lite.service >/dev/null 2>&1
systemctl restart fnm-lite.service
exit 0
