#!/bin/bash
# fnm-lite 卸载：拆接管、删单元、删运行文件，保留用户数据（root），幂等。
set -u
DIR=/usr/local/fnm_lite

# 1) 停服务 + 还原 socket + 删单元
[ -x "$DIR/teardown_units.sh" ] && bash "$DIR/teardown_units.sh"

# 2) 删可再生产物（代码/脚本/日志），保留 conf/ 用户配置和 data/registry
for f in mitm.py ensure_takeover.sh setup_units.sh teardown_units.sh \
         pkg_install.sh pkg_uninstall.sh fnm.log pkg.log; do
    rm -f "$DIR/$f"
done
rm -rf "$DIR/ui" "$DIR/__pycache__"
exit 0
