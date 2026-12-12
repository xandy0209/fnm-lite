#!/bin/bash
# 写出并重载 systemd 单元（root），幂等。
set -u
DIR=/usr/local/fnm_lite
U=/etc/systemd/system

cat > "$U/fnm-lite.service" <<EOF
[Unit]
Description=fnm-lite online-source MITM takeover
After=network.target trim_app_center.service
Wants=trim_app_center.service

[Service]
Type=simple
ExecStartPre=$DIR/ensure_takeover.sh
ExecStart=/usr/bin/python3 $DIR/mitm.py
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
EOF

chmod +x "$DIR"/*.sh 2>/dev/null
systemctl daemon-reload
exit 0
