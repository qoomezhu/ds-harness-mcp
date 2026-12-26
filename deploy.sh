#!/bin/sh
# Deploy helper: copy files to /opt and install the systemd unit.
set -eu
DEST=/opt/dsh-kelivo-mcp
sudo install -Dm755 gateway.py "$DEST/gateway.py"
if [ ! -f /etc/default/dsh-kelivo-mcp ]; then
    sudo install -Dm600 /dev/null /etc/default/dsh-kelivo-mcp
    printf 'KELIVO_MCP_TOKEN=' | sudo tee -a /etc/default/dsh-kelivo-mcp >/dev/null
    echo "Edit /etc/default/dsh-kelivo-mcp and set KELIVO_MCP_TOKEN."
    echo "If dsh or node is not on the service PATH, set DSH_PATH to include both."
    echo "Configure the DSH provider, then run this script again to start HTTP."
    exit 1
fi
sudo install -Dm644 dsh-kelivo-mcp.service /etc/systemd/system/dsh-kelivo-mcp.service
sudo systemctl daemon-reload
sudo systemctl enable --now dsh-kelivo-mcp
sudo systemctl status dsh-kelivo-mcp --no-pager
