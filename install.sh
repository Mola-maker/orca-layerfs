#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
mkdir -p /usr/local/bin "$HOME/.config/omalauncher/widgets"

chmod +x "$REPO_DIR/bin/orca-hub" "$REPO_DIR/bin/layerfs-arrow"
ln -sf "$REPO_DIR/bin/orca-hub" /usr/local/bin/orca-hub
ln -sf "$REPO_DIR/bin/layerfs-arrow" /usr/local/bin/layerfs-arrow
cp "$REPO_DIR/widgets/72-orca.owl" "$HOME/.config/omalauncher/widgets/72-orca.owl"

echo "Installed orca-hub + layerfs-arrow -> /usr/local/bin/"
echo "Deployed pixel widget -> $HOME/.config/omalauncher/widgets/72-orca.owl"
orca-hub agents || true
