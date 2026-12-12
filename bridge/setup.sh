#!/usr/bin/env sh
# Crea bridge/.venv con un Python >= 3.10 (scrapling no instala en 3.9, que es
# el python3 de macOS), instala las dependencias y baja el Chromium de patchright.
#
# Usa $PYTHON si está seteado; si no, el primero >= 3.10 que encuentre en el PATH.
# Ej.: PYTHON=~/.local/share/mise/installs/python/3.12.13/bin/python3.12 npm run setup:bridge
set -eu
cd "$(dirname "$0")"

ok() { "$1" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)' 2>/dev/null; }

PY="${PYTHON:-}"
if [ -n "$PY" ]; then
    ok "$PY" || { echo "PYTHON=$PY no es >= 3.10" >&2; exit 1; }
else
    for cand in python3.13 python3.12 python3.11 python3.10 python3; do
        if command -v "$cand" >/dev/null 2>&1 && ok "$cand"; then PY="$cand"; break; fi
    done
fi
[ -n "$PY" ] || { echo "No encontré Python >= 3.10. Instalá uno (mise, pyenv, brew) o pasalo con PYTHON=..." >&2; exit 1; }

echo "Usando $("$PY" -c 'import sys; print(sys.executable, sys.version.split()[0])')"
"$PY" -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt
.venv/bin/patchright install chromium
