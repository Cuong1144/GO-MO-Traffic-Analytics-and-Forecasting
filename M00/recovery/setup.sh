#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

if [[ $EUID != 0 || $(uname -m) != x86_64 ]]; then
  echo "Run as root on the GO-MO x86_64 node." >&2
  exit 1
fi
if ! /usr/bin/python3.10 -c 'import ensurepip' 2>/dev/null; then
  apt-get -o Acquire::Retries=3 -o DPkg::Lock::Timeout=120 install -y --no-install-recommends python3.10-venv
fi

home=/opt/gomo/recovery
install -d -m 755 "$home"
exec 9>"$home/.setup.lock"
flock 9
read -r lock_sha _ < <(sha256sum requirements-cpu.lock)
runtime="$home/py310-$lock_sha"
if [[ ! -f $runtime/.ready ]]; then
  umask 022
  /usr/bin/python3.10 -m venv "$runtime"
  sources=(--index-url https://pypi.org/simple --extra-index-url https://download.pytorch.org/whl/cpu)
  if [[ -n ${1:-} ]]; then sources=(--no-index --find-links "$1"); fi
  "$runtime/bin/python" -m pip --isolated --disable-pip-version-check install \
    --no-cache-dir --require-hashes --only-binary=:all: "${sources[@]}" -r requirements-cpu.lock
fi
runuser -u gomo -- "$runtime/bin/python" -m pip --disable-pip-version-check check
runuser -u gomo -- "$runtime/bin/python" -I -c '
import numpy, sys, torch
print("Python", sys.version.split()[0], "PyTorch", torch.__version__, "NumPy", numpy.__version__)
assert torch.version.cuda is None and torch.ones(1).numpy().shape == (1,)
'
touch "$runtime/.ready"
ln -sfn "$runtime" "$home/.current"
mv -Tf "$home/.current" "$home/current"
echo "GO-MO recovery Python: $runtime/bin/python"
