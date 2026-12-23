"""Exercise the shipped Bash UI argument conversion without Kafka or a browser."""
import os
from pathlib import Path
import subprocess
import pytest

ROOT = Path(__file__).resolve().parents[2]
SHELL = Path('C:/Program Files/Git/bin/bash.exe') if os.name == 'nt' else Path('/bin/bash')


def converted(*paths):
    driver = (ROOT/'infrastructure/tests/coordinated-acceptance.sh').read_text(encoding='utf-8')
    marker = '        if [[ "$node_bin" == *.exe ]]; then'
    block = driver.split(marker, 1)[1].split('        fi', 1)[0]
    script = ('source "$1"; shift; wslpath() { return 61; }; '
              'launch_paths() { local node_bin=native.exe ui_script="$1" input="$2" screen="$3" module="$4"; '
              'if [[ "$node_bin" == *.exe ]]; then\n'+block+'\nfi\n'
              'printf "%s\\n" "$ui_script" "$input" "$screen" "$module"; }; launch_paths "$@"')
    env = dict(os.environ, MSYS_NO_PATHCONV='1', LC_ALL='C.UTF-8')
    return subprocess.run([str(SHELL), '-c', script, 'test',
                           (ROOT/'infrastructure/tests/acceptance-common.sh').as_posix(), *paths],
                          capture_output=True, text=True, encoding='utf-8', env=env)


def test_shipped_ui_keeps_drive_mount_paths_with_spaces_and_unicode_when_wslpath_is_unavailable():
    paths = ['/mnt/c/diplom/infrastructure/tests/acceptance-ui.cjs',
             '/mnt/c/diplom/my input.json', '/mnt/d/lab/screens',
             '/mnt/c/Users/Артём/module path/playwright']
    reply = converted(*paths)
    assert reply.returncode == 0, reply.stderr
    assert reply.stdout.splitlines() == [p[5].upper()+':'+p[6:].replace('/', chr(92)) for p in paths]


def test_shipped_ui_stops_when_a_non_drive_path_cannot_be_converted():
    reply = converted('/home/artem/ui.cjs', '/mnt/c/in.json', '/mnt/c/out', '/mnt/c/module')
    assert reply.returncode != 0
    assert not reply.stdout.strip()
