"""从仓库根目录运行 source tools/env.sh && python3 tools/ddata_upgrade.py。需要 v2 基线提交。"""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
V2 = '15657018ccdf2770244530248b26e076d1bc1bba'
MODULES = ['foundation', 'core', 'runtime', 'cactor', 'remote', 'persistence', 'cluster', 'testkit']


def build(directory, version):
    # 两份隔离源码各自编译，避免复用不同版本的 target 或依赖业务示例的第三方库。
    directory.mkdir()
    paths = ['modules/' + name for name in MODULES]
    if version == 2:
        archive = directory / 'baseline.tar'
        subprocess.run(['git', 'archive', '-o', archive, V2, 'cjpm.toml', *paths], cwd=ROOT, check=True)
        subprocess.run(['tar', '-xf', archive], cwd=directory, check=True)
    else:
        shutil.copy(ROOT / 'cjpm.toml', directory)
        for path in paths:
            shutil.copytree(ROOT / path, directory / path, ignore=shutil.ignore_patterns('target', '.git'))
    probe = directory / 'probe'
    (probe / 'src').mkdir(parents=True)
    shutil.copy(ROOT / 'tools/repro/ddata_upgrade.cj', probe / 'src/main.cj')
    deps = ''.join(f'{"cactor" if m == "cactor" else "cactor_" + m} = {{ path = "../modules/{m}" }}\n' for m in MODULES)
    (probe / 'cjpm.toml').write_text('[package]\nname = "ddata_upgrade"\nversion = "1.0.0"\n'
                                    'cjc-version = "1.2.0"\noutput-type = "executable"\n[dependencies]\n' + deps)
    workspace = directory / 'cjpm.toml'
    text = workspace.read_text()
    start = text.index('members = [')
    end = text.index(']', start)
    workspace.write_text(text[:start] + 'members = [' + ', '.join(f'"{p}"' for p in paths + ['probe']) + text[end:])
    print(f'编译 ddata v{version}', flush=True)
    proc = subprocess.run(['cjpm', 'build'], cwd=directory, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, timeout=600)
    if proc.returncode:
        raise RuntimeError(proc.stdout[-4000:])
    # macOS 系统 Python 会清除 DYLD_*，让子进程自行加载项目环境并原位启动。
    return ['bash', '-c', 'source "$0" && exec "$@"', ROOT / 'tools/env.sh',
            directory / 'target/release/bin/ddata_upgrade']


def exercise(binaries, version, initial, ready):
    binary = binaries[version]
    seed = subprocess.Popen([*binary, 'seed', ready, str(initial)], stdout=subprocess.PIPE, text=True)
    try:
        deadline = time.monotonic() + 25
        while seed.poll() is None and time.monotonic() < deadline:
            if ready.exists() and ready.read_text().endswith('\n'):
                break
            time.sleep(0.05)
        else:
            raise RuntimeError(f'v{version} 种子未就绪')
        address = ready.read_text().strip()
        other = 3 if version == 2 else 2
        subprocess.run([*binaries[other], 'reject', address, str(version)], check=True, timeout=30)
        peer = subprocess.run([*binary, 'peer', address, str(initial)], check=True, timeout=50,
                              stdout=subprocess.PIPE, text=True)
        output, _ = seed.communicate(timeout=30)
        results = [line for line in output.splitlines() if line.startswith('RESULT ')]
        if seed.returncode or results != [f'RESULT {version} {initial + 1}'] or results[0] not in peer.stdout.splitlines():
            raise RuntimeError(f'双副本核对失败 {output} {peer.stdout}')
        exported = int(results[0].split()[2])
        print(f'v{version} 拒绝 v{other}，双节点写入并核对通过，订单数 {initial} → {exported}', flush=True)
        return exported
    finally:
        if seed.poll() is None:
            seed.kill()
        seed.wait()


if __name__ == '__main__':
    os.environ['CACTOR_LOG_LEVEL'] = 'off'
    with tempfile.TemporaryDirectory(prefix='cactor-upgrade-') as tmp:
        base = Path(tmp)
        binaries = {v: build(base / str(v), v) for v in (2, 3)}
        count = 40
        for stage, version in enumerate((2, 3, 2)):
            count = exercise(binaries, version, count, base / f'ready-{stage}')
        print('ddata v2 → v3 → v2 停机升级与回滚演练通过')
