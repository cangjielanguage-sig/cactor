#!/usr/bin/env python3
"""宏展开快照检查（W13，计划 §9 "生成源码位置、展开快照、正负例和运行时字节黄金样本一同审查"）。

对 `tools/negative/` 下登记的快照夹具用 `cjc --debug-macro` 真实展开，并从编译器生成的
`*.macrocall` 取宏展开结果，做确定性归一化（去尾部空白、压空行、把绝对路径替换为
相对路径、把临时输出目录脱敏）后与 `tools/macro-snapshots/<夹具>.txt` 比对。

用法：
    python3 tools/check_macro_snapshots.py           # 检查（CI 用）
    python3 tools/check_macro_snapshots.py --update  # 有意修改宏后更新快照（须在提交中审查）
"""
import difflib
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
SNAPSHOT_DIR = os.path.join(ROOT, 'tools', 'macro-snapshots')
# 夹具目录（tools/negative/<名>），按名排序
FIXTURES = [
    'macro_expansion_ok',
]

HEADER = (
    '// 宏展开快照（自动生成，勿手改；修改宏后运行 python3 tools/check_macro_snapshots.py --update）\n'
    '// 夹具：tools/negative/{name}/src/main.cj\n'
)


def normalize(text, name):
    """归一化编译器输出：去掉源文件路径前缀、压掉空行与行尾空白、折叠多空格。"""
    text = text.replace('\r\n', '\n')
    # 绝对路径脱敏
    text = text.replace(ROOT + os.sep, '')
    text = text.replace(os.path.join('tools', 'negative', name) + os.sep, '')
    out = []
    seen_content = False
    for line in text.split('\n'):
        line = line.rstrip()
        if not line:
            continue
        line = re.sub(r'[ \t]+', ' ', line)
        out.append(line)
        seen_content = True
    if not seen_content:
        return ''
    return HEADER.format(name=name) + '\n'.join(out) + '\n'


def expand(name):
    fixture = os.path.join(ROOT, 'tools', 'negative', name)
    src = os.path.join(fixture, 'src')
    if not os.path.isdir(src):
        sys.exit(f'找不到快照夹具：{fixture}')
    import_path = os.path.join(ROOT, 'target', 'release')
    if not os.path.isdir(import_path):
        sys.exit('找不到 target/release，请先执行 source tools/env.sh && cjpm build')
    macrocall = os.path.join(src, 'main.cj.macrocall')
    if os.path.exists(macrocall):
        os.remove(macrocall)
    with tempfile.TemporaryDirectory() as outdir:
        cmd = [
            'cjc', '-p', 'src',
            f'--import-path={import_path}',
            '--no-sub-pkg',
            f'--output-dir={outdir}',
            '--output-type=staticlib',
            '-o=x.a',
            '--debug-macro',
        ]
        proc = subprocess.run(cmd, cwd=fixture, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              text=True, env=os.environ.copy())
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.exit(f'夹具 {name} 编译失败（返回码 {proc.returncode}）')
    if not os.path.exists(macrocall):
        sys.exit(f'夹具 {name} 未生成 {macrocall}')
    with open(macrocall, encoding='utf-8') as f:
        text = f.read()
    try:
        os.remove(macrocall)
    except OSError:
        pass
    return normalize(text, name)


def main():
    update = '--update' in sys.argv
    os.makedirs(SNAPSHOT_DIR, exist_ok=True)
    bad = False
    for name in FIXTURES:
        expanded = expand(name)
        path = os.path.join(SNAPSHOT_DIR, f'{name}.txt')
        if update:
            with open(path, 'w', encoding='utf-8') as f:
                f.write(expanded)
            print(f'已更新宏展开快照 {os.path.relpath(path, ROOT)}')
            continue
        if not os.path.exists(path):
            print(f'缺少宏展开快照 {os.path.relpath(path, ROOT)}（运行 --update 生成并审查）')
            bad = True
            continue
        with open(path, encoding='utf-8') as f:
            expected = f.read()
        if expected != expanded:
            print(f'宏展开结果与快照不一致：{name}')
            diff = difflib.unified_diff(
                expected.splitlines(), expanded.splitlines(),
                fromfile='snapshot', tofile='current', lineterm='')
            for line in diff:
                print(line)
            bad = True
        else:
            print(f'宏展开快照一致：{name}')
    if bad:
        print('宏展开快照检查失败：宏展开输出有未登记变化；有意修改请 --update 并在提交中审查差异')
        return 1
    print(f'宏展开快照检查：通过（{len(FIXTURES)} 个夹具）')
    return 0


if __name__ == '__main__':
    sys.exit(main())
