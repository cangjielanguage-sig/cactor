#!/usr/bin/env python3
"""W13 开发体验端到端验证：真实可执行文件 + 独立临时工程 + 宏展开快照。

流程：
  1. 运行 `cactor_examples.w13_dx all`：协议宏编解码 / schema 差异 / 无宏手写路径；
  2. 两个独立进程各运行一次 `protocol`：清单摘要与类型编号跨进程逐字一致（确定性）；
  3. 独立临时工程（只依赖 core + foundation，不依赖 macros）手写 ProtocolManifest 与编解码，
     真实 cjpm build/run：证明"无宏项目可构建"；
  4. 运行 `tools/check_macro_snapshots.py`：编译器真实展开结果与已提交快照一致；
  5. 编译宏负例（读过 docs）：协议负例与正例全部按预期（编译失败给出可读诊断 / 正例通过）。

退出码 0 全通过，1 失败。
"""
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w13_dx')


def runtime_lib_dirs():
    explicit = os.environ.get('CACTOR_RUNTIME_LIB_DIRS')
    if explicit:
        return explicit
    dirs = []
    home = os.environ.get('CANGJIE_HOME', '')
    candidates = ([home] if home else []) + [os.path.expanduser('~/cangjie'),
                                            os.path.expanduser('~/.cangjie/1.2.0/cangjie')]
    for c in candidates:
        for arch in ('aarch64', 'x64'):
            p = os.path.join(c, 'runtime', 'lib', 'darwin_%s_cjnative' % arch)
            if os.path.isdir(p):
                dirs.append(p)
    return ':'.join(dirs)


def env_with_lib(extra=None):
    env = dict(os.environ)
    lib = runtime_lib_dirs()
    if lib:
        env['DYLD_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_LIBRARY_PATH', '')
        env['DYLD_FALLBACK_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_FALLBACK_LIBRARY_PATH', '')
    if extra:
        env.update(extra)
    return env


def run(cmd, cwd=None, timeout=600):
    proc = subprocess.run(cmd, cwd=cwd or ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, env=env_with_lib())
    return proc.returncode, proc.stdout


def main():
    failures = []
    if not os.path.exists(BIN):
        print('找不到 %s，先执行：source tools/env.sh && cjpm build' % BIN, file=sys.stderr)
        return 1

    # --- 阶段 1：示例全模式自检 ---
    rc, out = run([BIN, 'all'])
    for tag in ('PROTOCOL ok', 'SCHEMA compat=', 'MANUAL ok', 'w13_dx：通过'):
        if tag not in out:
            failures.append('示例输出缺少 %s：%s' % (tag, out.strip()))
    if rc != 0:
        failures.append('示例退出码 %s' % rc)
    if not failures:
        print('OK  w13_dx 三种路径自检通过（协议宏 / schema 差异 / 无宏手写）')

    # --- 阶段 2：跨进程确定性 ---
    digests = []
    for _ in range(2):
        rc, out = run([BIN, 'protocol'])
        m = re.search(r'PROTOCOL ok digest=([0-9a-f]{64}) place=(\d+) cancel=(\d+)', out)
        if rc != 0 or not m:
            failures.append('重复运行 protocol 失败 rc=%s out=%s' % (rc, out.strip()))
            break
        digests.append((m.group(1), m.group(2), m.group(3)))
    if len(digests) == 2:
        if digests[0] != digests[1]:
            failures.append('协议清单摘要跨进程不一致：%s vs %s' % (digests[0], digests[1]))
        elif digests[0][1] != '1' or digests[0][2] != '2':
            failures.append('稳定类型编号不是 1/2：%s' % (digests[0],))
        else:
            print('OK  协议清单摘要与稳定类型编号跨进程一致（%s）' % digests[0][0][:12])

    # --- 阶段 3：无宏项目构建 ---
    with tempfile.TemporaryDirectory() as tmp:
        for module in ('foundation', 'core'):
            dst = os.path.join(tmp, module)
            os.makedirs(dst)
            subprocess.check_call(['cp', '-R', os.path.join(ROOT, 'modules', module, 'src'), dst])
            subprocess.check_call(['cp', os.path.join(ROOT, 'modules', module, 'cjpm.toml'), dst])
        app = os.path.join(tmp, 'app')
        os.makedirs(os.path.join(app, 'src'))
        with open(os.path.join(app, 'cjpm.toml'), 'w', encoding='utf-8') as f:
            f.write('''[package]
name = "no_macro_app"
version = "1.0.0"
cjc-version = "1.2.0"
output-type = "executable"

[dependencies]
cactor_core = { path = "../core" }
cactor_foundation = { path = "../foundation" }
''')
        with open(os.path.join(app, 'src', 'main.cj'), 'w', encoding='utf-8') as f:
            f.write('''package no_macro_app

import cactor_core.protocol.*
import cactor_core.message.*

main(): Int64 {
    let manifest = ProtocolManifest("manual.e2e", 1, [
        ProtocolTypeSpec(1, "Submit", [
            ProtocolFieldSpec(1, "orderId", ProtocolFieldType.StringType),
            ProtocolFieldSpec(2, "amount", ProtocolFieldType.Int64Type)
        ])
    ])
    let w = ProtocolFieldWriter(manifest, 1)
    w.writeString(1, "e2e-1")
    w.writeInt64(2, 7)
    let frame = w.finish()
    let d = ProtocolDecoder(frame, manifest)
    let rf = d.fields()
    if (rf.readString(1) == "e2e-1" && rf.readInt64(2) == 7 && d.skippedExtensions() == 0) {
        println("NO-MACRO OK " + manifest.digest())
        0
    } else {
        1
    }
}
''')
        rc, out = run(['cjpm', 'run'], cwd=app)
        if rc != 0 or 'NO-MACRO OK' not in out or not re.search(r'NO-MACRO OK [0-9a-f]{64}', out):
            failures.append('无宏项目构建/运行失败 rc=%s out=%s' % (rc, out.strip()[-500:]))
        else:
            print('OK  无宏项目仅依赖 core/foundation 即可构建并运行协议编解码')

    # --- 阶段 4：宏展开快照 ---
    rc, out = run([sys.executable, os.path.join(ROOT, 'tools', 'check_macro_snapshots.py')])
    if rc != 0:
        failures.append('宏展开快照检查失败：%s' % out.strip())
    else:
        print('OK  cjc --debug-macro 真实展开结果与已提交快照一致')

    # --- 阶段 5：宏编译正负例（协议部分） ---
    protocol_cases = [
        'protocol_duplicate_type_id', 'protocol_missing_type_ids', 'protocol_unsupported_field',
        'protocol_extra_ctor_id', 'protocol_not_enum', 'protocol_handwritten_message_type',
        'protocol_ok', 'protocol_no_macro_ok',
    ]
    for case in protocol_cases:
        rc, out = run(['cjpm', 'build'], cwd=os.path.join(ROOT, 'tools', 'negative', case))
        if case.endswith('_ok'):
            if rc != 0:
                failures.append('正例 %s 编译失败：%s' % (case, out[-400:]))
        else:
            if rc == 0:
                failures.append('负例 %s 意外编译通过' % case)
    if not any('负例' in f or '正例' in f for f in failures):
        print('OK  协议宏正负例编译检查全部符合预期（%d 个工程）' % len(protocol_cases))

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('\nPASS: W13 开发体验端到端全部通过')
    return 0


if __name__ == '__main__':
    sys.exit(main())
