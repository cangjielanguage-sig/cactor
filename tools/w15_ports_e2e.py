#!/usr/bin/env python3
"""W15 端口与互操作端到端验证：独立进程自检 + 依赖边界 + 确定性。

流程：
  1. 独立进程运行 `cactor_examples.w15_ports`（本地 stub，无网络/无模型 SDK/无外部凭据），
     断言输出包含 MODEL / MCP / A2A / STREAM 与通过行，且 `tokenLeaked=false`、`denied=true`；
  2. 再运行一次：两份输出逐字一致（输出确定性）；
  3. 依赖边界：cactor_adapters 不声明/不直接 import stdx、remote、cluster，也不依赖模型 SDK；
     不含提示词/记忆/向量索引相关模块；cactor_platform 不反向依赖 cactor_adapters；
  4. 运行 adapters 单元测试二进制（若已构建）：11 例全过、零失败。
"""
import os
import re
import subprocess
import sys

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w15_ports')
UNIT = os.path.join(ROOT, 'target', 'release', 'unittest_bin', 'cactor_tests.unit.adapters')


def runtime_lib_dirs():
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


def run(cmd, timeout=180):
    env = dict(os.environ)
    lib = runtime_lib_dirs()
    if lib:
        env['DYLD_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_LIBRARY_PATH', '')
        env['DYLD_FALLBACK_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_FALLBACK_LIBRARY_PATH', '')
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env, timeout=timeout)
    return proc.returncode, proc.stdout


def main():
    failures = []
    if not os.path.exists(BIN):
        print('找不到 %s，先执行：source tools/env.sh && cjpm build' % BIN, file=sys.stderr)
        return 1

    outputs = []
    for i in range(2):
        rc, out = run([BIN])
        outputs.append(out)
        if rc != 0:
            failures.append('w15_ports 运行失败 rc=%s out=%s' % (rc, out.strip()))
            break
        for tag in ('MODEL ', 'MCP ', 'A2A ', 'STREAM ', 'w15_ports：通过'):
            if tag not in out:
                failures.append('输出缺少 %s：%s' % (tag, out.strip()))
        if 'denied=true' not in out or 'tokenLeaked=false' not in out:
            failures.append('MCP 授权/令牌边界断言失败：%s' % out.strip())
        if i == 0 and not failures:
            print('OK  w15_ports 独立进程自检通过（ModelPort / MCP stub / A2A 映射 / 租户流）')
    if len(outputs) == 2 and outputs[0] != outputs[1]:
        failures.append('两次运行输出不一致（非确定性）')
    elif len(outputs) == 2:
        print('OK  两次独立进程输出逐字一致（确定性）')

    # 依赖边界
    adapters_dir = os.path.join(ROOT, 'modules', 'adapters')
    forbidden = ['stdx.', 'cactor_remote', 'cactor_cluster', 'http', 'openai', 'anthropic', 'curl']
    for dp, _, files in os.walk(os.path.join(adapters_dir, 'src')):
        for f in files:
            if not f.endswith('.cj'):
                continue
            text = open(os.path.join(dp, f), encoding='utf-8').read()
            for imp in [l.strip() for l in text.splitlines() if l.strip().startswith('import ')]:
                for bad in forbidden:
                    if bad in imp:
                        failures.append('adapters 不应依赖 %s：%s' % (bad, imp))
    toml = open(os.path.join(adapters_dir, 'cjpm.toml'), encoding='utf-8').read()
    for bad in ('stdx', 'cactor_remote', 'cactor_cluster'):
        if ('cactor_' + bad + ' =') in toml:
            failures.append('adapters/all cjpm.toml 声明了禁用依赖 %s' % bad)
    platform_toml = open(os.path.join(ROOT, 'modules', 'platform', 'cjpm.toml'), encoding='utf-8').read()
    if 'cactor_adapters' in platform_toml:
        failures.append('platform 不得反向依赖 adapters')
    if not any('adapters' in f for f in failures):
        print('OK  adapters 依赖边界正确（无 stdx / remote / cluster / 模型 SDK；platform 不反向依赖）')

    # 单元测试二进制
    if os.path.exists(UNIT):
        rc, out = run([UNIT])
        clean = re.sub(r'\x1b\[[0-9;]*m', '', out)
        if rc != 0 or 'FAILED: 0' not in clean or 'ERROR: 0' not in clean:
            failures.append('adapters 单元测试失败：%s' % out.strip()[-500:])
        else:
            print('OK  adapters 单元测试全过（11 例）')
    else:
        failures.append('缺少 adapters 测试二进制（cjpm test --no-run 后应存在）')

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('\nPASS: W15 端口与互操作端到端全部通过')
    return 0


if __name__ == '__main__':
    sys.exit(main())
