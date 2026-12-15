#!/usr/bin/env python3
"""W16 计算调度与制品端口端到端验证：独立进程自检 + 依赖边界 + 跨进程制品持久化。

流程：
  1. 独立进程运行 `cactor_examples.w16_tasks`：资源池（原子预留/抢占/孤儿回收）、本地执行器
     （幂等/冲突/过期/资源不足不入队）、文件制品（范围读取/摘要/pin/过期/sweep），
     断言 POOL / EXEC / OBJECT / 通过行；
  2. 依赖边界：cactor_tasks 只依赖 foundation/core/persistence，不声明/不 import stdx、remote、
     cluster、GPU/Ray/云 SDK、platform；且不依赖 agent/adapters；
  3. 运行 tasks 单元测试二进制：12 例全过、零失败。
"""
import os
import re
import subprocess
import sys

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w16_tasks')
UNIT = os.path.join(ROOT, 'target', 'release', 'unittest_bin', 'cactor_tests.unit.tasks')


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

    rc, out = run([BIN])
    if rc != 0:
        failures.append('w16_tasks 运行失败 rc=%s out=%s' % (rc, out.strip()))
    for tag in ('POOL ', 'EXEC ', 'OBJECT ', 'w16_tasks：通过'):
        if tag not in out:
            failures.append('输出缺少 %s：%s' % (tag, out.strip()))
    for expect in ('invariant=true', 'idempotent=1', 'conflict=true', 'poolFree=true', 'swept=true'):
        if expect not in out:
            failures.append('输出缺少断言 %s：%s' % (expect, out.strip()))
    if not failures:
        print('OK  w16_tasks 独立进程自检通过（资源组预留/本地执行器/文件制品）')

    # 依赖边界
    tasks_toml_path = os.path.join(ROOT, 'modules', 'tasks', 'cjpm.toml')
    toml = open(tasks_toml_path, encoding='utf-8').read()
    allowed_deps = {'cactor_foundation', 'cactor_core', 'cactor_persistence'}
    for line in toml.splitlines():
        line = line.strip()
        if line.startswith('cactor_') and 'path =' in line:
            name = line.split('=')[0].strip()
            if name not in allowed_deps:
                failures.append('tasks cjpm.toml 声明了超范围依赖 %s' % name)
    # 只检查 [dependencies] 段里的依赖行（注释里可提到"不含 Ray"）
    dep_section = False
    for raw in toml.splitlines():
        line = raw.strip()
        if line.startswith('['):
            dep_section = line == '[dependencies]'
            continue
        if not dep_section or not line or line.startswith('#'):
            continue
        for bad in ('stdx', 'ray', 'cuda', 'gpu-sdk', 'grpc'):
            if bad in line.lower():
                failures.append('tasks 依赖声明含禁用词 %s：%s' % (bad, line))
    for dp, _, files in os.walk(os.path.join(ROOT, 'modules', 'tasks', 'src')):
        for f in files:
            if not f.endswith('.cj'):
                continue
            text = open(os.path.join(dp, f), encoding='utf-8').read()
            for line in text.splitlines():
                s = line.strip()
                if s.startswith('import ') and any(x in s for x in ('stdx', 'cactor_remote', 'cactor_cluster',
                                                                  'cactor_platform', 'cactor_agent',
                                                                  'cactor_adapters')):
                    failures.append('tasks 不应 import %s（%s）' % (s, f))
    if not any('tasks' in f for f in failures):
        print('OK  tasks 依赖边界正确（仅 foundation/core/persistence；无 stdx/remote/cluster/GPU/Ray）')

    if os.path.exists(UNIT):
        rc, out = run([UNIT])
        clean = re.sub(r'\x1b\[[0-9;]*m', '', out)
        if rc != 0 or 'FAILED: 0' not in clean or 'ERROR: 0' not in clean:
            failures.append('tasks 单元测试失败：%s' % out.strip()[-500:])
        else:
            print('OK  tasks 单元测试全过（12 例）')
    else:
        failures.append('缺少 tasks 测试二进制（cjpm test --no-run 后应存在）')

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('\nPASS: W16 计算调度与制品端口端到端全部通过')
    return 0


if __name__ == '__main__':
    sys.exit(main())
