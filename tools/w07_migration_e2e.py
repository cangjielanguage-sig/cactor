#!/usr/bin/env python3
"""W07 迁移闭环端到端验证：导出（进程 1）→ 导入（进程 2）→ 回退重放（进程 3）。

三个进程互不共享内存，只通过磁盘清单恢复，证明清单自包含、可跨进程/跨环境重放：
  - export：写入 ddata（ORSet 增删 + PNCounter）与文件事件/快照，导出清单；
  - import：全新目录与全新 Replicator 从清单恢复，业务投影行必须与导出时逐字一致；
  - rollback：同一清单再导入一个隔离目录，结果仍一致（回退重放）。
退出码 0 全通过，1 失败（二进制缺失 / 任一断言失败）。
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w07_migration')
EXPECTED = 'RESULT members=[x] hits=8 highest=3 snapSeq=2 snapState={"state":"paid"}'


def runtime_lib_dirs():
    """仓颉运行时与 OpenSSL 库目录；由 bash 子进程自行 export（macOS 会剥离父进程的 DYLD_*）。"""
    explicit = os.environ.get('CACTOR_RUNTIME_LIB_DIRS')
    if explicit:
        return explicit
    dirs = []
    home = os.environ.get('CANGJIE_HOME', '')
    candidates = ([home] if home else []) + [os.path.expanduser('~/cangjie'),
                                             os.path.expanduser('~/.cangjie/1.2.0/cangjie')]
    platform = 'darwin' if sys.platform == 'darwin' else 'linux'
    arch = 'aarch64' if os.uname().machine in ('arm64', 'aarch64') else 'x86_64'
    for cand in candidates:
        rt = os.path.join(cand, 'runtime', 'lib', '%s_%s_cjnative' % (platform, arch))
        if os.path.isdir(rt):
            dirs.append(rt)
            tl = os.path.join(cand, 'tools', 'lib')
            if os.path.isdir(tl):
                dirs.append(tl)
            break
    for openssl in ('/opt/homebrew/opt/openssl@3/lib', '/usr/local/opt/openssl@3/lib'):
        if os.path.isdir(openssl):
            dirs.append(openssl)
            break
    return ':'.join(d for d in dirs if d)


def run(args, timeout=120):
    libdirs = runtime_lib_dirs()
    script = ('export DYLD_LIBRARY_PATH="{d}"; export DYLD_FALLBACK_LIBRARY_PATH="{d}"; '
              'export LD_LIBRARY_PATH="{d}"; exec "$@"').format(d=libdirs)
    env = os.environ.copy()
    env['CACTOR_LOG_LEVEL'] = 'off'
    return subprocess.run(['/bin/bash', '-c', script, '_', BIN] + args,
                          capture_output=True, text=True, timeout=timeout, env=env)


def main():
    if not os.path.isfile(BIN):
        print('找不到二进制: %s（先 source tools/env.sh && cjpm build）' % BIN)
        return 1
    tmp = tempfile.mkdtemp(prefix='cactor-w07-e2e-')
    manifest = os.path.join(tmp, 'manifest.w07')
    failures = 0
    try:
        print('[1] export（进程 1）')
        r = run(['export', os.path.join(tmp, 'src'), manifest])
        if r.returncode != 0:
            print('  FAIL export rc=%d\n%s\n%s' % (r.returncode, r.stdout[-2000:], r.stderr[-2000:]))
            return 1
        export_lines = [l for l in r.stdout.splitlines() if l.startswith(('RESULT', 'DIGEST'))]
        export_result = [l for l in export_lines if l.startswith('RESULT')]
        export_digest = [l for l in export_lines if l.startswith('DIGEST')]
        print('  %s' % (export_result[0] if export_result else '(无 RESULT)'))
        if export_result != [EXPECTED]:
            print('  FAIL 导出结果不符: %s' % export_result)
            failures += 1
        if len(export_digest) != 1:
            print('  FAIL 缺少清单摘要')
            failures += 1
        else:
            print('  %s' % export_digest[0])
        if os.path.getsize(manifest) <= 0:
            print('  FAIL 清单为空')
            failures += 1

        print('[2] import（进程 2，全新目录/全新 Replicator）')
        r = run(['import', os.path.join(tmp, 'dst'), manifest])
        if r.returncode != 0:
            print('  FAIL import rc=%d\n%s\n%s' % (r.returncode, r.stdout[-2000:], r.stderr[-2000:]))
            return 1
        imported = [l for l in r.stdout.splitlines() if l.startswith('RESULT')]
        print('  %s' % (imported[0] if imported else '(无 RESULT)'))
        if imported != [EXPECTED]:
            print('  FAIL 导入结果与导出不一致')
            failures += 1
        else:
            print('  PASS 跨进程恢复一致')

        print('[3] rollback（进程 3，同一清单再导入隔离目录）')
        r = run(['import', os.path.join(tmp, 'rollback'), manifest])
        rolled = [l for l in r.stdout.splitlines() if l.startswith('RESULT')] if r.returncode == 0 else []
        if rolled != [EXPECTED]:
            print('  FAIL 回退重放不一致 rc=%d %s' % (r.returncode, rolled))
            failures += 1
        else:
            print('  PASS 回退重放一致')
    except subprocess.TimeoutExpired as e:
        print('  ERROR 超时: %s' % e)
        failures += 1
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    if failures == 0:
        print('W07 E2E: 全部通过')
        return 0
    print('W07 E2E: %d 项失败' % failures)
    return 1


if __name__ == '__main__':
    sys.exit(main())
