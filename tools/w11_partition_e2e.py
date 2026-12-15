#!/usr/bin/env python3
"""W11 分区复制端到端验证：真实独立进程。

流程：
  1. `place 3 n1:dc-a n2:dc-b n3:dc-c n4:dc-a` → RF=3 跨故障域放置，
     必须落在 3 个不同故障域（DOMAINS 三个域各 1 个副本）；
  2. `place 3 n1:dc-a n2:dc-a n3:dc-a` → 只有一个故障域时副本仍**有界**为 3，
     但必须如实落在同一故障域（不假装能跨域）；
  3. `place 3 n1:dc-a` → 节点不足时副本集**如实变小**为 1（不放大到 3）；
  4. `digest k1=1 k2=2` → 摘要稳定；两次相同输入摘要必须一致（内容摘要与键序无关）；
  5. `repair` 本地缺一个键 → 修复计划**精确定位**到那个键，且共同键不参与；
  6. `repair` 两侧完全相同 → 计划为空（不需要修复）；
  7. `migrate` → 联合迁移走完全部阶段：追平 → 联合传播 → 切换 → 旧副本只读 → 回收，
     且切换后代数推进。

退出码 0 全通过，1 失败。
"""
import os
import re
import subprocess
import sys

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w11_partition')
BIN_W11 = os.path.join(ROOT, 'target', 'w11', 'release', 'bin', 'cactor_examples.w11_partition')


def pick_bin():
    for path in (BIN, BIN_W11):
        if os.path.exists(path):
            return path
    print('找不到可执行文件，先执行：source tools/env.sh && cjpm build', file=sys.stderr)
    sys.exit(1)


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


def run(cmd, timeout=60):
    env = dict(os.environ)
    lib = runtime_lib_dirs()
    if lib:
        env['DYLD_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_LIBRARY_PATH', '')
        env['DYLD_FALLBACK_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_FALLBACK_LIBRARY_PATH', '')
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env)
    out, _ = proc.communicate(timeout=timeout)
    return proc.returncode, out.decode('utf-8', 'replace')


def lines(out, prefix):
    return [x for x in out.splitlines() if x.startswith(prefix)]


def main():
    binary = pick_bin()
    failures = []

    # --- 阶段 1：RF=3 跨故障域放置 ---
    rc, out = run([binary, 'place', '3', 'n1:dc-a', 'n2:dc-b', 'n3:dc-c', 'n4:dc-a'])
    dom = lines(out, 'DOMAINS')
    if rc != 0 or not dom:
        failures.append('放置失败 rc=%s out=%s' % (rc, out.strip()))
    else:
        parts = dom[0].split()[1:]
        counts = {}
        for p in parts:
            k, v = p.split('=')
            counts[k] = int(v)
        if len(counts) != 3 or any(v != 1 for v in counts.values()):
            failures.append('RF=3 未跨故障域铺开：%s' % dom[0])
        else:
            print('OK  RF=3 跨 3 个故障域各放 1 个副本')
    placed = lines(out, 'PLACED')
    if placed:
        p = placed[0].split()
        if len(p) < 3 or p[2] != '3':
            failures.append('副本数不是 3：%s' % placed[0])
        else:
            print('OK  副本集有界：恰好 3 个目标（epoch %s）' % p[1])

    # --- 阶段 2：单故障域时如实落在同一域 ---
    rc, out = run([binary, 'place', '3', 'n1:dc-a', 'n2:dc-a', 'n3:dc-a'])
    dom = lines(out, 'DOMAINS')
    if not dom or 'dc-a=3' not in dom[0]:
        failures.append('单故障域放置结果异常：%s' % (dom[0] if dom else out.strip()))
    else:
        print('OK  单故障域时如实落在同一域（不假装跨域）')

    # --- 阶段 3：节点不足时副本集变小 ---
    rc, out = run([binary, 'place', '3', 'n1:dc-a'])
    placed = lines(out, 'PLACED')
    if not placed or placed[0].split()[2] != '1':
        failures.append('节点不足时副本集没有如实变小：%s' % (placed[0] if placed else out.strip()))
    else:
        print('OK  节点不足时副本集如实变小为 1（不放大）')

    # --- 阶段 4：摘要稳定（与键序无关） ---
    rc, out1 = run([binary, 'digest', 'k1=1', 'k2=2'])
    rc, out2 = run([binary, 'digest', 'k2=2', 'k1=1'])
    d1 = lines(out1, 'DIGEST')
    d2 = lines(out2, 'DIGEST')
    if not d1 or not d2:
        failures.append('摘要模式没有输出')
    elif d1[0].split()[3] != d2[0].split()[3]:
        failures.append('摘要与键序有关：%s vs %s' % (d1[0], d2[0]))
    else:
        print('OK  桶摘要与键序无关、内容相同则摘要相同')

    # --- 阶段 5：修复计划精确定位缺失的键 ---
    rc, out = run([binary, 'repair', 'k1=1', 'k2=2', 'k1=1,k2=5,k3=9'])
    rep = lines(out, 'REPAIR')
    if not rep:
        failures.append('修复模式没有输出')
    else:
        body = rep[0]
        m = re.search(r'pull=(\d+)', body)
        keys = body.split('keys=')[1] if 'keys=' in body else ''
        if not m or m.group(1) != '2':
            failures.append('修复计划的拉取键数不对：%s' % body)
        elif 'k1,' in keys:
            failures.append('共同的键 k1 不应进入修复计划：%s' % body)
        else:
            print('OK  修复计划精确定位到分歧键（共同键不参与）')

    # --- 阶段 6：完全相同不需要修复 ---
    rc, out = run([binary, 'repair', 'k1=1', 'k1=1'])
    rep = lines(out, 'REPAIR')
    if not rep:
        failures.append('修复模式没有输出')
    else:
        m = re.search(r'pull=(\d+) push=(\d+)', rep[0])
        if not m or m.group(1) != '0' or m.group(2) != '0':
            failures.append('相同内容仍产生修复计划：%s' % rep[0])
        else:
            print('OK  内容一致时不需要修复（pull=0 push=0）')

    # --- 阶段 7：联合迁移走完全部阶段 ---
    rc, out = run([binary, 'migrate', 'old-node', 'new-node', 'dc-a', 'dc-b'])
    stages = lines(out, 'MIGRATE')
    if rc != 0 or len(stages) < 6:
        failures.append('联合迁移阶段不全：%s' % out.strip())
    else:
        joined = ' | '.join(stages)
        for expected in ('追平', '联合传播', '切换', '旧副本只读', '回收'):
            if expected not in joined:
                failures.append('联合迁移缺少阶段 %s：%s' % (expected, joined))
                break
        else:
            # 切换后代数必须推进
            switch = [x for x in stages if '切换' in x]
            if not switch or '代数=2' not in switch[0]:
                failures.append('切换后代数没有推进：%s' % switch[0] if switch else joined)
            else:
                print('OK  联合迁移走完全部阶段且切换后代数推进')

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('\nPASS: W11 分区复制端到端全部通过')
    return 0


if __name__ == '__main__':
    sys.exit(main())
