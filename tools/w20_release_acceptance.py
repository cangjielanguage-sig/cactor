#!/usr/bin/env python3
"""W20 发布验收：独立复跑、生产数据恢复演练、升级/回滚、兼容矩阵、容量边界与文档门禁。

每个阶段使用真实文件存储与独立进程（`cactor_examples.w20_recovery`），全部在隔离临时目录执行。
任一步失败退出码 1；全部通过输出 PASS 并退出 0。

用法：
    source tools/env.sh && cjpm build
    python3 tools/w20_release_acceptance.py
"""
import hashlib
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w20_recovery')
BENCH = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.typed_spawn_bench')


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


def run(cmd, timeout=300):
    env = dict(os.environ)
    lib = runtime_lib_dirs()
    if lib:
        env['DYLD_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_LIBRARY_PATH', '')
        env['DYLD_FALLBACK_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_FALLBACK_LIBRARY_PATH', '')
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env, timeout=timeout)
    return proc.returncode, proc.stdout


def find_line(text, prefix):
    for line in text.splitlines():
        if line.startswith(prefix):
            return line
    return None


def parse_kv(line):
    out = {}
    if not line:
        return out
    for part in line.split():
        if '=' in part:
            k, v = part.split('=', 1)
            out[k] = v
    return out


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(65536), b''):
            h.update(chunk)
    return h.hexdigest()


def main():
    failures = []
    if not os.path.exists(BIN):
        print('找不到 %s，先执行：source tools/env.sh && cjpm build' % BIN, file=sys.stderr)
        return 1
    tmp = tempfile.mkdtemp(prefix='cactor-w20-')
    try:
        # ================= 阶段 1：发布清单 =================
        art_dir = os.path.join(tmp, 'artifacts')
        os.makedirs(art_dir)
        for name, content in [('cactor-readme.md', b'# CActor artifact\n'),
                              ('snapshot.txt', b'schema=1\nmodules=19\n'),
                              ('checksums.txt', b'placeholder\n')]:
            with open(os.path.join(art_dir, name), 'wb') as f:
                f.write(content)
        manifest_path = os.path.join(tmp, 'release.manifest')
        rc, out = run([BIN, 'release-write', manifest_path, '1.3.0', '3d87ec7',
                       '2026-12-15T10:00:00Z', platform.system().lower() + '-' + platform.machine(),
                       'cjc 1.2.0', art_dir])
        m = re.search(r'RELEASE-WRITTEN version=1.3.0 artifacts=3 digest=([0-9a-f]{64})', out)
        if rc != 0 or not m:
            failures.append('release-write 失败：%s' % out.strip())
        else:
            rc2, out2 = run([BIN, 'release-check', manifest_path, art_dir])
            if rc2 != 0 or 'RELEASE-OK version=1.3.0 artifacts=3' not in out2:
                failures.append('release-check 一致清单失败：%s' % out2.strip())
            else:
                print('OK  发布清单生成/核对通过（%s）' % m.group(1)[:12])
            # 篡改产物后核对必须失败
            with open(os.path.join(art_dir, 'snapshot.txt'), 'ab') as f:
                f.write(b'tampered')
            rc3, out3 = run([BIN, 'release-check', manifest_path, art_dir])
            if rc3 == 0 or 'RELEASE-PROBLEMS' not in out3:
                failures.append('篡改产物未被 release-check 发现：%s' % out3.strip())
            else:
                print('OK  篡改产物被发布清单核对明确拒绝')
            with open(os.path.join(art_dir, 'snapshot.txt'), 'wb') as f:
                f.write(b'schema=1\nmodules=19\n')
            # 篡改清单后解析/核对必须失败
            tampered_manifest = os.path.join(tmp, 'release.tampered')
            with open(manifest_path, encoding='utf-8') as f:
                text = f.read()
            lines = text.splitlines()
            changed = False
            for i, line in enumerate(lines):
                if line.startswith('artifact=snapshot.txt|artifact|'):
                    parts = line.split('|')
                    parts[3] = ('0' if parts[3][0] != '0' else '1') + parts[3][1:]
                    lines[i] = '|'.join(parts)
                    changed = True
            if not changed:
                failures.append('发布清单中未找到 snapshot.txt 产物行，无法做篡改核对')
            with open(tampered_manifest, 'w', encoding='utf-8') as f:
                f.write('\n'.join(lines) + '\n')
            rc4, out4 = run([BIN, 'release-check', tampered_manifest, art_dir])
            if rc4 == 0 or 'RELEASE-' not in out4:
                failures.append('篡改发布清单未被拒绝：%s' % out4.strip())
            else:
                print('OK  篡改发布清单被明确拒绝')

        # ================= 阶段 2：生产数据恢复演练 =================
        dirA = os.path.join(tmp, 'dataA')
        rc, out = run([BIN, 'seed', dirA, '5'])
        stateA = parse_kv(find_line(out, 'STATE'))
        if rc != 0 or stateA.get('events') != '5' or stateA.get('snapshot') != '5' or \
                stateA.get('invariant') != 'true' or stateA.get('objectOk') != 'true':
            failures.append('seed A 失败：%s' % out.strip())
        backupA = os.path.join(tmp, 'backupA')
        if not failures:
            shutil.copytree(dirA, backupA)
            print('OK  seed A 写入 5 条事件/快照/运行/流/制品并完成隔离备份')
        rc, out = run([BIN, 'append', dirA, '6', '3'])
        stateB = parse_kv(find_line(out, 'STATE'))
        if rc != 0 or stateB.get('events') != '8' or stateB.get('snapshot') != '8':
            failures.append('append B 失败：%s' % out.strip())
        else:
            print('OK  append B 续写 3 条（事件 5→8），状态可校验')
        rc, out = run([BIN, 'damage', dirA])
        if rc != 0 or 'DAMAGED' not in out:
            failures.append('damage 注入失败：%s' % out.strip())
        rc, out = run([BIN, 'verify', dirA])
        if rc == 0 or 'VERIFY-ERROR' not in out:
            failures.append('损坏存储在 verify 时未明确失败：%s' % out.strip())
        else:
            print('OK  damage 后 verify 明确失败（%s）' % find_line(out, 'VERIFY-ERROR'))
        # 从备份恢复
        shutil.rmtree(dirA)
        shutil.copytree(backupA, dirA)
        rc, out = run([BIN, 'verify', dirA])
        restoredA = parse_kv(find_line(out, 'STATE'))
        if rc != 0 or restoredA != stateA:
            failures.append('备份恢复后状态与 A 不一致：rc=%s out=%s' % (rc, out.strip()))
        else:
            print('OK  备份恢复后 verify 通过，eventDigest/快照/费用/游标/对象与 A 逐字一致')
        # 重放 6..8 事件：得到与 B 相同的状态
        rc, out = run([BIN, 'append', dirA, '6', '3'])
        replayB = parse_kv(find_line(out, 'STATE'))
        if rc != 0 or replayB != stateB:
            failures.append('重放后状态与 B 不一致：rc=%s out=%s' % (rc, out.strip()))
        else:
            print('OK  从备份重放同一批事件后状态与 B 完全一致（%s）' % replayB.get('eventDigest')[:12])

        # ================= 阶段 3：升级 / 回滚（W07 清单） =================
        w07 = os.path.join(tmp, 'migration.w07')
        rc, out = run([BIN, 'export', dirA, w07])
        if rc != 0 or 'EXPORTED events=8' not in out:
            failures.append('导出迁移清单失败：%s' % out.strip())
        rc, out = run([BIN, 'check-manifest', w07])
        if rc != 0 or 'MANIFEST-OK' not in out:
            failures.append('合法迁移清单校验失败：%s' % out.strip())
        else:
            print('OK  导出 W07 迁移清单并校验通过（events=8）')
        # 篡改清单必须失败
        with open(w07, encoding='utf-8') as f:
            wtext = f.read()
        tampered = os.path.join(tmp, 'migration.tampered')
        mid = len(wtext) // 2
        flipped = wtext[:mid] + ('A' if wtext[mid] != 'A' else 'B') + wtext[mid + 1:]
        with open(tampered, 'w', encoding='utf-8') as f:
            f.write(flipped)
        rc, out = run([BIN, 'check-manifest', tampered])
        if rc == 0:
            failures.append('篡改迁移清单未被拒绝：%s' % out.strip())
        else:
            print('OK  篡改迁移清单被 check-manifest 明确拒绝')
        # 导入到全新隔离目录并核对
        dirC = os.path.join(tmp, 'dataC')
        rc, out = run([BIN, 'import', w07, dirC])
        imported = parse_kv(find_line(out, 'STATE-EVENTS'))
        if rc != 0 or imported.get('events') != '8' or imported.get('eventDigest') != stateB.get('eventDigest') \
                or imported.get('snapshot') != stateB.get('snapshot'):
            failures.append('隔离导入结果与源不一致：rc=%s out=%s' % (rc, out.strip()))
        else:
            print('OK  隔离目录导入后事件数/摘要/快照与源一致（且未覆盖旧目录）')
        # 重复导入非空目标必须拒绝
        rc, out = run([BIN, 'import', w07, dirC])
        if rc == 0:
            failures.append('非空目标重复导入未被拒绝：%s' % out.strip())
        else:
            print('OK  非空目标导入被拒绝（不覆盖已有数据）')

        # ================= 阶段 4：兼容矩阵 =================
        rc, out = run([BIN, 'compat'])
        cmd = parse_kv(find_line(out, 'COMPAT'))
        expected = {
            'cactor.sharding.hash': '2', 'cactor.sharding.protocol': '2',
            'cactor.cluster.gossip': '2', 'cactor.ddata.protocol': '3',
        }
        ok_compat = rc == 0 and all(cmd.get(k) == v for k, v in expected.items()) and \
            cmd.get('sameAccepted') == 'true' and cmd.get('mismatchRejected') == 'true' and \
            cmd.get('missingRejected') == 'true'
        if not ok_compat:
            failures.append('兼容矩阵核对失败：%s' % out.strip())
        else:
            print('OK  兼容矩阵核对通过（4 键值一致；不一致/缺记录被拒）')

        # ================= 阶段 5：容量边界报告 =================
        cores = os.cpu_count() or 0
        mem = ''
        host = platform.system().lower() + '-' + platform.machine()
        if os.path.exists(BENCH):
            rc, out = run([BENCH, '1000', '2'], timeout=300)
            m = re.search(r'(\d+)\s*msg/s', out)
            sample = m.group(1) if (rc == 0 and m) else 'n/a'
        else:
            sample = 'n/a'
        print('CAPACITY host=%s cores=%s typed_spawn_bench_msg_per_s=%s scope=local-smoke ONLY '
              '(NOT S1/S2/S3/S4/S5; full boundary in docs/zh/TROUBLESHOOTING.md)' % (host, cores, sample))

        # ================= 阶段 6：文档门禁 =================
        required = {
            'docs/zh/DEPLOYMENT.md': ['生产数据恢复演练', 'W20', '事件日志'],
            'docs/zh/MIGRATION.md': ['升级与回滚操作手册', 'cactor.ddata.protocol', '回滚手册'],
            'docs/zh/TROUBLESHOOTING.md': ['容量边界与已知限制', 'S3', '未验证'],
            'docs/DEPLOYMENT.md': ['Production Data Recovery Drill', 'W20'],
            'docs/MIGRATION.md': ['Upgrade and Rollback Runbook', 'Compatibility matrix'],
            'docs/TROUBLESHOOTING.md': ['Capacity Boundary and Known Limitations', 'S3'],
        }
        for rel, needles in required.items():
            path = os.path.join(ROOT, rel)
            if not os.path.exists(path):
                failures.append('缺少文档 %s' % rel)
                continue
            text = open(path, encoding='utf-8').read()
            for needle in needles:
                if needle not in text:
                    failures.append('文档 %s 缺少必要内容「%s」' % (rel, needle))
        if not any('文档' in f for f in failures):
            print('OK  中英文恢复演练/升级回滚/容量边界文档门禁通过（%d 份）' % len(required))

    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('\nPASS: W20 发布验收全部通过（独立进程恢复演练/升级回滚/兼容矩阵/文档门禁；容量仅本地冒烟，未宣称 S1–S5）')
    return 0


if __name__ == '__main__':
    sys.exit(main())
