#!/usr/bin/env python3
"""W12 联邦路由端到端验证：真实独立进程 + 真实回环 TCP。

流程：
  1. 进程 1 `directory 0 federated` → 区域目录服务，打印 DIRECTORY <mode> <地址>；
  2. 进程 2 `register <dirPort> d1 region-a 1 0 31` → 域登记；
  3. 进程 3 `register <dirPort> d2 region-a 1 32 63` → 第二个域登记；
  4. 进程 4 `resolve <dirPort> ...` → 解析出路由（必须 ROUTE 某个域）；
  5. 进程 5 `delta <dirPort> 0` → 目录增量（必须拿到连续的变更）；
  6. 进程 6 `directory 0 federated`（第二个域的联邦服务）+
     进程 7 `forward <port> ...` → 跨域消息经真实 TCP 投递到目标域；
  7. 进程 8 `gateway <hops> ...` → 受限委托令牌经网关转发（跳数与预算都受限）；
  8. 进程 9 `migrate ...` → 按域迁移走完全部阶段且代数推进；
  9. 进程 10 `scale <domains> <partitions>` → 规模化本地测量（报告实测口径）。

退出码 0 全通过，1 失败。
"""
import os
import re
import subprocess
import sys
import time

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w12_federation')
BIN_W12 = os.path.join(ROOT, 'target', 'w12', 'release', 'bin', 'cactor_examples.w12_federation')


def pick_bin():
    for path in (BIN, BIN_W12):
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


def launch(cmd):
    env = dict(os.environ)
    lib = runtime_lib_dirs()
    if lib:
        env['DYLD_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_LIBRARY_PATH', '')
        env['DYLD_FALLBACK_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_FALLBACK_LIBRARY_PATH', '')
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env)


def run(cmd, timeout=120):
    proc = launch(cmd)
    out, _ = proc.communicate(timeout=timeout)
    return proc.returncode, out.decode('utf-8', 'replace')


def wait_line(proc, pattern, timeout=25.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        line = proc.stdout.readline()
        if not line:
            break
        text = line.decode('utf-8', 'replace')
        m = re.search(pattern, text)
        if m:
            return m
    return None


def main():
    binary = pick_bin()
    failures = []
    procs = []

    try:
        # --- 阶段 1：区域目录 ---
        directory = launch([binary, 'directory', '0', 'federated'])
        procs.append(directory)
        m = wait_line(directory, r'DIRECTORY (\w+) 127\.0\.0\.1:(\d+)')
        if not m:
            print('FAIL: 目录进程没有打印 DIRECTORY')
            return 1
        if m.group(1) != 'federated':
            failures.append('目录模式不对：%s' % m.group(1))
        dir_port = int(m.group(2))
        print('OK  区域目录就绪（端口 %d，模式 %s）' % (dir_port, m.group(1)))

        # --- 阶段 2/3：两个域登记 ---
        rc, out = run([binary, 'register', str(dir_port), 'd1', 'region-a', '1', '0', '31'])
        if rc != 0 or 'REGISTERED d1' not in out:
            failures.append('域 d1 登记失败 rc=%s out=%s' % (rc, out.strip()))
        else:
            print('OK  域 d1 登记成功')
        rc, out = run([binary, 'register', str(dir_port), 'd2', 'region-a', '1', '32', '63'])
        if rc != 0 or 'REGISTERED d2' not in out:
            failures.append('域 d2 登记失败 rc=%s out=%s' % (rc, out.strip()))
        else:
            print('OK  域 d2 登记成功')

        # --- 阶段 4：解析路由 ---
        rc, out = run([binary, 'resolve', str(dir_port), 'prod-a', 'tenant-1', 'orders', 'order-1', '0'])
        line = [x for x in out.splitlines() if x.startswith('ROUTE') or x.startswith('MOVED') or x.startswith('NONE')]
        if not line:
            failures.append('解析没有输出：%s' % out.strip())
        elif not line[0].startswith('ROUTE'):
            failures.append('解析未得到路由：%s' % line[0])
        elif not re.match(r'^ROUTE d[12] region-a 1 ', line[0]):
            failures.append('解析结果格式异常：%s' % line[0])
        else:
            print('OK  解析出路由：%s' % line[0])

        # --- 阶段 5：目录增量 ---
        rc, out = run([binary, 'delta', str(dir_port), '0'])
        line = [x for x in out.splitlines() if x.startswith('DELTA')]
        if not line:
            failures.append('增量没有输出：%s' % out.strip())
        else:
            parts = line[0].split()
            if len(parts) < 3 or int(parts[2]) < 2:
                failures.append('增量项数不对：%s' % line[0])
            else:
                print('OK  目录增量连续可用（%s 项）' % parts[2])

        # --- 阶段 6：跨域消息经真实 TCP 投递 ---
        target = launch([binary, 'directory', '0', 'federated'])
        procs.append(target)
        m2 = wait_line(target, r'DIRECTORY \w+ 127\.0\.0\.1:(\d+)')
        if not m2:
            failures.append('目标域服务没有就绪')
        else:
            target_port = int(m2.group(1))
            rc, out = run([binary, 'forward', str(target_port), 'prod-a', 'tenant-1', 'orders', 'order-1',
                           'cross-domain-payload'])
            if rc != 0 or 'DELIVERED' not in out:
                failures.append('跨域转发失败 rc=%s out=%s' % (rc, out.strip()))
            else:
                print('OK  跨域消息经真实 TCP 投递成功')

        # --- 阶段 7：受限委托网关 ---
        rc, out = run([binary, 'gateway', '0', '5000', 'op-1', 'prod-a', 'tenant-1', 'orders', 'order-1'])
        if 'GATEWAY forwarded:' not in out:
            failures.append('网关转发失败：%s' % out.strip())
        else:
            print('OK  受限委托令牌经网关转发成功')
        # 跳数超限：必须拒绝
        rc, out = run([binary, 'gateway', '4', '5000', 'op-2', 'prod-a', 'tenant-1', 'orders', 'order-1'])
        if 'GATEWAY rejected:' not in out:
            failures.append('超过跳数上限未被拒绝：%s' % out.strip())
        else:
            print('OK  超过跳数上限被明确拒绝')

        # --- 阶段 8：按域迁移 ---
        rc, out = run([binary, 'migrate', 'd1', 'd2', '0', '31', '1', '2'])
        stages = [x for x in out.splitlines() if x.startswith('MIGRATE')]
        if rc != 0 or len(stages) < 5:
            failures.append('按域迁移阶段不全：%s' % out.strip())
        else:
            joined = ' | '.join(stages)
            for expected in ('冻结', '交接点', '切换', '完成'):
                if expected not in joined:
                    failures.append('按域迁移缺少阶段 %s：%s' % (expected, joined))
                    break
            else:
                switch = [x for x in stages if '切换' in x]
                if not switch or '代数=2' not in switch[0]:
                    failures.append('切换后代数没有推进：%s' % switch[0])
                else:
                    print('OK  按域迁移走完全部阶段且切换后代数推进')

        # --- 阶段 8b：经真实 TCP 的按域迁移（目录推进代数并标记 Moved） ---
        rc, out = run([binary, 'migrate-tcp', str(dir_port), 'd1', 'd4', '0', '31', '2'])
        if rc != 0 or 'MIGRATED d4 e2' not in out:
            failures.append('真实 TCP 按域迁移失败 rc=%s out=%s' % (rc, out.strip()))
        else:
            # 旧域 d1 的迁出范围内解析应返回 MOVED（重复解析直到命中一个 [0,31] 分区）
            moved_seen = False
            for i in range(20):
                rc2, out2 = run([binary, 'resolve', str(dir_port), 'prod-a', 'tenant-1', 'orders', 'k-%d' % i, '0'])
                if 'MOVED d4 2' in out2:
                    moved_seen = True
                    break
            if not moved_seen:
                failures.append('迁出范围内未观测到 MOVED d4 2')
            else:
                print('OK  经真实 TCP 的按域迁移已落地（目录返回 MOVED d4 2）')

        # --- 阶段 9：规模化本地测量 ---
        rc, out = run([binary, 'scale', '100', '1024'])
        line = [x for x in out.splitlines() if x.startswith('SCALE')]
        if not line:
            failures.append('规模测量没有输出：%s' % out.strip())
        else:
            parts = line[0].split()
            m3 = re.search(r'routed=(\d+)', line[0])
            m4 = re.search(r'queries=(\d+)', line[0])
            if not m3 or not m4 or m3.group(1) != m4.group(1):
                failures.append('规模测量路由数与查询数不一致：%s' % line[0])
            else:
                print('OK  规模化本地测量完成：%s' % line[0])
                print('    （注：这是**本地目录**的测量口径，不是 S2 的 10,000 运行时规模验收）')

        # --- 阶段 10：同一应用二进制按配置启动三种拓扑 ---
        import tempfile
        TOPOLOGIES = {
            'managed': '\n'.join([
                'schema = 1',
                '[topology]',
                'mode = "managed"',
                'region = "cn-east"',
                'discovery = ["dns-srv"]',
                'directory = "memory"',
                '[transport]',
                'links = ["tcp"]',
                'listen = "127.0.0.1:0"',
                '[entity]',
                'consistency = "single-writer"',
                'ownership = "directory-lease"',
                '[limits]',
                'max_actors = 64',
            ]),
            'mesh': '\n'.join([
                'schema = 1',
                '[topology]',
                'mode = "mesh"',
                'discovery = ["signed-seeds", "kad"]',
                'seeds = ["127.0.0.1:9001"]',
                'directory = "memory"',
                '[transport]',
                'links = ["tcp"]',
                'listen = "127.0.0.1:0"',
                '[entity]',
                'consistency = "crdt"',
                'ownership = "none"',
                'replicas = 3',
                '[limits]',
                'max_actors = 64',
            ]),
            'federated': '\n'.join([
                'schema = 1',
                '[topology]',
                'mode = "federated"',
                'region = "cn-east"',
                'domain = "cell-017"',
                'discovery = ["signed-seeds"]',
                'seeds = ["127.0.0.1:9001"]',
                'directory = "memory"',
                '[transport]',
                'links = ["tcp"]',
                'listen = "127.0.0.1:0"',
                '[entity]',
                'consistency = "crdt"',
                'ownership = "none"',
                'replicas = 3',
                '[limits]',
                'max_actors = 64',
            ]),
        }
        with tempfile.TemporaryDirectory() as tmp:
            for mode_name, doc in TOPOLOGIES.items():
                cfg = os.path.join(tmp, mode_name + '.toml')
                with open(cfg, 'w', encoding='utf-8') as f:
                    f.write(doc + '\n')
                proc = launch([binary, 'topology', cfg])
                procs.append(proc)
                m = wait_line(proc, r'TOPOLOGY (\w+) listen=127\.0\.0\.1:(\d+) directory=(\w+)')
                if not m:
                    failures.append('%s 拓扑启动失败' % mode_name)
                    continue
                if m.group(1) != mode_name or int(m.group(2)) <= 0 or m.group(3) != 'memory':
                    failures.append('%s 拓扑输出异常：%s' % (mode_name, m.group(0)))
                    continue
                proc.kill()
                proc.wait(timeout=10)
                procs.remove(proc)
                print('OK  同一二进制按配置启动拓扑 %s（端口 %s）' % (mode_name, m.group(2)))
            # 未安装的目录适配器：装配前明确失败
            bad_cfg = os.path.join(tmp, 'bad.toml')
            with open(bad_cfg, 'w', encoding='utf-8') as f:
                f.write(TOPOLOGIES['managed'].replace('directory = "memory"', 'directory = "etcd"') + '\n')
            rc, out = run([binary, 'topology', bad_cfg])
            if rc == 0 or 'topology.directory' not in out:
                failures.append('未安装目录适配器未被装配前拒绝：rc=%s out=%s' % (rc, out.strip()))
            else:
                print('OK  未安装目录适配器在装配前明确失败')

    finally:
        for p in procs:
            try:
                p.kill()
                p.wait(timeout=10)
            except Exception:
                pass

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('\nPASS: W12 联邦路由端到端全部通过')
    return 0


if __name__ == '__main__':
    sys.exit(main())
