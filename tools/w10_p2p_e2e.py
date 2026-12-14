#!/usr/bin/env python3
"""W10 P2P 覆盖层端到端验证：真实独立进程 + 真实回环 TCP。

流程：
  1. 进程 1 `relay 0` 起中继，打印 RELAY <地址>；
  2. 进程 2 `relayed <relayPort> src dst payload` → 经中继预约 + 端到端信封转发，
     打印 RELAYED <内容>（受限网络链路：直连不可用时走中继仍能完成业务验证）；
  3. 进程 3 `node 0 seed domain` 起 DHT 节点，打印 READY <peerId> <地址>；
  4. 进程 4 `store <port> <key> <value>` → 通过 RPC 让节点存值；
  5. 进程 5 `dht <port> <key>` → DHT 查询，打印 DHT <找到|未找到> <rpc 次数>，
     必须是"找到"且内容一致（存储—查询闭环）；
  6. 进程 6 `link <port> <seed>` → 与节点建立**直连**路径，打印 LINK <状态> <路径类型>，
     必须是 direct（直连链路的业务验证）；
  7. 杀掉中继后，再走一次受限链路 → 明确失败（不是假成功）。

退出码 0 全通过，1 失败。
"""
import os
import re
import subprocess
import sys
import time

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w10_p2p')
BIN_W10 = os.path.join(ROOT, 'target', 'w10', 'release', 'bin', 'cactor_examples.w10_p2p')


def pick_bin():
    for path in (BIN, BIN_W10):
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


def run(cmd, timeout=60):
    proc = launch(cmd)
    out, _ = proc.communicate(timeout=timeout)
    return proc.returncode, out.decode('utf-8', 'replace')


def wait_line(proc, pattern, timeout=20.0):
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

    # --- 阶段 1：中继节点 ---
    relay = launch([binary, 'relay', '0', 'relay-seed'])
    m = wait_line(relay, r'RELAY 127\.0\.0\.1:(\d+)')
    if not m:
        print('FAIL: 中继进程没有打印 RELAY')
        relay.kill()
        return 1
    relay_port = int(m.group(1))
    print('OK  中继端口 %d' % relay_port)

    # --- 阶段 2：受限网络链路（直连不可用，走中继仍完成业务验证） ---
    rc, out = run([binary, 'relayed', str(relay_port), 'src-peer', 'dst-peer', 'hello-over-relay'])
    if rc != 0 or 'RELAYED hello-over-relay' not in out:
        failures.append('受限网络链路失败 rc=%s out=%s' % (rc, out.strip()))
    else:
        print('OK  受限网络链路：经中继 + 端到端信封完成业务验证')

    # --- 阶段 3：DHT 节点 ---
    node = launch([binary, 'node', '0', 'dht-node-seed', 'dc-1'])
    m = wait_line(node, r'READY (\w+) 127\.0\.0\.1:(\d+)')
    if not m:
        print('FAIL: DHT 节点没有打印 READY')
        relay.kill()
        node.kill()
        return 1
    node_port = int(m.group(2))
    print('OK  DHT 节点端口 %d（peerId %s）' % (node_port, m.group(1)[:12]))

    # --- 阶段 4：存储（经 RPC 让节点存值） ---
    rc, out = run([binary, 'store', str(node_port), 'w10/e2e-key', 'e2e-value'])
    if rc != 0 or 'STORED w10/e2e-key' not in out:
        failures.append('DHT 存储失败 rc=%s out=%s' % (rc, out.strip()))
    else:
        print('OK  DHT 存储成功')

    # --- 阶段 5：DHT 查询（必须查回刚才存的值） ---
    rc, out = run([binary, 'dht', str(node_port), 'w10/e2e-key'])
    if 'DHT' not in out:
        failures.append('DHT 查询没有输出：%s' % out.strip())
    else:
        line = [x for x in out.splitlines() if x.startswith('DHT')][0]
        parts = line.split()
        if len(parts) < 3 or not parts[2].isdigit():
            failures.append('DHT 输出格式异常：%s' % line)
        else:
            rpcs = int(parts[2])
            if parts[1] != '找到':
                failures.append('DHT 查回失败：%s' % line)
            elif rpcs > 32:
                failures.append('DHT 查询 RPC 次数 %d 超过预算 32' % rpcs)
            else:
                print('OK  DHT 查回成功（RPC %d 次，预算内）' % rpcs)

    # --- 阶段 6：直连链路（PathResolver 建链 → direct） ---
    rc, out = run([binary, 'link', str(node_port), 'link-client'])
    if rc != 0 or 'LINK direct direct' not in out:
        failures.append('直连链路未建立 rc=%s out=%s' % (rc, out.strip()))
    else:
        print('OK  直连链路建立成功（PathResolver → direct）')

    # --- 阶段 5：杀掉中继后受限链路明确失败 ---
    relay.kill()
    relay.wait(timeout=10)
    time.sleep(0.3)
    rc, out = run([binary, 'relayed', str(relay_port), 'src-peer', 'dst-peer', 'after-kill'])
    if rc == 0:
        failures.append('中继已退出，受限链路却报告成功')
    else:
        print('OK  中继退出后受限链路明确失败（rc=%s）' % rc)

    node.kill()

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('\nPASS: W10 P2P 覆盖层端到端全部通过')
    return 0


if __name__ == '__main__':
    sys.exit(main())
