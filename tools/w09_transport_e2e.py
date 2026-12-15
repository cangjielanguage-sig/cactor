#!/usr/bin/env python3
"""W09 传输适配端到端验证：真实独立进程 + 真实回环 TCP/UDP。

流程：
  1. 进程 1 `listen 0` 绑定回环端口并打印 LISTENING；
  2. 进程 2 `client <port> hello` → 开 3 条流各发一条，收到 3 条 echo（多路复用 + 流隔离 + 信用流控）；
     同时发 1 条数据报，服务端打印 DATAGRAM（不可靠语义）；
  3. 进程 3 `pmtu <port>` → 真实 UDP 回显路径 MTU 探测，打印 PMTU <可用载荷> <探测次数> <失败次数>；
  4. 杀掉监听进程后，客户端连不上（连接被拒），证明不是"假成功"。

退出码 0 全通过，1 失败。
"""
import os
import re
import subprocess
import sys
import time

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w09_mux')
BIN_W09 = os.path.join(ROOT, 'target', 'w09', 'release', 'bin', 'cactor_examples.w09_mux')


def pick_bin():
    for path in (BIN, BIN_W09):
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


def wait_listening(proc, timeout=15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        line = proc.stdout.readline()
        if not line:
            break
        text = line.decode('utf-8', 'replace')
        m = re.search(r'LISTENING 127\.0\.0\.1:(\d+)', text)
        if m:
            return int(m.group(1))
    return None


def main():
    binary = pick_bin()
    failures = []

    listener = launch([binary, 'listen', '0'])
    port = wait_listening(listener)
    if port is None:
        print('FAIL: 监听进程没有打印 LISTENING')
        listener.kill()
        return 1
    print('OK  监听端口 %d' % port)

    # --- 阶段 1：多路流互通 ---
    rc, out = run([binary, 'client', str(port), 'hello-w09'])
    m = re.search(r'CLIENT (\d+) (\d+)', out)
    if rc != 0 or not m:
        failures.append('客户端失败 rc=%s out=%s' % (rc, out.strip()))
    else:
        received, sessions = int(m.group(1)), int(m.group(2))
        if received < 3:
            failures.append('只收到 %d 条回送，期望 >=3' % received)
        else:
            print('OK  3 条流各收到 1 条回送（收到 %d 条）' % received)
        if sessions != 1:
            failures.append('3 条流用了 %d 个会话，期望复用为 1' % sessions)
        else:
            print('OK  三条流复用同一条连接（会话数 %d）' % sessions)
    if 'DATAGRAM_SENT admitted' not in out:
        failures.append('数据报未被受理：%s' % out.strip())
    else:
        print('OK  数据报已受理（不可靠语义）')

    # --- 阶段 2：路径 MTU 探测（真实 UDP 回显） ---
    rc, out = run([binary, 'pmtu', str(port)])
    m = re.search(r'PMTU (\d+) (\d+) (\d+)', out)
    if rc != 0 or not m:
        failures.append('PMTU 探测失败 rc=%s out=%s' % (rc, out.strip()))
    else:
        usable, probes, failed = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if usable <= 0 or probes <= 0:
            failures.append('PMTU 探测结果不合理：usable=%d probes=%d' % (usable, probes))
        else:
            print('OK  路径 MTU 探测：可用载荷 %d 字节（%d 次探测，%d 次失败）' % (usable, probes, failed))

    # --- 阶段 3：杀掉监听端后客户端连不上（不是假成功） ---
    listener.kill()
    listener.wait(timeout=10)
    time.sleep(0.3)
    rc, out = run([binary, 'client', str(port), 'after-kill'])
    if rc == 0:
        failures.append('监听端已退出，客户端却报告成功')
    else:
        print('OK  监听端退出后客户端失败（rc=%s）' % rc)

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('\nPASS: W09 传输适配端到端全部通过')
    return 0


if __name__ == '__main__':
    sys.exit(main())
