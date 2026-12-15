#!/usr/bin/env python3
"""W08 发现端到端验证：真实独立进程 + 真实 TCP + 真实 HMAC 签名引导文件。

流程：
  1. 进程 1 `listen 0` 绑定回环端口并打印 LISTENING；
  2. 进程 2 `write-bootstrap` 写入一条合法签名记录与一条过期记录；
  3. 进程 3 `probe`（仅文件引导来源）→ Connected，targets 含监听地址，rejected=1（过期记录）；
  4. 进程 4/5 `probe`（静态种子指向已释放端口）→ 连续两次 Isolated，退避时长增长，targets 为空；
  5. 杀掉监听进程后再 `probe` → Isolated（不再可达）。
退出码 0 全通过，1 失败。
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w08_discovery')


def runtime_lib_dirs():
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


def launch(cmd, **kwargs):
    libdirs = runtime_lib_dirs()
    script = ('export DYLD_LIBRARY_PATH="{d}"; export DYLD_FALLBACK_LIBRARY_PATH="{d}"; '
              'export LD_LIBRARY_PATH="{d}"; exec "$@"').format(d=libdirs)
    env = os.environ.copy()
    env['CACTOR_LOG_LEVEL'] = 'off'
    return subprocess.Popen(['/bin/bash', '-c', script, '_'] + cmd, env=env, **kwargs)


def run(cmd, timeout=60):
    p = launch(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    out, err = p.communicate(timeout=timeout)
    return p.returncode, out, err


def wait_listening(proc, timeout=15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        line = proc.stderr.readline()
        if not line:
            if proc.poll() is not None:
                return None
            continue
        m = re.match(r'LISTENING\s+(\d+)', line.strip())
        if m:
            return int(m.group(1))
    return None


def wait_ready(proc, timeout=30.0):
    """等待集群节点进程在 stderr 打印 READY <地址>；返回地址或 None。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        line = proc.stderr.readline()
        if not line:
            if proc.poll() is not None:
                return None
            continue
        m = re.match(r'READY\s+(\S+)', line.strip())
        if m:
            return m.group(1)
    return None


def parse_decisions(out):
    """返回 [(state, fields)]；state 是 DECISION 后的裸 token，其余是 key=value。"""
    res = []
    for line in out.splitlines():
        if not line.startswith('DECISION '):
            continue
        parts = line.split()
        state = parts[1] if len(parts) > 1 else ''
        fields = dict(re.findall(r'(\w+)=(\S*)', line))
        res.append((state, fields, line))
    return res


def main():
    if not os.path.isfile(BIN):
        print('找不到二进制: %s（先 source tools/env.sh && cjpm build）' % BIN)
        return 1
    tmp = tempfile.mkdtemp(prefix='cactor-w08-e2e-')
    boot = os.path.join(tmp, 'bootstrap.txt')
    boot2 = os.path.join(tmp, 'bootstrap-node.txt')
    failures = 0
    listener = None
    try:
        print('[1] 启动监听进程')
        listener = launch([BIN, 'listen', '0'], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        port = wait_listening(listener)
        if port is None:
            print('  FAIL 监听进程未就绪')
            return 1
        addr = '127.0.0.1:%d' % port
        print('  LISTENING %d' % port)

        print('[2] 写签名引导记录（1 条有效 + 1 条过期）')
        rc, out, err = run([BIN, 'write-bootstrap', boot, 'prod', addr, '60000', '1'])
        if rc != 0 or 'WROTE' not in out:
            print('  FAIL 写记录失败 rc=%d %s %s' % (rc, out, err[-500:]))
            return 1
        rc, out, _ = run([BIN, 'write-bootstrap', boot, 'prod', addr, '-5000', '2'])
        if rc != 0:
            print('  FAIL 写过期记录失败')
            return 1
        print('  OK %d 字节' % os.path.getsize(boot))

        print('[3] probe（仅文件引导）→ 应 Connected 且拒绝过期记录')
        rc, out, _ = run([BIN, 'probe', 'prod', boot, '300', '1'])
        dec = parse_decisions(out)
        print('  %s' % (dec[0][2] if dec else '(无 DECISION)'))
        ok = (rc == 0 and dec and dec[0][0] == 'Connected' and addr in dec[0][1].get('targets', '')
              and dec[0][1].get('rejected') == '1')
        if not ok:
            print('  FAIL 文件引导探测结果不符')
            failures += 1
        else:
            print('  PASS 签名引导 → 可达候选')

        print('[4] 无入口：同一进程连续 3 轮 → Isolated 且退避增长')
        rc, out, _ = run([BIN, 'probe', 'prod', boot + '.absent', '150', '3', '127.0.0.1:1'])
        dec = parse_decisions(out)
        for _, _, line in dec:
            print('  %s' % line)
        delays = [int(f['delay']) for _, f, _ in dec]
        ok4 = (rc == 0 and len(dec) == 3 and all(s == 'Isolated' for s, _, _ in dec)
               and all(f.get('targets') == '' for _, f, _ in dec)
               and delays[-1] >= delays[0] and delays[-1] > 0)
        if not ok4:
            print('  FAIL 无入口应为 Isolated、无目标且退避增长')
            failures += 1
        else:
            print('  PASS 停留 Isolated、不自行成域、退避增长')

        print('[5] 关闭监听后 probe → Isolated')
        listener.terminate()
        listener.wait(timeout=5)
        listener = None
        rc, out, _ = run([BIN, 'probe', 'prod', boot, '200', '1'])
        dec = parse_decisions(out)
        print('  %s' % (dec[0][2] if dec else '(无 DECISION)'))
        if not (dec and dec[0][0] == 'Isolated' and dec[0][1].get('targets') == ''):
            print('  FAIL 监听关闭后应 Isolated')
            failures += 1
        else:
            print('  PASS 监听关闭后不可达')

        print('[6] 跨进程成为成员：node 写引导 → join 发现并加入集群')
        node = launch([BIN, 'node', '0', boot2, 'prod'], stdout=subprocess.DEVNULL,
                      stderr=subprocess.PIPE, text=True)
        node_addr = wait_ready(node)
        if node_addr is None:
            print('  FAIL 集群节点未就绪 rc=%s' % node.poll())
            failures += 1
        else:
            print('  READY %s' % node_addr)
            rc, out, err = run([BIN, 'join', '0', boot2, 'prod', '500'], timeout=90)
            outs = [l for l in out.splitlines() if l.startswith(('MEMBER', 'NOT_MEMBER', 'ISOLATED'))]
            for o in outs:
                print('  %s' % o)
            if rc != 0 or not outs or not outs[0].startswith('MEMBER'):
                print('  FAIL 发现后未成为集群成员 rc=%d %s %s' % (rc, out[-800:], err[-800:]))
                failures += 1
            else:
                print('  PASS 跨进程发现后成为集群成员')
        if node is not None and node.poll() is None:
            node.terminate()
            try:
                node.wait(timeout=5)
            except Exception:
                node.kill()
    except Exception as e:
        print('  ERROR %s' % e)
        failures += 1
    finally:
        if listener is not None:
            try:
                listener.terminate()
                listener.wait(timeout=5)
            except Exception:
                try:
                    listener.kill()
                except Exception:
                    pass
        shutil.rmtree(tmp, ignore_errors=True)

    if failures == 0:
        print('W08 E2E: 全部通过')
        return 0
    print('W08 E2E: %d 项失败' % failures)
    return 1


if __name__ == '__main__':
    sys.exit(main())
