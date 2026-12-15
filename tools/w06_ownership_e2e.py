#!/usr/bin/env python3
"""W06 独立进程所有权目录端到端验证。

启动真实二进制 cactor_examples.ownership_directory（stdout 打印 LISTENING <port>），
用标准库 socket 走线协议验证：
  - A acquire = 1；B 竞争 HELD（None）；VAL(A) = VALID；REL 后 VAL = INVALID；B acquire = 2
  - 错误共享密钥被拒（ERR）
  - 跨进程重启（同一 stateDir、新端口）后 epoch 继续递增，且旧 grant 不再有效
端口全部用 0，临时目录隔离，结束时 kill 进程并清理。

前置：仓库根目录执行 `source tools/env.sh && cjpm build`（二进制在 target/release/bin/）。
运行时需继承 env.sh 设置的 DYLD/LD 库路径；本脚本不自行修改环境。
退出码：0 全部通过；1 任一断言失败 / 二进制缺失。
"""
import os
import re
import select
import shutil
import socket
import subprocess
import sys
import tempfile
import time

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.ownership_directory')


def hexs(s):
    return s.encode('utf-8').hex()


def runtime_lib_dirs():
    """仓颉运行时与 OpenSSL 的库目录。

    为什么不在本进程直接设置 DYLD_LIBRARY_PATH：macOS 的沙箱/内核会在 fork/exec 时从子进程环境
    里剥掉 DYLD_* 变量，python 子进程拿不到。做法是让一个 bash 子进程自己 export（实测可行），
    这里只负责算出目录。环境里显式给了 CACTOR_RUNTIME_LIB_DIRS 时优先用它。
    """
    explicit = os.environ.get('CACTOR_RUNTIME_LIB_DIRS')
    if explicit:
        return explicit
    dirs = []
    home = os.environ.get('CANGJIE_HOME', '')
    candidates = [home] if home else []
    candidates += [os.path.expanduser('~/cangjie'),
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
    """经 bash 子进程启动：由子进程自己 export 动态库路径后再 exec（见 runtime_lib_dirs）。"""
    libdirs = runtime_lib_dirs()
    script = ('export DYLD_LIBRARY_PATH="{d}"; export DYLD_FALLBACK_LIBRARY_PATH="{d}"; '
              'export LD_LIBRARY_PATH="{d}"; exec "$@"').format(d=libdirs)
    return subprocess.Popen(['/bin/bash', '-c', script, '_'] + cmd, **kwargs)


def request(port, line, timeout=3.0):
    with socket.create_connection(('127.0.0.1', port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall((line + '\n').encode('utf-8'))
        data = b''
        while not data.endswith(b'\n'):
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
        return data.decode('utf-8').strip()


def wait_listening(proc, timeout=15.0):
    """读 stderr 直到 `LISTENING <port>`；进程提前退出或超时返回 None。

    二进制把启动行写到 stderr（stdout 重定向到管道时会缓冲到退出，读不到）。
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            return None
        remaining = max(0.0, deadline - time.time())
        ready, _, _ = select.select([proc.stderr], [], [], min(remaining, 1.0))
        if not ready:
            continue
        line = proc.stderr.readline()
        if not line:
            return None
        m = re.match(r'LISTENING\s+(\d+)', line.strip())
        if m:
            return int(m.group(1))
    return None


def start(state_dir, token):
    proc = launch(
        [BIN, '127.0.0.1', '0', state_dir, token],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, bufsize=1,
        env=os.environ.copy())
    port = wait_listening(proc)
    if port is None:
        err = ''
        try:
            proc.kill()
            err = proc.stderr.read() or ''
        except Exception:
            pass
        raise RuntimeError('目录服务未能启动: %s' % (err or ''))
    return proc, port


def stop(proc):
    if proc is None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=5)
    except Exception:
        try:
            proc.kill()
            proc.wait(timeout=5)
        except Exception:
            pass


class Checker:
    def __init__(self):
        self.failures = 0

    def expect(self, cond, what):
        if cond:
            print('  PASS %s' % what)
        else:
            print('  FAIL %s' % what)
            self.failures += 1


def acq(port, token, resource, holder, ttl_ms=10000):
    return request(port, 'ACQ %s %s %d %s' % (hexs(resource), hexs(holder), ttl_ms, token))


def val(port, token, resource, epoch, holder):
    return request(port, 'VAL %s %d %s %s' % (hexs(resource), epoch, hexs(holder), token))


def rel(port, token, resource, epoch, holder):
    return request(port, 'REL %s %d %s %s' % (hexs(resource), epoch, hexs(holder), token))


def main():
    if not os.path.isfile(BIN):
        print('找不到二进制: %s（先 source tools/env.sh && cjpm build）' % BIN)
        return 1
    tmp = tempfile.mkdtemp(prefix='cactor-w06-e2e-')
    state = os.path.join(tmp, 'state')
    token = 'e2e-token'
    ck = Checker()
    proc1 = None
    proc2 = None
    try:
        print('[1] 单进程线协议')
        proc1, port = start(state, token)
        ck.expect(acq(port, token, 'shard-e2e', 'hostA') == 'OK 1', 'A acquire = OK 1')
        ck.expect(acq(port, token, 'shard-e2e', 'hostB') == 'HELD 1', 'B 竞争 = HELD')
        ck.expect(val(port, token, 'shard-e2e', 1, 'hostA') == 'VALID', 'VAL(A) = VALID')
        ck.expect(rel(port, token, 'shard-e2e', 1, 'hostA') == 'RELEASED', 'REL(A) = RELEASED')
        ck.expect(val(port, token, 'shard-e2e', 1, 'hostA') == 'INVALID', 'REL 后 VAL(A) = INVALID')
        ck.expect(acq(port, token, 'shard-e2e', 'hostB') == 'OK 2', 'B acquire = OK 2')
        ck.expect(rel(port, token, 'shard-e2e', 2, 'hostB') == 'RELEASED', 'REL(B) = RELEASED')

        print('[2] 错误共享密钥')
        bad = request(port, 'ACQ %s %s 10000 wrong-token' % (hexs('shard-e2e'), hexs('hostX')))
        ck.expect(bad.startswith('ERR'), '错误 token 被拒: %s' % bad)
        ck.expect(acq(port, token, 'shard-e2e', 'hostC') == 'OK 3', '密钥正确时继续可授权 = OK 3')
        ck.expect(rel(port, token, 'shard-e2e', 3, 'hostC') == 'RELEASED', 'REL(C) = RELEASED')

        print('[3] 跨进程重启（同一 stateDir、新端口）')
        stop(proc1)
        proc1 = None
        proc2, port2 = start(state, token)
        print('  新进程监听端口 %d' % port2)
        ck.expect(acq(port2, token, 'shard-e2e', 'hostD') == 'OK 4', '重启后 epoch 继续递增 = OK 4')
        ck.expect(val(port2, token, 'shard-e2e', 1, 'hostA') == 'INVALID', '旧 grant(1) 在新进程 INVALID')
        ck.expect(val(port2, token, 'shard-e2e', 4, 'hostD') == 'VALID', '新 grant(4) VALID')
    except Exception as e:
        print('  ERROR %s' % e)
        ck.failures += 1
    finally:
        stop(proc1)
        stop(proc2)
        shutil.rmtree(tmp, ignore_errors=True)

    if ck.failures == 0:
        print('W06 E2E: 全部通过')
        return 0
    print('W06 E2E: %d 项失败' % ck.failures)
    return 1


if __name__ == '__main__':
    sys.exit(main())
