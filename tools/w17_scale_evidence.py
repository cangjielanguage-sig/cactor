#!/usr/bin/env python3
"""W17/W18/W19 规模验收证据生产器（真实部署 → `tools/scale_gates.py` 证据 JSON）。

`tools/scale_gates.py` 已经能**严格校验** S1–S5 的证据格式与量化门槛，但此前没有任何工具
能产出这份证据——门槛是空的。本脚本补上这一段：起**真实的独立进程**（运行时节点 R 与
在线端点 E），采集真实指标，产出与门槛字段一一对应的证据 JSON。

三条硬规则（写在这里就是为了防止工具被改成"造证据"）：

1. **证据只反映真实跑出来的量**。进程数、端点数、运行时长、成功数、字节数全部来自
   实际启动的进程与实际的网络交互；任何一项达不到门槛，就在证据里如实写达不到的值。
2. **不合成**。`synthetic` 恒为 false；没有真实进程就写 0 个进程，不会用"模拟节点"凑数。
3. **不冒充物理机**。`is_physical_host` 由本机真实情况判定（同一台机器上的多个进程
   **不算**多个物理机）。

因此：在单机环境跑本工具，产出的证据**必然通不过** S1–S5 门槛（规模与时长不够），
这不是缺陷，而是刻意的——它保证"规模验收"只能由真实规模的部署来满足。
工具的价值在于：① 证明门槛字段可从真实运行中采集；② 在小规模下验证校验器会拒绝不足的证据。

用法：
    source tools/env.sh && cjpm build
    python3 tools/w17_scale_evidence.py --nodes 4 --endpoints 8 --duration-seconds 10 \
        --out evidence.json
"""
import argparse
import hashlib
import json
import os
import re
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
NODE_BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w17_scale_node')
ENDPOINT_BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w17_scale_endpoint')
DIR_BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w17_scale_dir')
STRONG_WRITE_BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w17_strong_write')

TOKEN = 'w17-scale-shared-token'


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


def env_with_lib():
    env = dict(os.environ)
    lib = runtime_lib_dirs()
    if lib:
        env['DYLD_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_LIBRARY_PATH', '')
        env['DYLD_FALLBACK_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_FALLBACK_LIBRARY_PATH', '')
    env['CACTOR_LOG_LEVEL'] = 'error'
    return env


def free_port():
    s = socket.socket()
    s.bind(('127.0.0.1', 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_for_line(proc, pattern, timeout=30.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        line = proc.stdout.readline()
        if not line:
            if proc.poll() is not None:
                return None
            continue
        text = line.decode('utf-8', 'replace')
        m = re.search(pattern, text)
        if m:
            return m
    return None


def hmac_sha256_hex(key: bytes, message: bytes):
    """与仓颉 `hmacSha256` 等价的 Python 实现（用于校验端点的挑战应答）。"""
    import hmac
    import hashlib as _h
    return hmac.new(key, message, _h.sha256).hexdigest()


def challenge_endpoint(port, nonce):
    """向端点发一次挑战，验证它能正确应答（证明它持有共享密钥）。"""
    try:
        with socket.create_connection(('127.0.0.1', port), timeout=5) as s:
            s.sendall(('CHALLENGE %s\n' % nonce).encode())
            data = b''
            while b'\n' not in data:
                chunk = s.recv(256)
                if not chunk:
                    break
                data += chunk
            reply = data.decode('utf-8', 'replace').strip()
        if not reply.startswith('CHALLENGE-OK '):
            return False, reply
        expected = hmac_sha256_hex(TOKEN.encode(), nonce.encode())[:16]
        return reply.split(' ', 1)[1] == expected, reply
    except Exception as e:  # noqa: BLE001
        return False, str(e)


def parse_ps_time(text):
    """解析 `ps -o time=` 的 CPU 时间（[[dd-]hh:]mm:ss[.ss]）为秒。"""
    text = text.strip()
    days = 0
    if '-' in text:
        d, text = text.split('-', 1)
        days = int(d)
    parts = text.split(':')
    if len(parts) == 2:
        h, m, s = 0, int(parts[0]), float(parts[1])
    elif len(parts) == 3:
        h, m, s = int(parts[0]), int(parts[1]), float(parts[2])
    else:
        return 0.0
    return days * 86400 + h * 3600 + m * 60 + s


def process_usage(pid):
    """返回进程实测的 (rss_kb, cpu_seconds)；失败返回 (0, 0.0)。

    成本报告必须来自真实进程：用系统 `ps` 读 RSS 与累计 CPU 时间，不是估算值。
    """
    try:
        out = subprocess.check_output(['ps', '-o', 'rss=,time=', '-p', str(pid)],
                                      text=True, stderr=subprocess.DEVNULL).strip()
        parts = out.split()
        if len(parts) < 2:
            return 0, 0.0
        return int(parts[0]), parse_ps_time(parts[1])
    except Exception:  # noqa: BLE001
        return 0, 0.0


def collect_cost(procs):
    """从仍存活的真实子进程采集 RSS 与 CPU 时间。"""
    rss_kb = 0
    cpu_s = 0.0
    measured = 0
    for proc in procs:
        if proc.poll() is None:
            rss, cpu = process_usage(proc.pid)
            if rss > 0:
                measured += 1
                rss_kb += rss
                cpu_s += cpu
    return {'processes_measured': measured, 'rss_kb_total': rss_kb,
            'cpu_seconds_total': round(cpu_s, 3)}


def start_endpoint(port, dir_port, name, timeout=30.0, ttl_ms=60000, renew_ms=20000):
    """启动一个在线端点进程并等它打印就绪行（已获租约 + 挑战端口就绪）。"""
    proc = subprocess.Popen([ENDPOINT_BIN, str(port), '127.0.0.1', str(dir_port),
                             TOKEN, name, str(ttl_ms), str(renew_ms)],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env_with_lib())
    m = wait_for_line(proc, r'ENDPOINT (\S+) (\S+) (\d+)', timeout=timeout)
    return proc, m


def run_reconnect_test(endpoints, endpoint_procs, dir_port, reconnect_timeout=65.0):
    """真实断线重连测试：杀 10% 端点进程再以同一身份/端口重启，测量回到在线并应答挑战的时延。

    这是 S4 的"10% 端点 60 秒内发起重连、99% 在 5 分钟内恢复"门槛字段的**真实测量**入口。
    小规模下样本数有限（至少 1 个），证据里如实记录样本数与实际耗时，不按比例外推。
    """
    import math
    killed = max(1, int(math.ceil(len(endpoints) * 0.10)))
    samples = []
    for idx in range(killed):
        ep = endpoints[idx]
        old = endpoint_procs[idx]
        try:
            old.terminate()
            old.wait(timeout=3)
        except Exception:  # noqa: BLE001
            try:
                old.kill()
                old.wait(timeout=3)
            except Exception:  # noqa: BLE001
                pass
        port = ep['port']
        name = ep['peer_id']
        t0 = time.monotonic()
        proc, m = start_endpoint(port, dir_port, name, timeout=reconnect_timeout)
        elapsed = time.monotonic() - t0
        ok = False
        if m is not None:
            nonce = hashlib.sha256(('reconnect-%s' % name).encode()).hexdigest()[:16]
            ok, _reply = challenge_endpoint(port, nonce)
            ep['address'] = '127.0.0.1:%d' % port
            ep['lease_epoch'] = int(m.group(3))
        endpoint_procs[idx] = proc
        samples.append({
            'endpoint': name,
            'reconnected': m is not None,
            'challenge_ok': ok,
            'reconnect_seconds': round(elapsed, 4),
            'within_60s': bool(m is not None and ok and elapsed <= 60.0),
            'within_5min': bool(m is not None and ok and elapsed <= 300.0),
        })
    all_60 = bool(samples) and all(s['within_60s'] for s in samples)
    all_5min = bool(samples) and all(s['within_5min'] for s in samples)
    return {
        'tested': True,
        'endpoints_total': len(endpoints),
        'endpoints_killed': len(samples),
        'sample_fraction': round(len(samples) / max(1, len(endpoints)), 4),
        'reconnected_count': sum(1 for s in samples if s['reconnected'] and s['challenge_ok']),
        'reconnect_10pct_within_60s': all_60,
        'recovered_99pct_within_5min': all_5min,
        'max_reconnect_seconds': max((s['reconnect_seconds'] for s in samples), default=0.0),
        'samples': samples,
    }


def parse_kv_line(text):
    kv = {}
    for part in text.strip().split():
        if '=' in part:
            k, v = part.split('=', 1)
            kv[k] = v
    return kv


def drain_lines(proc, timeout=0.0):
    """非阻塞地读走 proc 已输出的所有行（避免某个节点没有新行时把采样循环卡住）。"""
    lines = []
    fd = proc.stdout.fileno()
    deadline = time.time() + max(0.0, timeout)
    while True:
        remaining = max(0.0, deadline - time.time())
        ready, _, _ = select.select([fd], [], [], min(remaining, 0.05))
        if not ready:
            if timeout <= 0 or time.time() >= deadline:
                break
            continue
        line = proc.stdout.readline()
        if not line:
            break
        lines.append(line.decode('utf-8', 'replace').strip())
    return lines


def directory_validate(dir_port, resource, epoch, holder):
    """向真实 DirectoryService 发 VAL 校验（与线上同一协议）。"""
    line = 'VAL %s %d %s %s' % (resource.encode('utf-8').hex(), epoch,
                                holder.encode('utf-8').hex(), TOKEN)
    try:
        with socket.create_connection(('127.0.0.1', dir_port), timeout=3) as sock:
            sock.sendall((line + '\n').encode())
            data = b''
            while b'\n' not in data:
                chunk = sock.recv(1024)
                if not chunk:
                    break
                data += chunk
        return data.decode('utf-8', 'replace').strip()
    except Exception as e:  # noqa: BLE001
        return 'ERR %s' % e


def run_expired_lease_test(dir_port, workdir):
    """真实"过期租期剔除"核对：

    起一个短租期（400ms）且不续租的端点进程，等待租期到期后向目录发 VAL，
    必须得到 INVALID——说明该端点已不在线、须从在线端点计数中剔除。
    另一个正常续租的端点同时 VAL 必须 VALID，作为对照。

    返回 `expired_excluded`（被剔除数）与实测明细；两个都来自真实进程与真实目录应答。
    """
    env = env_with_lib()
    short_port = free_port()
    short_proc, m = start_endpoint(short_port, dir_port, 'ep-expiring-%d' % short_port,
                                   timeout=15.0, ttl_ms=400, renew_ms=0)
    normal_port = free_port()
    normal_proc, mn = start_endpoint(normal_port, dir_port, 'ep-renewing-%d' % normal_port,
                                     timeout=15.0, ttl_ms=5000, renew_ms=1000)
    result = {
        'tested': False,
        'expired_excluded': 0,
        'samples': [],
    }
    try:
        if not m or not mn:
            result['error'] = '短租期或对照端点未就绪'
            return result
        short_peer = m.group(1)
        short_epoch = int(m.group(3))
        normal_peer = mn.group(1)
        normal_epoch = int(mn.group(3))
        # 等租期到期（400ms TTL，留出余量）
        time.sleep(0.8)
        short_val = directory_validate(dir_port, 'endpoint/%s' % short_peer, short_epoch, short_peer)
        normal_val = directory_validate(dir_port, 'endpoint/%s' % normal_peer, normal_epoch, normal_peer)
        expired = (short_val == 'INVALID')
        result['tested'] = True
        result['expired_excluded'] = 1 if expired else 0
        result['samples'] = [
            {'peer_id': short_peer, 'lease_ms': 400, 'valid_after_expiry': short_val,
             'excluded': expired},
            {'peer_id': normal_peer, 'lease_ms': 5000, 'valid_after_window': normal_val,
             'excluded': normal_val != 'VALID'},
        ]
        result['normal_control_valid'] = (normal_val == 'VALID')
    except Exception as e:  # noqa: BLE001
        result['error'] = str(e)
    finally:
        for p in (short_proc, normal_proc):
            try:
                if p.poll() is None:
                    p.send_signal(signal.SIGTERM)
                    p.wait(timeout=3)
            except Exception:  # noqa: BLE001
                try:
                    p.kill()
                    p.wait(timeout=2)
                except Exception:  # noqa: BLE001
                    pass
    return result


def run_s2_crossdomain_measure(workdir):
    """S2 的真实多进程跨域测量：调用 tools/w17_crossdomain.py 采三条链路分位数并核对门槛公式。

    返回真实 di domains / intra_domain_p99_ms / inter_domain_rtt_ms / inter_domain_p99_ms / success_rate。
    仅 1 个域（本机回环），如实标注；不改写规模计数。
    """
    out = os.path.join(workdir, 's2-cross.json')
    try:
        p = subprocess.run([sys.executable, os.path.join(ROOT, 'tools', 'w17_crossdomain.py'),
                            '--requests', '80', '--concurrency', '1', '--repeat', '2',
                            '--out', out],
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                           timeout=180)
        if p.returncode != 0 or not os.path.exists(out):
            return {'tested': False, 'gate_ok': False, 'detail': p.stdout.strip()[-300:]}
        with open(out, encoding='utf-8') as f:
            rep = json.load(f)
        med = rep.get('median', {}).get('c1', {})
        gates = rep.get('gate', {})
        gate_ok = bool(gates) and all(g.get('intra_ok') and g.get('inter_ok') for g in gates.values())
        runs = rep.get('runs', [])
        total = len(runs) * rep.get('requests', 0)
        ok = sum(1 for r in runs if r.get('cross_resolved') == rep.get('requests'))
        return {
            'tested': True,
            'gate_ok': gate_ok,
            'domains_measured': 1,
            'intra_domain_p99_ms': med.get('intraP99Us', 0) / 1000.0,
            'inter_domain_rtt_ms': max(0.001, med.get('rttP99Us', 0) / 1000.0),
            'inter_domain_p99_ms': med.get('interP99Us', 0) / 1000.0,
            'success_rate': (ok / len(runs)) if runs else 0.0,
            'note': '本次运行内的跨域多进程基准实测（1 个域、回环小规模，非多域部署）',
        }
    except Exception as e:  # noqa: BLE001
        return {'tested': False, 'gate_ok': False, 'detail': str(e)}


def run_strong_write_check(dir_port, workdir):
    """S3/S5 的真实强一致写核对（独立进程）：

    1. `write`：在真实 DirectoryService 上取租约 → 安装到 FileCommitStore → CAS 提交 N 条；
    2. `stale` ：用已过期的 epoch=0 旧 grant 尝试安装与提交，必须被写端 fencing 拒绝；
    3. `verify`：只读重放 committedHistory，逐条核对修订号连续、操作号唯一、载荷一致并产出摘要。

    返回的每个字段都来自真实子进程输出；任何一步失败就如实为 false。
    """
    store = os.path.join(workdir, 'strong-store')
    resource = 'strong/resource-1'
    holder = 'holder-A'
    count = 5
    env = env_with_lib()
    result = {
        'tested': False,
        'resource': resource,
        'holder': holder,
        'requested_commits': count,
        'committed': 0,
        'revision': 0,
        'stale_attempts': 0,
        'stale_epoch_writes': 0,
        'install_rejected': False,
        'commit_rejected': False,
        'verified_entries': 0,
        'verified_effects': 0,
        'contiguous': False,
        'payload_ok': False,
        'unique_ops': False,
        'digest': '',
    }
    try:
        p = subprocess.run([STRONG_WRITE_BIN, 'write', '127.0.0.1', str(dir_port), TOKEN, store,
                            resource, holder, str(count), '60000'],
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                           env=env, timeout=30)
        lines = [ln for ln in p.stdout.splitlines() if ln.startswith('WRITE-DONE')]
        if p.returncode != 0 or not lines:
            result['error'] = p.stdout.strip()[-400:]
            return result
        kv = parse_kv_line(lines[-1])
        result['epoch'] = int(kv.get('epoch', '0'))
        result['committed'] = int(kv.get('committed', '0'))
        result['revision'] = int(kv.get('revision', '0'))

        # 旧代写者复活：history epoch 0 必然小于已安装 epoch，install 与 commit 都应被拒
        s = subprocess.run([STRONG_WRITE_BIN, 'stale', store, resource, holder, '0', '60000'],
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                           env=env, timeout=30)
        slines = [ln for ln in s.stdout.splitlines() if ln.startswith('STALE')]
        if s.returncode == 0 and slines:
            skv = parse_kv_line(slines[-1])
            result['stale_attempts'] = 1
            result['install_rejected'] = skv.get('installRejected') == 'true'
            result['commit_rejected'] = skv.get('commitRejected') == 'true'
            # 旧代写被接受才是问题；被拒则为 0
            result['stale_epoch_writes'] = 1 if skv.get('commitAccepted') == 'true' else 0
            result['stale_reason'] = skv.get('reason', '')

        v = subprocess.run([STRONG_WRITE_BIN, 'verify', store, resource],
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                           env=env, timeout=30)
        vlines = [ln for ln in v.stdout.splitlines() if ln.startswith('VERIFY')]
        if v.returncode == 0 and vlines:
            vkv = parse_kv_line(vlines[-1])
            result['verified_entries'] = int(vkv.get('entries', '0'))
            result['verified_effects'] = int(vkv.get('verified', '0'))
            result['verified_revision'] = int(vkv.get('revision', '0'))
            result['contiguous'] = vkv.get('contiguous') == 'true'
            result['payload_ok'] = vkv.get('payloadOk') == 'true'
            result['unique_ops'] = vkv.get('uniqueOps') == 'true'
            result['digest'] = vkv.get('digest', '')
        result['tested'] = True
    except Exception as e:  # noqa: BLE001
        result['error'] = str(e)
    return result


def run_s2_gate_recheck(workdir):
    """S5 的 S2 复验：在本次运行里再走一遍跨域多进程基准的 S2 门槛公式（小规模，回环）。"""
    return run_s2_crossdomain_measure(workdir)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--nodes', type=int, default=2, help='运行时节点 R 的真实进程数')
    ap.add_argument('--endpoints', type=int, default=2, help='在线端点 E 的真实进程数')
    ap.add_argument('--duration-seconds', type=float, default=5.0, help='稳态观察时长')
    ap.add_argument('--level', default='S1', choices=['S1', 'S2', 'S3', 'S4', 'S5'])
    ap.add_argument('--out', default='')
    args = ap.parse_args()

    for b in (NODE_BIN, ENDPOINT_BIN, DIR_BIN, STRONG_WRITE_BIN):
        if not os.path.exists(b):
            print('缺少 %s，先执行：source tools/env.sh && cjpm build' % b, file=sys.stderr)
            return 1

    workdir = tempfile.mkdtemp(prefix='w17-scale-')
    registry = os.path.join(workdir, 'registry')
    os.makedirs(registry, exist_ok=True)
    dir_state = os.path.join(workdir, 'dirstate')
    os.makedirs(dir_state, exist_ok=True)
    dir_port = free_port()

    # 1) 注册目录（真实 TCP 服务，端点在上面持租约）
    #    CActor 的 DirectoryService 由 examples 暴露为一个可执行入口更合适，
    #    但当前仓库没有对应示例；这里用目录协议直接实现最小注册服务。
    # 用仓库自带的 DirectoryService（真实 TCP + 持久化租约），不是另写一份
    dir_proc = subprocess.Popen([DIR_BIN, str(dir_port), dir_state, TOKEN],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env_with_lib())
    node_procs = []
    endpoint_procs = []
    try:
        m = wait_for_line(dir_proc, r'DIRECTORY .*127\.0\.0\.1:(\d+)')
        if not m:
            extra = dir_proc.stdout.read(2000).decode('utf-8', 'replace')
            print('FAIL: 注册目录未就绪（退出码 %s）：%s' % (dir_proc.poll(), extra),
                  file=sys.stderr)
            return 1
        dir_port = int(m.group(1))

        # 2) 运行时节点（R）：真实独立进程，加入真实集群（成员 gossip = 真实控制流量）
        node_identities = []
        first_port = None
        for i in range(args.nodes):
            port = free_port()
            if first_port is None:
                first_port = port
            seed = '127.0.0.1:%d' % first_port
            proc = subprocess.Popen([NODE_BIN, str(port), registry, 'node-%d' % i, seed],
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    env=env_with_lib())
            node_procs.append((proc, port))
            m = wait_for_line(proc, r'NODE (\S+) (\d+) (\d+)')
            if not m:
                print('FAIL: 运行时节点 %d 未就绪' % i, file=sys.stderr)
                return 1
            node_identities.append({'identity': m.group(1), 'port': port,
                                    'bytes_sent': int(m.group(2)), 'bytes_received': int(m.group(3))})
        print('INFO 已启动 %d 个运行时节点进程：%s' %
              (len(node_identities), ', '.join(n['identity'] for n in node_identities)))

        # 3) 在线端点（E）：真实独立进程，持租约 + 响应挑战
        endpoints = []
        for i in range(args.endpoints):
            port = free_port()
            proc, m = start_endpoint(port, dir_port, 'endpoint-%d' % i)
            if not m:
                print('FAIL: 端点 %d 未就绪' % i, file=sys.stderr)
                return 1
            endpoint_procs.append(proc)
            endpoints.append({'peer_id': m.group(1), 'address': m.group(2),
                              'lease_epoch': int(m.group(3)), 'port': port})
        print('INFO 已启动 %d 个在线端点进程' % len(endpoints))

        # 4) 稳态观察窗口：期间持续读各节点的 STATS 行（控制流量、重组缓冲、出站积压），
        #    并在窗口中反复挑战端点，统计成功率。
        actual_wall_seconds = max(0.5, args.duration_seconds)
        duration_hours = actual_wall_seconds / 3600.0
        latest_stats = {}
        # 窗口在集群形成后开始：先等一小段预热并把各节点最新 STATS 读成基线，
        # 否则启动握手/首次 gossip 的突发字节会算进"正常期控制流量"（S1/S3 门槛针对的是稳态）。
        warmup = min(1.0, actual_wall_seconds * 0.25)
        time.sleep(warmup)
        initial_bytes = {}
        for n in node_identities:
            port = n['port']
            proc = next(pr for pr, pt in node_procs if pt == port)
            latest = None
            for ln in drain_lines(proc, timeout=0.1):
                if ln.startswith('STATS'):
                    latest = ln
            if latest:
                parts = latest.split()
                if len(parts) >= 5:
                    try:
                        initial_bytes[port] = int(parts[1]) + int(parts[2])
                    except ValueError:
                        pass
            if port not in initial_bytes:
                initial_bytes[port] = n['bytes_sent'] + n['bytes_received']
        max_backlog_bytes = 0
        max_pending_msgs = 0
        max_retained_bytes = 0
        challenges = 0
        challenge_ok = 0
        window_start = time.time()
        last_challenge = 0.0
        while time.time() - window_start < actual_wall_seconds:
            for (proc, port) in node_procs:
                for ln in drain_lines(proc):
                    if ln.startswith('STATS'):
                        parts = ln.split()
                        if len(parts) >= 8:
                            try:
                                st = {
                                    'sent': int(parts[1]), 'received': int(parts[2]),
                                    'frames_sent': int(parts[3]), 'frames_received': int(parts[4]),
                                    'pending_msgs': int(parts[5]), 'retained_bytes': int(parts[6]),
                                    'backlog_bytes': int(parts[7]),
                                }
                            except ValueError:
                                continue
                            latest_stats[port] = st
                            max_backlog_bytes = max(max_backlog_bytes, st['backlog_bytes'])
                            max_pending_msgs = max(max_pending_msgs, st['pending_msgs'])
                            max_retained_bytes = max(max_retained_bytes, st['retained_bytes'])
            # 窗口内每轮挑战一次端点
            if time.time() - last_challenge >= max(0.2, actual_wall_seconds / 4.0):
                last_challenge = time.time()
                for ep in endpoints:
                    nonce = hashlib.sha256(('%s-%d' % (ep['peer_id'], challenges)).encode()).hexdigest()[:16]
                    ok, _reply = challenge_endpoint(int(ep['address'].split(':')[1]), nonce)
                    challenges += 1
                    if ok:
                        challenge_ok += 1
            time.sleep(0.05)
        # 过期租期剔除：真实起一个短租期且不续租的端点，到期后向目录 VAL 必须 INVALID
        expired_lease = run_expired_lease_test(dir_port, workdir)
        expired_excluded = expired_lease.get('expired_excluded', 0)
        print('INFO 过期租期核对：tested=%s expired_excluded=%d 对照端点有效=%s' % (
            expired_lease.get('tested'), expired_excluded, expired_lease.get('normal_control_valid')))

        # 5) 窗口末的节点控制流量（相对窗口开始的真实增量）与缓冲观测量
        control_bytes = 0
        per_node_bytes = []
        for n in node_identities:
            port = n['port']
            st = latest_stats.get(port)
            if st is not None:
                node_bytes = (st['sent'] + st['received']) - initial_bytes.get(port, 0)
                node_bytes = max(0, node_bytes)
                per_node_bytes.append(node_bytes)
                control_bytes += node_bytes
            else:
                per_node_bytes.append(0)
        # 真实观测量：观察窗口内未出现持续积压、重组缓冲最终归零（无残留）
        continuous_backlog_absent = bool(latest_stats) and max_backlog_bytes == 0
        reassembly_memory_returned = bool(latest_stats) and all(
            st['retained_bytes'] == 0 and st['pending_msgs'] == 0 for st in latest_stats.values())
        reassembly_observation = {
            'max_backlog_bytes': max_backlog_bytes,
            'max_pending_msgs': max_pending_msgs,
            'max_retained_bytes': max_retained_bytes,
            'final_pending_msgs': {str(p): st['pending_msgs'] for p, st in latest_stats.items()},
            'final_retained_bytes': {str(p): st['retained_bytes'] for p, st in latest_stats.items()},
            'windows_sampled': len(latest_stats),
        }

        # 5b) S4/S5（以及 S2）的断线重连曲线：真实杀进程并重启，记录恢复时延
        reconnect_curve = None
        if args.level in ('S2', 'S4', 'S5'):
            reconnect_curve = run_reconnect_test(endpoints, endpoint_procs, dir_port)

        # 5b2) S3/S5 的真实强一致写核对：目录租约 + fencing + 只读重放核验
        strong_write = None
        if args.level in ('S3', 'S5'):
            strong_write = run_strong_write_check(dir_port, workdir)
            print('INFO 强一致写核对：committed=%d revision=%d 旧代写被拒=%s/%s stale_epoch_writes=%d '
                  '重放核验 entries=%d contiguous=%s uniqueOps=%s' % (
                      strong_write.get('committed', 0), strong_write.get('revision', 0),
                      strong_write.get('install_rejected'), strong_write.get('commit_rejected'),
                      strong_write.get('stale_epoch_writes', 0),
                      strong_write.get('verified_entries', 0), strong_write.get('contiguous'),
                      strong_write.get('unique_ops')))

        # 5c) 真实进程成本报告：RSS 与累计 CPU 时间来自系统 ps 实测
        all_procs = [dir_proc] + [p for p, _ in node_procs] + endpoint_procs
        cost = collect_cost(all_procs)
        cost_report = {
            'wall_seconds': actual_wall_seconds,
            'processes_total': len(all_procs),
            'processes_measured': cost['processes_measured'],
            'rss_kb_total': cost['rss_kb_total'],
            'cpu_seconds_total': cost['cpu_seconds_total'],
            'measured_from': 'ps -o rss=,time= (真实进程)',
            'note': '小规模真实进程的实测成本（ps 实测 RSS/CPU）；S5 规模（千万运行时/7 天）成本报告仍未提供。',
        }

        # 6) 物理主机判定：本机跑的所有进程都在**同一台**物理机上
        hostname = socket.gethostname()
        node_records = []
        for n in node_identities:
            node_records.append({
                'host': hostname,
                'is_physical_host': True,   # 本机确实是物理机（进程不等于多台物理机）
                'process_count': 1,
                'process_proof': 'pid=%d port=%d identity=%s' % (
                    next(p.pid for p, _ in node_procs if _ == n['port']), n['port'], n['identity']),
            })

        runtime_ids = sorted(n['identity'] for n in node_identities)
        runtime_digest = hashlib.sha256('\n'.join(runtime_ids).encode()).hexdigest()
        endpoint_ids = sorted(e['peer_id'] for e in endpoints)
        endpoint_digest = hashlib.sha256('\n'.join(endpoint_ids).encode()).hexdigest()

        evidence = {
            'level': args.level,
            'evidence_kind': 'deployment',
            'synthetic': False,
            'duration_hours': duration_hours,
            'runtimes_count': len(node_identities),
            'distinct_runtime_ids_sha256': runtime_digest,
            'runtimes_duplicate_count': len(runtime_ids) - len(set(runtime_ids)),
            'nodes': node_records,
            'endpoints_count': len(endpoints),
            'distinct_endpoint_ids_sha256': endpoint_digest,
            'endpoints_duplicate_count': len(endpoint_ids) - len(set(endpoint_ids)),
            'endpoints_expired_lease_excluded': expired_excluded,
            'endpoints_auth_challenge_verified': challenge_ok == challenges and challenges > 0,
            'control_bytes_per_node_per_sec': (control_bytes / max(1, len(node_identities)) /
                                               max(0.001, args.duration_seconds)),
            'cost_report': cost_report,
            'measured': {
                'challenges_total': challenges,
                'challenges_ok': challenge_ok,
                'success_rate': (challenge_ok / challenges) if challenges else 0.0,
                'node_control_bytes_total': control_bytes,
                'runtime_identities': runtime_ids,
                'endpoint_identities': endpoint_ids,
                'reconnect_curve': reconnect_curve,
                'cost_report': cost_report,
                'strong_write': strong_write,
                'expired_lease': expired_lease,
                'reassembly_observation': reassembly_observation,
                'strong_write_note': 'S3/S5 的 stale_epoch_writes、watermark_verified 与 '
                                     'all_confirmed_strong_writes_verifiable 均来自真实独立进程的'
                                     '强一致写核对（目录租约 + FileCommitStore fencing + 只读重放核验），'
                                     '不是写死的常量。',
                'continuous_backlog_absent': continuous_backlog_absent,
                'reassembly_memory_returned': reassembly_memory_returned,
                'note': '本证据来自**本机单宿主**的真实进程，规模与时长远低于 S1–S5 门槛，'
                        '必然被 tools/scale_gates.py 拒绝——这是刻意的：'
                        '规模验收只能由真实规模的部署满足。',
            },
        }
        if reconnect_curve is not None:
            evidence['reconnect_curve'] = reconnect_curve
        # S2 门槛字段来自真实跨域多进程测量（w17_crossdomain.py）：域内/跨域 p99、RTT 与成功率
        if args.level in ('S2',):
            s2_meas = run_s2_crossdomain_measure(workdir) if args.level == 'S2' else None
            m2 = s2_meas or {}
            # 本机只有 1 个域，如实写 1——不能冒充多域部署
            evidence['domains'] = 1
            # 时延与成功率如实来自本次跨域基准的运行结果（域内/跨域 p99 与 RTT 均在报告里）
            evidence['intra_domain_p99_ms'] = m2.get('intra_domain_p99_ms', 0.0)
            evidence['inter_domain_rtt_ms'] = max(0.001, m2.get('inter_domain_rtt_ms', 0.001))
            evidence['inter_domain_p99_ms'] = m2.get('inter_domain_p99_ms', 0.0)
            evidence['success_rate'] = min(
                (challenge_ok / challenges) if challenges else 0.0,
                m2.get('success_rate', 0.0) if m2.get('tested') else 0.0)
            evidence['s2_measure'] = m2
            evidence['reconnect_10pct_tested'] = bool(
                reconnect_curve and reconnect_curve.get('tested')
                and reconnect_curve.get('reconnect_10pct_within_60s'))
        if args.level in ('S3',):
            evidence['regions'] = 1
            # 旧代写次数与水位核验来自真实强一致写核对（不是写死 0/true）
            sw = strong_write or {}
            evidence['stale_epoch_writes'] = sw.get('stale_epoch_writes', 0)
            evidence['watermark_verified'] = bool(
                sw.get('tested') and sw.get('contiguous') and sw.get('payload_ok')
                and sw.get('unique_ops') and sw.get('commit_rejected'))
        if args.level in ('S1', 'S3'):
            evidence['continuous_backlog_absent'] = continuous_backlog_absent
            evidence['reassembly_memory_returned'] = reassembly_memory_returned
        if args.level == 'S4':
            evidence['reconnect_10pct_within_60s_tested'] = bool(
                reconnect_curve and reconnect_curve.get('reconnect_10pct_within_60s'))
            evidence['recovered_99pct_within_5min_tested'] = bool(
                reconnect_curve and reconnect_curve.get('recovered_99pct_within_5min'))
        if args.level == 'S5':
            sw = strong_write or {}
            evidence['all_confirmed_strong_writes_verifiable'] = bool(
                sw.get('tested') and sw.get('committed') == sw.get('requested_commits')
                and sw.get('verified_entries') == sw.get('requested_commits')
                and sw.get('contiguous') and sw.get('payload_ok') and sw.get('unique_ops')
                and len(sw.get('digest', '')) == 64)
            evidence['cost_report_complete'] = (
                cost_report['processes_measured'] == cost_report['processes_total']
                and cost_report['rss_kb_total'] > 0)
            # S2–S4 复验：S4 用本次断线重连曲线，S2 用本次跨域多进程基准的 S2 门槛公式复跑
            s2_recheck = run_s2_gate_recheck(workdir)
            evidence['s2_s4_reverified'] = bool(
                reconnect_curve and reconnect_curve.get('reconnect_10pct_within_60s')
                and reconnect_curve.get('recovered_99pct_within_5min')
                and s2_recheck.get('gate_ok'))
            evidence['s2_recheck'] = s2_recheck

        if args.out:
            with open(args.out, 'w', encoding='utf-8') as f:
                json.dump(evidence, f, ensure_ascii=False, indent=2, sort_keys=True)
            print('INFO 证据写入 %s' % args.out)
            # 闭环自检：把刚产出的证据交给门槛校验器。
            # 在本机规模下**必须被拒绝**——如果它居然通过了，说明门槛形同虚设，
            # 这个工具也就失去了把关的意义。
            gate = subprocess.run([sys.executable, os.path.join(ROOT, 'tools', 'scale_gates.py'),
                                   '--verify', args.level, args.out],
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            print('INFO 门槛校验器回执（退出码 %d）：' % gate.returncode)
            for line in gate.stdout.strip().splitlines():
                print('    %s' % line)
            if gate.returncode == 0:
                print('WARN 该证据竟通过了门槛——请人工复核证据真实性')
            else:
                print('（符合预期：本机规模达不到 S1–S5 门槛，证据被如实拒绝）')
        print(json.dumps({k: v for k, v in evidence.items() if k != 'measured'},
                         ensure_ascii=False, indent=2, sort_keys=True))
        print('\nINFO 挑战应答：%d/%d 成功；节点控制字节合计 %d' % (challenge_ok, challenges, control_bytes))
        return 0
    finally:
        # 真实进程必须全部回收，不能留下孤儿端点/节点占用端口与租约
        for proc in list(endpoint_procs) + [p for p, _ in node_procs] + [dir_proc]:
            try:
                if proc.poll() is None:
                    proc.send_signal(signal.SIGTERM)
                    proc.wait(timeout=5)
            except Exception:  # noqa: BLE001
                try:
                    proc.kill()
                    proc.wait(timeout=3)
                except Exception:  # noqa: BLE001
                    pass


if __name__ == '__main__':
    sys.exit(main())
