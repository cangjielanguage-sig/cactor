/*
 * 对照基准（parity）：与 CActor / Akka / protoactor-go 完全一致的场景与口径。
 *
 * 场景、消息数、计时方式必须与
 *   modules/examples/src/real_benchmark/main.cj
 *   bench/akka/AkkaBench.java
 *   bench/protoactor/main.go
 * 保持一致；修改任一处的场景时请同步修改其它各处。
 *
 *   [1] 单 Actor 吞吐：1 个发送方 tell 100 万条
 *   [2] 扇出吞吐：8 发送方 × 100 Actor，共 200 万条
 *   [3] ping-pong 往返延迟：2 万次，丢弃前 10%
 *   [4] Ask 往返延迟：2 万次，丢弃前 10%
 *
 * 输出格式与其它框架逐字一致（便于 tools/w17_compare.py 统一解析）。
 *
 * 用法：
 *   cargo run --release --bin parity_benchmark -- actix [轮数]
 *   cargo run --release --bin parity_benchmark -- tokio [轮数]
 */
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------- 公共工具

/// 测量本进程单调时钟的分辨率（相邻两次 Instant::now 的最小非零差）。
/// 跨框架对照必须知道每个框架的计时精度：仓颉 MonoTime 在部分平台只有微秒粒度，
/// 而 Rust/Go/JVM 是纳秒级。不声明就会把"计时精度差异"误读成"框架性能差异"。
fn clock_granularity_ns() -> u64 {
    let mut smallest: u64 = 0;
    let mut prev = Instant::now();
    for _ in 0..2000 {
        let t = Instant::now();
        let d = t.duration_since(prev).as_nanos() as u64;
        if d > 0 && (smallest == 0 || d < smallest) {
            smallest = d;
        }
        prev = t;
    }
    smallest
}

fn per_second(n: u64, d: Duration) -> u64 {
    if d.is_zero() {
        0
    } else {
        n * 1_000_000_000 / d.as_nanos() as u64
    }
}

/// 与 CActor/Akka/protoactor 的 report() 同口径：排序后按 (size-1)*p 取下标。
fn report(title: &str, samples: &mut Vec<i64>) {
    if samples.is_empty() {
        println!("  {}: n=0", title);
        return;
    }
    samples.sort_unstable();
    let avg = samples.iter().sum::<i64>() as f64 / samples.len() as f64 / 1000.0;
    let pct = |p: f64| -> f64 {
        let idx = ((samples.len() - 1) as f64 * p) as usize;
        samples[idx] as f64 / 1000.0
    };
    println!(
        "  {}: n={} 平均={:.3}µs P50={:.3}µs P99={:.3}µs P99.9={:.3}µs 最大={:.3}µs",
        title,
        samples.len(),
        avg,
        pct(0.5),
        pct(0.99),
        pct(0.999),
        *samples.last().unwrap() as f64 / 1000.0
    );
}

/// 轮次参数：与其它框架一致（1 发送方 / 8 发送方 × 100 Actor / 2 万次往返）。
const SINGLE_N: u64 = 1_000_000;
const FANOUT_SENDERS: usize = 8;
const FANOUT_ACTORS: usize = 100;
const FANOUT_PER_SENDER: u64 = 250_000;
const ROUNDS: u64 = 20_000;

// ---------------------------------------------------------------- Actix

mod actix_impl {
    use super::*;
    use actix::prelude::*;

    /// 计数 Actor：对应 CActor 的 CountActor / Akka 的 CountActor / protoactor 的计数 Actor。
    /// Actix 的 Message 必须派生，故用 Str 包装字符串载荷。
    /// 零大小载荷：与其它框架"复用同一个消息对象"的口径一致（见函数注释）。
    #[derive(Message)]
    #[rtype(result = "()")]
    struct Str;

    #[derive(Message)]
    #[rtype(result = "()")]
    struct Ask;

    #[derive(Message)]
    #[rtype(result = "()")]
    struct Ping {
        id: i64,
        reply: Addr<PingActor>,
    }

    #[derive(Message)]
    #[rtype(result = "()")]
    struct Pong {
        id: i64,
    }

    struct Counter {
        counter: Arc<AtomicU64>,
    }

    impl Actor for Counter {
        type Context = Context<Self>;
        fn started(&mut self, _: &mut Self::Context) {}
    }

    impl Handler<Str> for Counter {
        type Result = ();
        fn handle(&mut self, _: Str, _: &mut Self::Context) {
            self.counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct PingActor {
        done: Arc<AtomicI64>,
    }
    impl Actor for PingActor {
        type Context = Context<Self>;
    }
    impl Handler<Pong> for PingActor {
        type Result = ();
        fn handle(&mut self, p: Pong, _: &mut Self::Context) {
            self.done.store(p.id, Ordering::Relaxed);
        }
    }

    struct PongActor;
    impl Actor for PongActor {
        type Context = Context<Self>;
    }
    impl Handler<Ping> for PongActor {
        type Result = ();
        fn handle(&mut self, p: Ping, _: &mut Self::Context) {
            // 与 Akka 的 pong.tell(new Pong(id), ping) 等价：显式带回复地址
            p.reply.do_send(Pong { id: p.id });
        }
    }

    struct Echo;
    impl Actor for Echo {
        type Context = Context<Self>;
    }
    impl Handler<Ask> for Echo {
        type Result = ();
        fn handle(&mut self, _: Ask, _: &mut Self::Context) {}
    }

    fn single(arb: &ArbiterHandle) {
        let counter = Arc::new(AtomicU64::new(0));
        let c2 = counter.clone();
        let addr = Counter::start_in_arbiter(arb, move |_| Counter { counter: c2 });
        let start = Instant::now();
        for _ in 0..SINGLE_N {
            addr.do_send(Str);
        }
        let sent = start.elapsed();
        while counter.load(Ordering::Relaxed) < SINGLE_N {
            std::thread::yield_now();
        }
        let total = start.elapsed();
        println!(
            "[1] 单 Actor 吞吐：{} 条，发送耗时 {}ms，处理完成 {}ms → {} msg/s",
            SINGLE_N,
            sent.as_millis(),
            total.as_millis(),
            per_second(SINGLE_N, total)
        );
    }

    fn fanout(arbs: &[ArbiterHandle], senders: usize) {
        let total_msgs = (senders * FANOUT_PER_SENDER as usize) as u64;
        let counters: Vec<Arc<AtomicU64>> = (0..FANOUT_ACTORS)
            .map(|_| Arc::new(AtomicU64::new(0)))
            .collect();
        // Actor 轮流放到 arbiter 线程上：与其它框架"共享调度器线程池"的口径一致，
        // 而不是给每个 Actor 一个线程（那会让 Actix 独占线程数、失去可比性）。
        let mut addrs: Vec<Addr<Counter>> = Vec::with_capacity(FANOUT_ACTORS);
        for (i, c) in counters.iter().enumerate() {
            let cc = c.clone();
            addrs.push(Counter::start_in_arbiter(&arbs[i % arbs.len()], move |_| Counter {
                counter: cc,
            }));
        }
        let start = Instant::now();
        std::thread::scope(|scope| {
            for sender in 0..senders {
                let addrs = &addrs;
                scope.spawn(move || {
                    for i in 0..FANOUT_PER_SENDER {
                        addrs[(sender + i as usize) % FANOUT_ACTORS].do_send(Str);
                    }
                });
            }
        });
        let mut sum = 0u64;
        loop {
            sum = counters.iter().map(|c| c.load(Ordering::Relaxed)).sum();
            if sum >= total_msgs {
                break;
            }
            std::thread::yield_now();
        }
        let elapsed = start.elapsed();
        println!(
            "[2] 扇出吞吐：{} 发送方 × {} Actor，共 {} 条，{}ms → {} msg/s",
            senders,
            FANOUT_ACTORS,
            total_msgs,
            elapsed.as_millis(),
            per_second(total_msgs, elapsed)
        );
    }

    fn ping_pong(arbs: &[ArbiterHandle]) {
        let done = Arc::new(AtomicI64::new(-1));
        let d2 = done.clone();
        let ping = PingActor::start_in_arbiter(&arbs[0], move |_| PingActor { done: d2 });
        let pong = PongActor::start_in_arbiter(&arbs[1 % arbs.len()], |_| PongActor);
        let mut samples = Vec::with_capacity(ROUNDS as usize);
        for i in 0..ROUNDS {
            let t0 = Instant::now();
            pong.do_send(Ping { id: i as i64, reply: ping.clone() });
            while done.load(Ordering::Relaxed) != i as i64 {
                std::hint::spin_loop();
            }
            if i >= ROUNDS / 10 {
                samples.push(t0.elapsed().as_nanos() as i64);
            }
        }
        report("[3] ping-pong 往返延迟", &mut samples);
    }

    async fn ask(arb: &ArbiterHandle) {
        let echo = Echo::start_in_arbiter(arb, |_| Echo);
        let mut samples = Vec::with_capacity(ROUNDS as usize);
        for i in 0..ROUNDS {
            let t0 = Instant::now();
            let _ = echo.send(Ask).await;
            if i >= ROUNDS / 10 {
                samples.push(t0.elapsed().as_nanos() as i64);
            }
        }
        report("[4] Ask 往返延迟", &mut samples);
    }

    pub async fn run(rounds: usize, senders: usize) {
        println!("=== Actix 0.13 对照基准 ===");
        println!("[0] 时钟分辨率：{}ns（相邻两次 Instant::now() 的最小非零差）", clock_granularity_ns());
        // 调度器线程数取逻辑核数，与 Akka 默认 dispatcher、protoactor 的 GOMAXPROCS 同口径。
        let n_arbs = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        for _ in 0..rounds {
            // Arbiter 必须被持有：drop 会停掉对应线程。
            let arbiters: Vec<Arbiter> = (0..n_arbs).map(|_| Arbiter::new()).collect();
            let handles: Vec<ArbiterHandle> = arbiters.iter().map(|a| a.handle()).collect();
            single(&handles[0]);
            fanout(&handles, senders);
            ping_pong(&handles);
            ask(&handles[0]).await;
        }
    }
}

// ---------------------------------------------------------------- Tokio

mod tokio_impl {
    use super::*;
    use tokio::sync::{mpsc, oneshot};

    /// 纯 Tokio channel 的 Actor 模拟：消息类型与其它框架一致（单字符串载荷）。
    async fn single() {
        let (tx, mut rx) = mpsc::unbounded_channel::<()>();
        let counter = Arc::new(AtomicU64::new(0));
        let c = counter.clone();
        let handle = tokio::spawn(async move {
            while let Some(_m) = rx.recv().await {
                c.fetch_add(1, Ordering::Relaxed);
            }
        });
        let start = Instant::now();
        for _ in 0..SINGLE_N {
            let _ = tx.send(());
        }
        let sent = start.elapsed();
        while counter.load(Ordering::Relaxed) < SINGLE_N {
            tokio::task::yield_now().await;
        }
        let total = start.elapsed();
        handle.abort();
        println!(
            "[1] 单 Actor 吞吐：{} 条，发送耗时 {}ms，处理完成 {}ms → {} msg/s",
            SINGLE_N,
            sent.as_millis(),
            total.as_millis(),
            per_second(SINGLE_N, total)
        );
    }

    async fn fanout(n_senders: usize) {
        // 参数名避开下方同名的 channel 数组（senders），否则会被遮蔽
        let total_msgs = (n_senders * FANOUT_PER_SENDER as usize) as u64;
        let mut senders = Vec::with_capacity(FANOUT_ACTORS);
        let mut counters = Vec::with_capacity(FANOUT_ACTORS);
        for _ in 0..FANOUT_ACTORS {
            let (tx, mut rx) = mpsc::unbounded_channel::<()>();
            let counter = Arc::new(AtomicU64::new(0));
            let c = counter.clone();
            tokio::spawn(async move {
                while let Some(_m) = rx.recv().await {
                    c.fetch_add(1, Ordering::Relaxed);
                }
            });
            senders.push(tx);
            counters.push(counter);
        }
        let start = Instant::now();
        let mut handles = Vec::with_capacity(n_senders);
        for s in 0..n_senders {
            let senders = senders.clone();
            handles.push(tokio::spawn(async move {
                for i in 0..FANOUT_PER_SENDER {
                    let idx = (s + i as usize) % FANOUT_ACTORS;
                    let _ = senders[idx].send(());
                }
            }));
        }
        for h in handles {
            let _ = h.await;
        }
        let mut sum = 0u64;
        loop {
            sum = counters.iter().map(|c| c.load(Ordering::Relaxed)).sum();
            if sum >= total_msgs {
                break;
            }
            tokio::task::yield_now().await;
        }
        let elapsed = start.elapsed();
        println!(
            "[2] 扇出吞吐：{} 发送方 × {} Actor，共 {} 条，{}ms → {} msg/s",
            n_senders,
            FANOUT_ACTORS,
            total_msgs,
            elapsed.as_millis(),
            per_second(total_msgs, elapsed)
        );
    }

    async fn ping_pong() {
        let (pong_tx, mut pong_rx) = mpsc::unbounded_channel::<i64>();
        let (ping_tx, mut ping_rx) = mpsc::unbounded_channel::<i64>();
        let done = Arc::new(AtomicI64::new(-1));
        let d = done.clone();
        tokio::spawn(async move {
            while let Some(id) = ping_rx.recv().await {
                d.store(id, Ordering::Relaxed);
            }
        });
        tokio::spawn(async move {
            while let Some(id) = pong_rx.recv().await {
                let _ = ping_tx.send(id);
            }
        });
        let mut samples = Vec::with_capacity(ROUNDS as usize);
        for i in 0..ROUNDS {
            let t0 = Instant::now();
            let _ = pong_tx.send(i as i64);
            while done.load(Ordering::Relaxed) != i as i64 {
                std::hint::spin_loop();
            }
            if i >= ROUNDS / 10 {
                samples.push(t0.elapsed().as_nanos() as i64);
            }
        }
        report("[3] ping-pong 往返延迟", &mut samples);
    }

    async fn ask() {
        let (tx, mut rx) = mpsc::unbounded_channel::<oneshot::Sender<()>>();
        tokio::spawn(async move {
            while let Some(reply) = rx.recv().await {
                let _ = reply.send(());
            }
        });
        let mut samples = Vec::with_capacity(ROUNDS as usize);
        for i in 0..ROUNDS {
            let t0 = Instant::now();
            let (rtx, rrx) = oneshot::channel();
            let _ = tx.send(rtx);
            let _ = rrx.await;
            if i >= ROUNDS / 10 {
                samples.push(t0.elapsed().as_nanos() as i64);
            }
        }
        report("[4] Ask 往返延迟", &mut samples);
    }

    pub async fn run(rounds: usize, senders: usize) {
        println!("=== Tokio 对照基准 ===");
        println!("[0] 时钟分辨率：{}ns（相邻两次 Instant::now() 的最小非零差）", clock_granularity_ns());
        for _ in 0..rounds {
            single().await;
            fanout(senders).await;
            ping_pong().await;
            ask().await;
        }
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let framework = args.next().unwrap_or_else(|| "actix".to_string());
    let rounds: usize = args.next().and_then(|v| v.parse().ok()).unwrap_or(3);
    // 扇出发送方数（20261212 §10.2 的并发度扫描维度）：
    // parity_benchmark <actix|tokio> [轮数] [扇出发送方数]
    let senders: usize = args.next().and_then(|v| v.parse().ok()).unwrap_or(FANOUT_SENDERS);
    match framework.as_str() {
        // Actix：Arbiter::new 要求当前线程已注册 System，ask 又需要 await，
        // 所以整段放进 System::new().block_on，而不是用 #[actix_rt::main]（那会嵌套 runtime）。
        "actix" => {
            actix_rt::System::new().block_on(actix_impl::run(rounds, senders));
        }
        "tokio" => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("无法创建 tokio runtime");
            rt.block_on(tokio_impl::run(rounds, senders));
        }
        other => {
            eprintln!("未知框架: {}（可用: actix | tokio）", other);
            std::process::exit(2);
        }
    }
}
