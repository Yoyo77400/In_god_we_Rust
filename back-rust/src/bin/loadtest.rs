//! Générateur de charge pour le serveur d'enchères — banc de test de
//! **résilience** et de **scalabilité**.
//!
//! Outil autonome, sans dépendance externe (client HTTP/1.1 keep-alive maison
//! sur `tokio`, histogramme de latence compact), pour saturer le serveur et
//! mesurer sa tenue en charge.
//!
//! # Scénarios
//!
//! | Scénario | Mesure |
//! |---|---|
//! | `throughput` | Débit max et latences (p50/p90/p99/p99.9) à concurrence fixe. |
//! | `ramp`       | Montée en charge par paliers → point de saturation (*knee*). |
//! | `spike`      | Pic brutal de connexions puis retour : latence + récupération. |
//! | `mixed`      | `POST /encherir` + `GET` + `SSE` simultanés (charge réaliste). |
//! | `soak`       | Endurance longue : débit/latence stables, backlog borné. |
//! | `integrity`  | Non-perte : enchères acceptées == enchères visibles après flush. |
//! | `micro`      | Micro-bench in-process du chemin chaud (`insert_bid`, `drain`…). |
//!
//! # Exemples
//!
//! ```bash
//! # Serveur lancé à côté : SKIP_MINUTE_ALIGN=1 cargo run --release
//! cargo run --release --bin loadtest -- throughput --connections 256 --duration 10
//! cargo run --release --bin loadtest -- ramp --stages 8,32,64,128,256,512,1024
//! cargo run --release --bin loadtest -- integrity --requests 100000 --products 64
//! cargo run --release --bin loadtest -- micro
//! ```

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{env, io};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// ───────────────────────────── point d'entrée ─────────────────────────────

#[tokio::main]
async fn main() {
    let cli = Cli::parse(env::args().skip(1).collect());
    match cli.scenario.as_str() {
        "throughput" => scenario_throughput(&cli).await,
        "ramp" => scenario_ramp(&cli).await,
        "spike" => scenario_spike(&cli).await,
        "mixed" => scenario_mixed(&cli).await,
        "soak" => scenario_soak(&cli).await,
        "integrity" => scenario_integrity(&cli).await,
        "micro" => scenario_micro(&cli),
        "help" | "--help" | "-h" => print_help(),
        other => {
            eprintln!("scénario inconnu : {other}\n");
            print_help();
            std::process::exit(2);
        }
    }
}

fn print_help() {
    println!(
        "loadtest — banc de charge du serveur d'enchères\n\n\
         USAGE : loadtest <scénario> [options]\n\n\
         SCÉNARIOS :\n\
         \x20 throughput   débit max + latences à concurrence fixe\n\
         \x20 ramp         paliers de concurrence → point de saturation\n\
         \x20 spike        pic brutal puis récupération\n\
         \x20 mixed        POST + GET + SSE simultanés\n\
         \x20 soak         endurance longue (stabilité débit/latence/backlog)\n\
         \x20 integrity    non-perte d'enchères (accepté == visible après flush)\n\
         \x20 micro        micro-bench in-process du chemin chaud (pas de réseau)\n\n\
         OPTIONS COMMUNES :\n\
         \x20 --url <http://127.0.0.1:3000>   base URL du serveur\n\
         \x20 --connections <N>               connexions concurrentes\n\
         \x20 --duration <s>                  durée de mesure (secondes)\n\
         \x20 --warmup <s>                    chauffe avant mesure (secondes)\n\
         \x20 --products <N>                  nombre de produits distincts\n\
         \x20 --montant-max <N>               borne haute du montant tiré\n\
         \x20 --report <fichier.json>         écrit un rapport JSON\n\n\
         SPÉCIFIQUES :\n\
         \x20 ramp      --stages 8,32,64,128,256,512   paliers de connexions\n\
         \x20 spike     --spike <N>                    connexions au pic\n\
         \x20 soak      --window <s>                    granularité d'échantillonnage\n\
         \x20 integrity --requests <N> --settle <ms>   volume flood + attente de flush\n\
         \x20 micro     --iters <N> --threads <N>       volume + threads du micro-bench"
    );
}

// ──────────────────────────── parsing des args ────────────────────────────

/// Ligne de commande analysée : un scénario positionnel + des `--clé valeur`.
struct Cli {
    scenario: String,
    opts: BTreeMap<String, String>,
}

impl Cli {
    fn parse(args: Vec<String>) -> Self {
        let mut scenario = String::from("throughput");
        let mut opts = BTreeMap::new();
        let mut scenario_set = false;
        let mut it = args.into_iter().peekable();
        while let Some(arg) = it.next() {
            if let Some(key) = arg.strip_prefix("--") {
                if let Some((k, v)) = key.split_once('=') {
                    opts.insert(k.to_string(), v.to_string());
                } else if it.peek().is_some_and(|n| !n.starts_with("--")) {
                    opts.insert(key.to_string(), it.next().unwrap());
                } else {
                    opts.insert(key.to_string(), "true".to_string());
                }
            } else if !scenario_set {
                scenario = arg;
                scenario_set = true;
            }
        }
        Self { scenario, opts }
    }

    fn u64(&self, key: &str, default: u64) -> u64 {
        self.opts
            .get(key)
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    fn usize(&self, key: &str, default: usize) -> usize {
        self.u64(key, default as u64) as usize
    }

    fn f64(&self, key: &str, default: f64) -> f64 {
        self.opts
            .get(key)
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    fn str<'a>(&'a self, key: &str, default: &'a str) -> &'a str {
        self.opts.get(key).map(String::as_str).unwrap_or(default)
    }

    fn secs(&self, key: &str, default: f64) -> Duration {
        // `try_from_secs_f64` rejette négatif / NaN / inf / débordement ; on
        // retombe alors sur le défaut (positif fini) plutôt que de paniquer.
        Duration::try_from_secs_f64(self.f64(key, default))
            .unwrap_or_else(|_| Duration::from_secs_f64(default))
    }

    fn target(&self) -> Target {
        Target::parse(self.str("url", "http://127.0.0.1:3000"))
    }
}

/// Cible réseau : adresse `host:port` pour `connect`, et en-tête `Host`.
#[derive(Clone)]
struct Target {
    addr: Arc<str>,
    host: Arc<str>,
}

impl Target {
    fn parse(url: &str) -> Self {
        let rest = url
            .strip_prefix("http://")
            .or_else(|| url.strip_prefix("https://"))
            .unwrap_or(url);
        // On coupe un éventuel chemin ; il ne reste que host:port.
        let hostport = rest.split('/').next().unwrap_or(rest);
        let addr: Arc<str> = if hostport.contains(':') {
            hostport.into()
        } else {
            format!("{hostport}:3000").into()
        };
        Self {
            host: addr.clone(),
            addr,
        }
    }
}

// ──────────────────────── histogramme de latence ─────────────────────────

/// Nombre total de compartiments (buckets) de l'histogramme.
const HIST_BUCKETS: usize = 2981;

/// Histogramme de latence à résolution variable et **mémoire bornée**
/// (~24 Kio quel que soit le volume) : 1 µs sous la ms, 100 µs jusqu'à 100 ms,
/// 10 ms jusqu'à 10 s, puis un compartiment de débordement. Convient au soak
/// (des centaines de millions d'échantillons sans croissance mémoire).
struct Histogram {
    counts: Vec<u64>,
    total: u64,
    sum_us: u128,
    min_us: u64,
    max_us: u64,
}

impl Histogram {
    fn new() -> Self {
        Self {
            counts: vec![0; HIST_BUCKETS],
            total: 0,
            sum_us: 0,
            min_us: u64::MAX,
            max_us: 0,
        }
    }

    /// Indice du compartiment couvrant `us` microsecondes.
    fn bucket(us: u64) -> usize {
        if us < 1_000 {
            us as usize
        } else if us < 100_000 {
            1_000 + ((us - 1_000) / 100) as usize
        } else if us < 10_000_000 {
            1_990 + ((us - 100_000) / 10_000) as usize
        } else {
            2_980
        }
    }

    /// Borne haute (µs) d'un compartiment — valeur reportée pour un percentile.
    fn bucket_high(index: usize) -> u64 {
        if index < 1_000 {
            index as u64 + 1
        } else if index < 1_990 {
            1_000 + (index as u64 - 1_000 + 1) * 100
        } else if index < 2_980 {
            100_000 + (index as u64 - 1_990 + 1) * 10_000
        } else {
            10_000_000
        }
    }

    fn record(&mut self, us: u64) {
        self.counts[Self::bucket(us)] += 1;
        self.total += 1;
        self.sum_us += us as u128;
        self.min_us = self.min_us.min(us);
        self.max_us = self.max_us.max(us);
    }

    fn merge(&mut self, other: &Histogram) {
        for (a, b) in self.counts.iter_mut().zip(&other.counts) {
            *a += b;
        }
        self.total += other.total;
        self.sum_us += other.sum_us;
        self.min_us = self.min_us.min(other.min_us);
        self.max_us = self.max_us.max(other.max_us);
    }

    /// Percentile `p` (0..=100) en microsecondes.
    fn percentile(&self, p: f64) -> u64 {
        if self.total == 0 {
            return 0;
        }
        let target = ((p / 100.0) * self.total as f64).ceil() as u64;
        let target = target.clamp(1, self.total);
        let mut cumulative = 0u64;
        for (index, &count) in self.counts.iter().enumerate() {
            cumulative += count;
            if cumulative >= target {
                // Borné au max observé : un percentile ne peut pas dépasser le
                // max (sinon la borne haute du compartiment le ferait mentir).
                return Self::bucket_high(index).min(self.max_us);
            }
        }
        self.max_us
    }

    fn mean_us(&self) -> u64 {
        if self.total == 0 {
            0
        } else {
            (self.sum_us / self.total as u128) as u64
        }
    }

    fn min(&self) -> u64 {
        if self.total == 0 {
            0
        } else {
            self.min_us
        }
    }
}

// ─────────────────────────── client HTTP maison ───────────────────────────

/// Connexion HTTP/1.1 persistante (keep-alive) vers le serveur.
///
/// Volontairement minimale : suffisante pour les réponses à `Content-Length`
/// des endpoints JSON du serveur. Le flux SSE (chunké) est géré à part.
struct Conn {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Conn {
    async fn connect(addr: &str) -> io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(Self {
            stream,
            buf: Vec::with_capacity(4096),
        })
    }

    /// Envoie une requête déjà sérialisée et lit la réponse complète.
    ///
    /// Renvoie `(status, body)` ; `body` n'est capturé que si `capture` (sinon
    /// il est lu puis jeté, pour ne pas allouer sur le chemin chaud).
    async fn send(&mut self, req: &[u8], capture: bool) -> io::Result<(u16, Vec<u8>)> {
        self.stream.write_all(req).await?;
        self.read_response(capture).await
    }

    async fn read_response(&mut self, capture: bool) -> io::Result<(u16, Vec<u8>)> {
        let mut tmp = [0u8; 8192];
        loop {
            if let Some(pos) = find_headers_end(&self.buf) {
                let (status, clen) = {
                    let head = &self.buf[..pos];
                    let status = parse_status(head).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "statut illisible")
                    })?;
                    (status, parse_content_length(head).unwrap_or(0))
                };
                let body_start = pos + 4;
                let total = body_start + clen;
                while self.buf.len() < total {
                    let n = self.stream.read(&mut tmp).await?;
                    if n == 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "connexion fermée",
                        ));
                    }
                    self.buf.extend_from_slice(&tmp[..n]);
                }
                let body = if capture {
                    self.buf[body_start..total].to_vec()
                } else {
                    Vec::new()
                };
                self.buf = self.buf.split_off(total);
                return Ok((status, body));
            }
            let n = self.stream.read(&mut tmp).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connexion fermée avant les en-têtes",
                ));
            }
            self.buf.extend_from_slice(&tmp[..n]);
            if self.buf.len() > (1 << 20) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "en-têtes trop volumineux",
                ));
            }
        }
    }
}

/// Se reconnecte en boucle jusqu'à `deadline` ; `None` si le délai est dépassé.
async fn connect_retry(addr: &str, deadline: Instant) -> Option<Conn> {
    loop {
        if Instant::now() >= deadline {
            return None;
        }
        match Conn::connect(addr).await {
            Ok(conn) => return Some(conn),
            Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
        }
    }
}

fn find_headers_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_status(head: &[u8]) -> Option<u16> {
    let space = head.iter().position(|&b| b == b' ')?;
    let after = &head[space + 1..];
    let end = after
        .iter()
        .position(|b| !b.is_ascii_digit())
        .unwrap_or(after.len());
    if end == 0 {
        return None;
    }
    std::str::from_utf8(&after[..end.min(3)]).ok()?.parse().ok()
}

fn parse_content_length(head: &[u8]) -> Option<usize> {
    const NEEDLE: &[u8] = b"content-length:";
    let mut i = 0;
    while i + NEEDLE.len() <= head.len() {
        if head[i..i + NEEDLE.len()].eq_ignore_ascii_case(NEEDLE) {
            let mut j = i + NEEDLE.len();
            while j < head.len() && head[j] == b' ' {
                j += 1;
            }
            let start = j;
            while j < head.len() && head[j].is_ascii_digit() {
                j += 1;
            }
            if j > start {
                return std::str::from_utf8(&head[start..j]).ok()?.parse().ok();
            }
        }
        i += 1;
    }
    None
}

// ──────────────────────────────── PRNG ────────────────────────────────────

/// xorshift64* — générateur déterministe et sans dépendance (pas de `getrandom`).
/// Le déterminisme rend la charge reproductible d'une exécution à l'autre.
struct Rng(u64);

impl Rng {
    fn seeded(seed: u64) -> Self {
        // Évite l'état zéro (absorbant pour xorshift).
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, bound: u64) -> u64 {
        if bound == 0 {
            0
        } else {
            self.next() % bound
        }
    }
}

// ─────────────────────────── agrégats de charge ───────────────────────────

/// Résultat agrégé d'un lot de connexions générant de la charge.
struct Stats {
    hist: Histogram,
    ok: u64,
    errors: BTreeMap<u16, u64>,
    conn_errors: u64,
    measured_secs: f64,
}

impl Stats {
    fn new(measured_secs: f64) -> Self {
        Self {
            hist: Histogram::new(),
            ok: 0,
            errors: BTreeMap::new(),
            conn_errors: 0,
            measured_secs,
        }
    }

    fn absorb(&mut self, worker: WorkerStats) {
        self.hist.merge(&worker.hist);
        self.ok += worker.ok;
        self.conn_errors += worker.conn_errors;
        for (status, count) in worker.errors {
            *self.errors.entry(status).or_default() += count;
        }
    }

    fn throughput(&self) -> f64 {
        if self.measured_secs > 0.0 {
            self.ok as f64 / self.measured_secs
        } else {
            0.0
        }
    }
}

/// Résultat d'une seule connexion (worker).
struct WorkerStats {
    hist: Histogram,
    ok: u64,
    errors: BTreeMap<u16, u64>,
    conn_errors: u64,
}

impl WorkerStats {
    fn new() -> Self {
        Self {
            hist: Histogram::new(),
            ok: 0,
            errors: BTreeMap::new(),
            conn_errors: 0,
        }
    }
}

// ────────────────────────────── constructeurs ─────────────────────────────

fn build_post(req: &mut String, host: &str, path: &str, body: &str) {
    req.clear();
    let _ = write!(
        req,
        "POST {path} HTTP/1.1\r\nHost: {host}\r\nConnection: keep-alive\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
}

fn build_get(req: &mut String, host: &str, path: &str) {
    req.clear();
    let _ = write!(
        req,
        "GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: keep-alive\r\n\r\n"
    );
}

fn build_bid_body(body: &mut String, wid: usize, produit: u64, montant: u64) {
    body.clear();
    let _ = write!(
        body,
        "{{\"wallet\":\"ld{wid}\",\"produit\":{produit},\"montant\":{montant}}}"
    );
}

// ──────────────────────────────── workers ─────────────────────────────────

/// Connexion qui envoie des `POST /encherir` en boucle fermée jusqu'à
/// `end_deadline`, ne mesurant qu'après `warmup_deadline`.
async fn bidder_worker(
    target: Target,
    wid: usize,
    warmup_deadline: Instant,
    end_deadline: Instant,
    products: u64,
    montant_max: u64,
) -> WorkerStats {
    let mut stats = WorkerStats::new();
    let mut rng = Rng::seeded(0xB1D + wid as u64);
    let mut body = String::with_capacity(64);
    let mut req = String::with_capacity(256);

    let Some(mut conn) = connect_retry(&target.addr, end_deadline).await else {
        return stats;
    };

    loop {
        let now = Instant::now();
        if now >= end_deadline {
            break;
        }
        let measuring = now >= warmup_deadline;

        let produit = rng.below(products);
        let montant = 1 + rng.below(montant_max);
        build_bid_body(&mut body, wid, produit, montant);
        build_post(&mut req, &target.host, "/encherir", &body);

        let started = Instant::now();
        match conn.send(req.as_bytes(), false).await {
            Ok((status, _)) => {
                if measuring {
                    let elapsed = started.elapsed().as_micros() as u64;
                    if status == 202 {
                        stats.ok += 1;
                        stats.hist.record(elapsed);
                    } else {
                        *stats.errors.entry(status).or_default() += 1;
                    }
                }
            }
            Err(_) => {
                if measuring {
                    stats.conn_errors += 1;
                }
                match connect_retry(&target.addr, end_deadline).await {
                    Some(fresh) => conn = fresh,
                    None => break,
                }
            }
        }
    }
    stats
}

/// Connexion qui interroge en boucle les endpoints de lecture (`GET`).
async fn reader_worker(
    target: Target,
    wid: usize,
    warmup_deadline: Instant,
    end_deadline: Instant,
    products: u64,
) -> WorkerStats {
    let mut stats = WorkerStats::new();
    let mut rng = Rng::seeded(0x9EAD + wid as u64);
    let mut req = String::with_capacity(128);

    let Some(mut conn) = connect_retry(&target.addr, end_deadline).await else {
        return stats;
    };

    loop {
        let now = Instant::now();
        if now >= end_deadline {
            break;
        }
        let measuring = now >= warmup_deadline;

        match rng.below(3) {
            0 => build_get(&mut req, &target.host, "/status"),
            1 => {
                let produit = rng.below(products);
                let path = format!("/encheres/{produit}");
                build_get(&mut req, &target.host, &path);
            }
            _ => build_get(&mut req, &target.host, "/gagnants"),
        }

        let started = Instant::now();
        match conn.send(req.as_bytes(), false).await {
            Ok((status, _)) => {
                if measuring {
                    let elapsed = started.elapsed().as_micros() as u64;
                    if status == 200 {
                        stats.ok += 1;
                        stats.hist.record(elapsed);
                    } else {
                        *stats.errors.entry(status).or_default() += 1;
                    }
                }
            }
            Err(_) => {
                if measuring {
                    stats.conn_errors += 1;
                }
                match connect_retry(&target.addr, end_deadline).await {
                    Some(fresh) => conn = fresh,
                    None => break,
                }
            }
        }
    }
    stats
}

/// Résultat d'un abonné SSE.
struct SseStats {
    connected: bool,
    events: u64,
    bytes: u64,
}

/// Abonné SSE : ouvre `GET /sse?wallet=...`, maintient la connexion et compte
/// les évènements reçus jusqu'à `end_deadline`.
async fn sse_worker(target: Target, wid: usize, end_deadline: Instant) -> SseStats {
    let mut out = SseStats {
        connected: false,
        events: 0,
        bytes: 0,
    };
    let Some(mut conn) = connect_retry(&target.addr, end_deadline).await else {
        return out;
    };
    out.connected = true;

    // On s'abonne sur le MÊME wallet qu'un enchérisseur (`ld{wid}`) pour que les
    // confirmations `received`/`flushed` de ses enchères transitent réellement
    // sur ce canal — sinon un abonné qui n'enchérit jamais ne reçoit rien.
    let mut req = String::with_capacity(128);
    let path = format!("/sse?wallet=ld{wid}");
    let _ = write!(
        req,
        "GET {path} HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\nAccept: text/event-stream\r\n\r\n",
        target.host
    );
    if conn.stream.write_all(req.as_bytes()).await.is_err() {
        return out;
    }

    let mut tmp = [0u8; 8192];
    loop {
        if Instant::now() >= end_deadline {
            break;
        }
        match tokio::time::timeout(Duration::from_millis(200), conn.stream.read(&mut tmp)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                out.bytes += n as u64;
                out.events += count_occurrences(&tmp[..n], b"data:");
            }
            Ok(Err(_)) => break,
            Err(_timeout) => {}
        }
    }
    out
}

fn count_occurrences(haystack: &[u8], needle: &[u8]) -> u64 {
    if needle.is_empty() || haystack.len() < needle.len() {
        return 0;
    }
    let mut count = 0;
    let mut i = 0;
    while i + needle.len() <= haystack.len() {
        if &haystack[i..i + needle.len()] == needle {
            count += 1;
            i += needle.len();
        } else {
            i += 1;
        }
    }
    count
}

// ───────────────────────────── orchestration ──────────────────────────────

/// Lance `connections` enchérisseurs en parallèle et agrège le résultat.
async fn run_bidders(
    target: &Target,
    connections: usize,
    warmup: Duration,
    duration: Duration,
    products: u64,
    montant_max: u64,
) -> Stats {
    let warmup_deadline = Instant::now() + warmup;
    let end_deadline = warmup_deadline + duration;

    let mut handles = Vec::with_capacity(connections);
    for wid in 0..connections {
        let target = target.clone();
        handles.push(tokio::spawn(bidder_worker(
            target,
            wid,
            warmup_deadline,
            end_deadline,
            products,
            montant_max,
        )));
    }

    let mut stats = Stats::new(duration.as_secs_f64());
    for handle in handles {
        if let Ok(worker) = handle.await {
            stats.absorb(worker);
        }
    }
    stats
}

// ──────────────────────────────── scénarios ───────────────────────────────

async fn scenario_throughput(cli: &Cli) {
    let target = cli.target();
    let connections = cli.usize("connections", 64);
    let duration = cli.secs("duration", 10.0);
    let warmup = cli.secs("warmup", 2.0);
    let products = cli.u64("products", 1024);
    let montant_max = cli.u64("montant-max", 1_000_000);

    banner("THROUGHPUT — débit max & latences");
    println!(
        "cible {} · {connections} connexions · chauffe {:.0}s · mesure {:.0}s · {products} produits",
        target.addr,
        warmup.as_secs_f64(),
        duration.as_secs_f64()
    );

    let stats = run_bidders(
        &target,
        connections,
        warmup,
        duration,
        products,
        montant_max,
    )
    .await;
    print_stats("POST /encherir", &stats);

    if let Some(path) = cli.opts.get("report") {
        let report = serde_json::json!({
            "scenario": "throughput",
            "connections": connections,
            "duration_s": duration.as_secs_f64(),
            "result": stats_json(&stats),
        });
        write_report(path, &report);
    }
}

async fn scenario_ramp(cli: &Cli) {
    let target = cli.target();
    let stages = parse_stages(cli.str("stages", "8,32,64,128,256,512,1024"));
    let duration = cli.secs("duration", 5.0);
    let warmup = cli.secs("warmup", 1.0);
    let products = cli.u64("products", 1024);
    let montant_max = cli.u64("montant-max", 1_000_000);

    banner("RAMP — montée en charge → point de saturation");
    println!(
        "cible {} · paliers {stages:?} · {:.0}s/palier",
        target.addr,
        duration.as_secs_f64()
    );
    println!(
        "\n{:>7} │ {:>12} │ {:>9} │ {:>9} │ {:>9} │ {:>7}",
        "conns", "débit req/s", "p50", "p99", "p99.9", "erreurs"
    );
    println!("{}", "─".repeat(70));

    let mut rows = Vec::new();
    for &connections in &stages {
        let stats = run_bidders(
            &target,
            connections,
            warmup,
            duration,
            products,
            montant_max,
        )
        .await;
        let errors: u64 = stats.errors.values().sum::<u64>() + stats.conn_errors;
        println!(
            "{:>7} │ {:>12} │ {:>9} │ {:>9} │ {:>9} │ {:>7}",
            connections,
            sep(stats.throughput() as u64),
            fmt_us(stats.hist.percentile(50.0)),
            fmt_us(stats.hist.percentile(99.0)),
            fmt_us(stats.hist.percentile(99.9)),
            errors,
        );
        rows.push(serde_json::json!({
            "connections": connections,
            "result": stats_json(&stats),
        }));
    }
    println!("\nLe *knee* est le palier où le débit plafonne pendant que p99 décroche.");

    if let Some(path) = cli.opts.get("report") {
        write_report(
            path,
            &serde_json::json!({ "scenario": "ramp", "stages": rows }),
        );
    }
}

async fn scenario_spike(cli: &Cli) {
    let target = cli.target();
    let base = cli.usize("connections", 64);
    let spike = cli.usize("spike", base * 8);
    let duration = cli.secs("duration", 5.0);
    let warmup = cli.secs("warmup", 1.0);
    let products = cli.u64("products", 1024);
    let montant_max = cli.u64("montant-max", 1_000_000);

    banner("SPIKE — pic brutal puis récupération");
    println!(
        "cible {} · base {base} → pic {spike} → base {base}",
        target.addr
    );

    let baseline = run_bidders(&target, base, warmup, duration, products, montant_max).await;
    print_stats(&format!("phase 1 · base ({base} conns)"), &baseline);
    let peak = run_bidders(&target, spike, warmup, duration, products, montant_max).await;
    print_stats(&format!("phase 2 · PIC ({spike} conns)"), &peak);
    let recovery = run_bidders(&target, base, warmup, duration, products, montant_max).await;
    print_stats(&format!("phase 3 · retour ({base} conns)"), &recovery);

    let p99_base = baseline.hist.percentile(99.0);
    let p99_recover = recovery.hist.percentile(99.0);
    let ratio = if p99_base > 0 {
        p99_recover as f64 / p99_base as f64
    } else {
        0.0
    };
    println!(
        "\nRécupération p99 : {} → {} après le pic (ratio {ratio:.2}× ; ~1.0 = récupération saine).",
        fmt_us(p99_base),
        fmt_us(p99_recover)
    );

    if let Some(path) = cli.opts.get("report") {
        write_report(
            path,
            &serde_json::json!({
                "scenario": "spike",
                "baseline": stats_json(&baseline),
                "spike": stats_json(&peak),
                "recovery": stats_json(&recovery),
            }),
        );
    }
}

async fn scenario_mixed(cli: &Cli) {
    let target = cli.target();
    let connections = cli.usize("connections", 128);
    let duration = cli.secs("duration", 10.0);
    let warmup = cli.secs("warmup", 2.0);
    let products = cli.u64("products", 1024);
    let montant_max = cli.u64("montant-max", 1_000_000);

    // Répartition 70 % enchérisseurs / 20 % lecteurs / 10 % abonnés SSE.
    let bidders = (connections * 70 / 100).max(1);
    let readers = (connections * 20 / 100).max(1);
    let subscribers = connections.saturating_sub(bidders + readers).max(1);

    banner("MIXED — POST + GET + SSE simultanés");
    println!(
        "cible {} · {bidders} enchérisseurs · {readers} lecteurs · {subscribers} abonnés SSE · mesure {:.0}s",
        target.addr,
        duration.as_secs_f64()
    );

    let warmup_deadline = Instant::now() + warmup;
    let end_deadline = warmup_deadline + duration;

    let mut bid_handles = Vec::new();
    for wid in 0..bidders {
        let target = target.clone();
        bid_handles.push(tokio::spawn(bidder_worker(
            target,
            wid,
            warmup_deadline,
            end_deadline,
            products,
            montant_max,
        )));
    }
    let mut read_handles = Vec::new();
    for wid in 0..readers {
        let target = target.clone();
        read_handles.push(tokio::spawn(reader_worker(
            target,
            wid,
            warmup_deadline,
            end_deadline,
            products,
        )));
    }
    let mut sse_handles = Vec::new();
    for wid in 0..subscribers {
        let target = target.clone();
        sse_handles.push(tokio::spawn(sse_worker(target, wid, end_deadline)));
    }

    let mut bid_stats = Stats::new(duration.as_secs_f64());
    for handle in bid_handles {
        if let Ok(worker) = handle.await {
            bid_stats.absorb(worker);
        }
    }
    let mut read_stats = Stats::new(duration.as_secs_f64());
    for handle in read_handles {
        if let Ok(worker) = handle.await {
            read_stats.absorb(worker);
        }
    }
    let (mut sse_connected, mut sse_events) = (0u64, 0u64);
    for handle in sse_handles {
        if let Ok(sse) = handle.await {
            sse_connected += u64::from(sse.connected);
            sse_events += sse.events;
        }
    }

    print_stats("POST /encherir", &bid_stats);
    print_stats("GET (status/encheres/gagnants)", &read_stats);
    println!(
        "\nSSE : {sse_connected}/{subscribers} abonnés connectés · {} évènements reçus",
        sep(sse_events)
    );

    if let Some(path) = cli.opts.get("report") {
        write_report(
            path,
            &serde_json::json!({
                "scenario": "mixed",
                "bidders": stats_json(&bid_stats),
                "readers": stats_json(&read_stats),
                "sse": { "connected": sse_connected, "events": sse_events },
            }),
        );
    }
}

async fn scenario_soak(cli: &Cli) {
    let target = cli.target();
    let connections = cli.usize("connections", 128);
    let total = cli.secs("duration", 60.0);
    // Plancher pour éviter une division par une fenêtre nulle (boucle infinie).
    let window = cli.secs("window", 5.0).max(Duration::from_millis(200));
    let products = cli.u64("products", 1024);
    let montant_max = cli.u64("montant-max", 1_000_000);

    banner("SOAK — endurance & stabilité");
    println!(
        "cible {} · {connections} connexions · {:.0}s par fenêtres de {:.0}s",
        target.addr,
        total.as_secs_f64(),
        window.as_secs_f64()
    );
    println!(
        "\n{:>6} │ {:>12} │ {:>9} │ {:>9} │ {:>9}",
        "t (s)", "débit req/s", "p50", "p99", "p99.9"
    );
    println!("{}", "─".repeat(58));

    let windows = (total.as_secs_f64() / window.as_secs_f64()).ceil().max(1.0) as u64;
    let mut rows = Vec::new();
    let mut throughputs = Vec::new();
    let mut p99s = Vec::new();
    let mut elapsed = 0.0;
    for _ in 0..windows {
        let stats = run_bidders(
            &target,
            connections,
            Duration::ZERO,
            window,
            products,
            montant_max,
        )
        .await;
        let p99 = stats.hist.percentile(99.0);
        elapsed += window.as_secs_f64();
        println!(
            "{:>6.0} │ {:>12} │ {:>9} │ {:>9} │ {:>9}",
            elapsed,
            sep(stats.throughput() as u64),
            fmt_us(stats.hist.percentile(50.0)),
            fmt_us(p99),
            fmt_us(stats.hist.percentile(99.9)),
        );
        throughputs.push(stats.throughput());
        p99s.push(p99);
        rows.push(serde_json::json!({
            "t_s": elapsed,
            "throughput": stats.throughput(),
            "p99_us": p99,
        }));
    }

    // La stabilité dans le temps est le signal d'endurance : débit et latence
    // doivent rester plats. La borne du backlog mémoire est prouvée à part par
    // le test in-process `soak_backlog_reste_borne` (le flush draine la mémoire).
    let th_min = throughputs.iter().cloned().fold(f64::INFINITY, f64::min);
    let th_max = throughputs.iter().cloned().fold(0.0, f64::max);
    let p99_min = p99s.iter().copied().min().unwrap_or(0);
    let p99_max = p99s.iter().copied().max().unwrap_or(0);
    println!(
        "\nStabilité débit : {} → {} req/s (dérive {:.0} %) · \
         p99 : {} → {} (dérive {:.0} %).",
        sep(th_min as u64),
        sep(th_max as u64),
        stability_drift(&throughputs) * 100.0,
        fmt_us(p99_min),
        fmt_us(p99_max),
        stability_drift(&p99s.iter().map(|&v| v as f64).collect::<Vec<_>>()) * 100.0,
    );

    if let Some(path) = cli.opts.get("report") {
        write_report(
            path,
            &serde_json::json!({ "scenario": "soak", "windows": rows }),
        );
    }
}

async fn scenario_integrity(cli: &Cli) {
    let target = cli.target();
    let requests = cli.u64("requests", 50_000);
    let connections = cli.usize("connections", 64);
    let products = cli.u64("products", 64).max(1);
    let montant_max = cli.u64("montant-max", 1_000_000);
    let settle = Duration::from_millis(cli.u64("settle", 1000));

    banner("INTEGRITY — non-perte d'enchères sous flood");
    println!(
        "cible {} · flood {} enchères · {connections} connexions · {products} produits",
        target.addr,
        sep(requests)
    );
    println!(
        "Invariant : (visible après flush) − (visible avant) == enchères acceptées (202).\n\
         Prérequis : vague 0 (aucune clôture) → seuil de filtrage 0, toutes les enchères ≥ 1 passent."
    );

    // Instantané avant : nombre d'enchères déjà visibles pour ces produits.
    let before = count_visible(&target, products).await;

    // Flood en boucle fermée jusqu'à épuisement du compteur.
    let remaining = Arc::new(AtomicU64::new(requests));
    let ok = Arc::new(AtomicU64::new(0));
    let rejected = Arc::new(AtomicU64::new(0));
    let conn_err = Arc::new(AtomicU64::new(0));
    let started = Instant::now();

    let mut handles = Vec::with_capacity(connections);
    for wid in 0..connections {
        let target = target.clone();
        let remaining = remaining.clone();
        let ok = ok.clone();
        let rejected = rejected.clone();
        let conn_err = conn_err.clone();
        handles.push(tokio::spawn(async move {
            flood_worker(
                target,
                wid,
                products,
                montant_max,
                &remaining,
                &ok,
                &rejected,
                &conn_err,
            )
            .await;
        }));
    }
    for handle in handles {
        let _ = handle.await;
    }
    let flood_secs = started.elapsed().as_secs_f64();

    let accepted = ok.load(Ordering::Relaxed);
    let rejected = rejected.load(Ordering::Relaxed);
    let conn_err = conn_err.load(Ordering::Relaxed);

    // Laisse le flush 100 ms écrire les derniers lots avant l'instantané après.
    tokio::time::sleep(settle).await;
    let after = count_visible(&target, products).await;

    let delta = match (before, after) {
        (Some(b), Some(a)) => Some(a.saturating_sub(b)),
        _ => None,
    };
    let lost = delta.map(|d| accepted.saturating_sub(d));

    println!("\nrésultats :");
    println!("  enchères envoyées ......... {}", sep(requests));
    println!(
        "  acceptées (202) ........... {}  ({:.0} enchères/s)",
        sep(accepted),
        accepted as f64 / flood_secs.max(1e-9)
    );
    println!("  rejetées (non-202) ........ {}", sep(rejected));
    println!("  erreurs de connexion ...... {}", sep(conn_err));
    match (before, after, delta) {
        (Some(b), Some(a), Some(d)) => {
            println!(
                "  visibles avant → après .... {} → {}  (Δ {})",
                sep(b),
                sep(a),
                sep(d)
            );
            // Invariant à double sens : ni perte (Δ < accepté) ni sur-comptage
            // silencieux (Δ > accepté). L'égalité stricte seule vaut « perte nulle ».
            if accepted == 0 {
                println!("  ⚠️  aucune enchère acceptée — le serveur répond-il ?");
            } else if d == accepted {
                println!(
                    "  ✅ PERTE NULLE : {} acceptées, {} retrouvées.",
                    sep(accepted),
                    sep(d)
                );
            } else if d < accepted {
                let pct = (accepted - d) as f64 / accepted as f64 * 100.0;
                println!(
                    "  ❌ PERTE : {} enchères manquantes ({pct:.3} %).",
                    sep(accepted - d)
                );
            } else {
                // Δ > accepté : enchères insérées côté serveur dont le 202 n'est
                // pas revenu (reset), puis re-postées → doublons at-least-once.
                println!(
                    "  ⚠️  SUR-COMPTAGE : {} de plus qu'acceptées ({} erreurs de connexion) — livraison at-least-once, pas de perte.",
                    sep(d - accepted),
                    sep(conn_err)
                );
            }
        }
        _ => println!(
            "  ⚠️  comptage faussé par des erreurs de connexion — verdict de non-perte INDÉTERMINÉ."
        ),
    }

    if let Some(path) = cli.opts.get("report") {
        write_report(
            path,
            &serde_json::json!({
                "scenario": "integrity",
                "sent": requests,
                "accepted": accepted,
                "rejected": rejected,
                "conn_errors": conn_err,
                "visible_before": before,
                "visible_after": after,
                "delta": delta,
                "lost": lost,
            }),
        );
    }
}

/// Worker de flood : consomme le compteur `remaining` et poste jusqu'à 0.
#[allow(clippy::too_many_arguments)]
async fn flood_worker(
    target: Target,
    wid: usize,
    products: u64,
    montant_max: u64,
    remaining: &AtomicU64,
    ok: &AtomicU64,
    rejected: &AtomicU64,
    conn_err: &AtomicU64,
) {
    let mut rng = Rng::seeded(0xF10D + wid as u64);
    let mut body = String::with_capacity(64);
    let mut req = String::with_capacity(256);
    let deadline = Instant::now() + Duration::from_secs(600);
    let Some(mut conn) = connect_retry(&target.addr, deadline).await else {
        return;
    };

    loop {
        // Réserve une unité de travail sans jamais passer sous zéro.
        let current = remaining.load(Ordering::Relaxed);
        if current == 0 {
            break;
        }
        if remaining
            .compare_exchange_weak(current, current - 1, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            continue;
        }

        let produit = rng.below(products);
        let montant = 1 + rng.below(montant_max);
        build_bid_body(&mut body, wid, produit, montant);
        build_post(&mut req, &target.host, "/encherir", &body);

        match conn.send(req.as_bytes(), false).await {
            Ok((202, _)) => {
                ok.fetch_add(1, Ordering::Relaxed);
            }
            Ok(_) => {
                rejected.fetch_add(1, Ordering::Relaxed);
            }
            Err(_) => {
                conn_err.fetch_add(1, Ordering::Relaxed);
                // Requête consommée mais non aboutie : on la remet en jeu.
                remaining.fetch_add(1, Ordering::Relaxed);
                match connect_retry(&target.addr, deadline).await {
                    Some(fresh) => conn = fresh,
                    None => break,
                }
            }
        }
    }
}

/// Somme des enchères visibles sur `GET /encheres/{p}` pour `p` dans `0..products`.
///
/// `None` si un produit reste illisible malgré les reconnexions : sauter
/// silencieusement un produit zéroterait son compte et fausserait la mesure de
/// non-perte (faux positif OU faux négatif). Mieux vaut un verdict indéterminé.
async fn count_visible(target: &Target, products: u64) -> Option<u64> {
    let mut conn = connect_retry(&target.addr, Instant::now() + Duration::from_secs(30)).await?;
    let mut req = String::with_capacity(64);
    let mut total = 0u64;
    let mut produit = 0u64;
    let mut attempts = 0u32;
    while produit < products {
        let path = format!("/encheres/{produit}");
        build_get(&mut req, &target.host, &path);
        match conn.send(req.as_bytes(), true).await {
            Ok((200, body)) => {
                if let Ok(serde_json::Value::Array(items)) = serde_json::from_slice(&body) {
                    total += items.len() as u64;
                }
                produit += 1;
                attempts = 0;
            }
            // `/encheres` répond toujours 200 ; tout autre code compte 0 ici.
            Ok(_) => {
                produit += 1;
                attempts = 0;
            }
            Err(_) => {
                // On NE saute PAS le produit : reconnexion et réessai du MÊME
                // produit, borné pour ne jamais boucler indéfiniment.
                attempts += 1;
                if attempts > 8 {
                    return None;
                }
                conn = connect_retry(&target.addr, Instant::now() + Duration::from_secs(5)).await?;
            }
        }
    }
    Some(total)
}

// ─────────────────────────── micro-bench in-process ───────────────────────

fn scenario_micro(cli: &Cli) {
    use in_god_we_rust::models::{BidRequest, EntreeEnchere};
    use in_god_we_rust::state::AppState;

    let iters = cli.u64("iters", 2_000_000);
    let threads = cli
        .usize(
            "threads",
            std::thread::available_parallelism().map_or(4, |n| n.get()),
        )
        .max(1); // évite une division par zéro dans `iters / threads`
    let products = cli.u64("products", 1024).max(1); // évite `i % 0`

    banner("MICRO — chemin chaud in-process (sans réseau)");
    println!(
        "{} itérations · {threads} threads · {products} produits\n",
        sep(iters)
    );
    println!(
        "{:>34} │ {:>14} │ {:>10}",
        "opération", "débit ops/s", "ns/op"
    );
    println!("{}", "─".repeat(64));

    let now = chrono::Utc::now();
    let make_entry = |i: u64| {
        EntreeEnchere::from_request(
            BidRequest {
                wallet: format!("ld{}", i % 997),
                produit: i % products,
                montant: 1 + (i % 1_000_000),
            },
            now,
            i,
        )
    };

    // 1. insert_bid mono-thread.
    {
        let state = AppState::new(now);
        let start = Instant::now();
        for i in 0..iters {
            state.insert_bid(make_entry(i));
        }
        report_bench("insert_bid (1 thread)", iters, start.elapsed());
    }

    // 2. insert_bid multi-thread (contention DashMap shardée).
    {
        let state = AppState::new(now);
        let per_thread = iters / threads as u64;
        let start = Instant::now();
        std::thread::scope(|scope| {
            for t in 0..threads {
                let state = state.clone();
                scope.spawn(move || {
                    let base = t as u64 * per_thread;
                    for i in 0..per_thread {
                        state.insert_bid(make_entry(base + i));
                    }
                });
            }
        });
        report_bench(
            &format!("insert_bid ({threads} threads)"),
            per_thread * threads as u64,
            start.elapsed(),
        );
    }

    // 3. next_seq multi-thread (compteur atomique).
    {
        let state = AppState::new(now);
        let per_thread = iters / threads as u64;
        let start = Instant::now();
        std::thread::scope(|scope| {
            for _ in 0..threads {
                let state = state.clone();
                scope.spawn(move || {
                    for _ in 0..per_thread {
                        std::hint::black_box(state.next_seq());
                    }
                });
            }
        });
        report_bench(
            &format!("next_seq ({threads} threads)"),
            per_thread * threads as u64,
            start.elapsed(),
        );
    }

    // 4. drain_bids d'une mémoire pleine.
    {
        let state = AppState::new(now);
        for i in 0..iters {
            state.insert_bid(make_entry(i));
        }
        let start = Instant::now();
        let drained = state.drain_bids();
        let elapsed = start.elapsed();
        let moved: u64 = drained.iter().map(|(_, v)| v.len() as u64).sum();
        report_bench("drain_bids (mémoire pleine)", moved, elapsed);
    }

    // 5. sérialisation JSON d'une entrée (coût d'écriture par enchère).
    {
        let entry = make_entry(42);
        let start = Instant::now();
        for _ in 0..iters {
            std::hint::black_box(serde_json::to_string(&entry).unwrap());
        }
        report_bench("serde_json::to_string(entrée)", iters, start.elapsed());
    }
}

fn report_bench(label: &str, ops: u64, elapsed: Duration) {
    let secs = elapsed.as_secs_f64();
    let per_sec = if secs > 0.0 { ops as f64 / secs } else { 0.0 };
    let ns = if ops > 0 {
        elapsed.as_nanos() as f64 / ops as f64
    } else {
        0.0
    };
    println!("{label:>34} │ {:>14} │ {ns:>10.1}", sep(per_sec as u64));
}

// ──────────────────────────── affichage & rapport ─────────────────────────

fn banner(title: &str) {
    println!("\n╔══ {title} ══╗");
}

fn print_stats(label: &str, stats: &Stats) {
    let errors: u64 = stats.errors.values().sum();
    println!("\n[{label}]");
    println!(
        "  débit .......... {} req/s   ({} requêtes en {:.1}s)",
        sep(stats.throughput() as u64),
        sep(stats.ok),
        stats.measured_secs
    );
    println!(
        "  latence ........ min {} · p50 {} · p90 {} · p95 {} · p99 {} · p99.9 {} · max {} · moy {}",
        fmt_us(stats.hist.min()),
        fmt_us(stats.hist.percentile(50.0)),
        fmt_us(stats.hist.percentile(90.0)),
        fmt_us(stats.hist.percentile(95.0)),
        fmt_us(stats.hist.percentile(99.0)),
        fmt_us(stats.hist.percentile(99.9)),
        fmt_us(stats.hist.max_us),
        fmt_us(stats.hist.mean_us()),
    );
    if errors > 0 || stats.conn_errors > 0 {
        println!(
            "  erreurs ........ HTTP {:?} · connexion {}",
            stats.errors, stats.conn_errors
        );
    }
}

fn stats_json(stats: &Stats) -> serde_json::Value {
    serde_json::json!({
        "throughput_rps": stats.throughput(),
        "ok": stats.ok,
        "conn_errors": stats.conn_errors,
        "http_errors": stats.errors.iter().map(|(k, v)| (k.to_string(), v)).collect::<BTreeMap<_, _>>(),
        "latency_us": {
            "min": stats.hist.min(),
            "p50": stats.hist.percentile(50.0),
            "p90": stats.hist.percentile(90.0),
            "p95": stats.hist.percentile(95.0),
            "p99": stats.hist.percentile(99.0),
            "p999": stats.hist.percentile(99.9),
            "max": stats.hist.max_us,
            "mean": stats.hist.mean_us(),
        },
    })
}

fn write_report(path: &str, report: &serde_json::Value) {
    match serde_json::to_string_pretty(report) {
        Ok(json) => match std::fs::write(path, json) {
            Ok(()) => println!("\nrapport JSON écrit : {path}"),
            Err(err) => eprintln!("écriture du rapport impossible ({path}) : {err}"),
        },
        Err(err) => eprintln!("sérialisation du rapport impossible : {err}"),
    }
}

/// Formate une latence en µs vers une unité lisible.
fn fmt_us(us: u64) -> String {
    if us >= 1_000_000 {
        format!("{:.2}s", us as f64 / 1_000_000.0)
    } else if us >= 1_000 {
        format!("{:.2}ms", us as f64 / 1_000.0)
    } else {
        format!("{us}µs")
    }
}

/// Sépare les milliers par une fine espace (lisibilité des grands nombres).
fn sep(n: u64) -> String {
    let digits = n.to_string();
    let bytes = digits.as_bytes();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, &b) in bytes.iter().enumerate() {
        if i > 0 && (bytes.len() - i) % 3 == 0 {
            out.push('\u{202f}');
        }
        out.push(b as char);
    }
    out
}

fn parse_stages(raw: &str) -> Vec<usize> {
    let stages: Vec<usize> = raw
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .filter(|&n| n > 0)
        .collect();
    if stages.is_empty() {
        vec![8, 32, 64, 128, 256, 512]
    } else {
        stages
    }
}

/// Dérive relative d'une série : `(max - min) / max`. 0 = parfaitement stable.
fn stability_drift(values: &[f64]) -> f64 {
    let max = values.iter().cloned().fold(0.0f64, f64::max);
    let min = values.iter().cloned().fold(f64::INFINITY, f64::min);
    if max > 0.0 && min.is_finite() {
        (max - min) / max
    } else {
        0.0
    }
}

// ──────────────────────────────── tests ───────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_percentiles_sur_valeur_constante() {
        let mut hist = Histogram::new();
        for _ in 0..100 {
            hist.record(5_000);
        }
        assert_eq!(hist.min(), 5_000);
        assert_eq!(hist.max_us, 5_000);
        assert_eq!(hist.mean_us(), 5_000);
        // 5 000 µs tombe dans le compartiment [5 000, 5 100) mais le percentile
        // est borné au max observé (5 000) : jamais au-dessus du max.
        assert_eq!(hist.percentile(50.0), 5_000);
        assert_eq!(hist.percentile(99.9), 5_000);
    }

    #[test]
    fn histogram_percentiles_ordonnes() {
        let mut hist = Histogram::new();
        for us in 0..10_000 {
            hist.record(us);
        }
        assert!(hist.percentile(50.0) <= hist.percentile(90.0));
        assert!(hist.percentile(90.0) <= hist.percentile(99.0));
        assert!(hist.percentile(99.0) <= hist.max_us);
    }

    #[test]
    fn histogram_merge_additionne() {
        let mut a = Histogram::new();
        let mut b = Histogram::new();
        a.record(100);
        b.record(200);
        a.merge(&b);
        assert_eq!(a.total, 2);
        assert_eq!(a.min(), 100);
        assert_eq!(a.max_us, 200);
    }

    #[test]
    fn bucket_indices_dans_les_bornes() {
        for us in [
            0u64,
            999,
            1_000,
            99_999,
            100_000,
            9_999_999,
            10_000_000,
            u64::MAX,
        ] {
            assert!(Histogram::bucket(us) < HIST_BUCKETS);
        }
    }

    #[test]
    fn parse_status_extrait_le_code() {
        assert_eq!(parse_status(b"HTTP/1.1 202 Accepted"), Some(202));
        assert_eq!(parse_status(b"HTTP/1.1 400 Bad Request"), Some(400));
        assert_eq!(parse_status(b"HTTP/1.1 200 OK"), Some(200));
    }

    #[test]
    fn parse_content_length_insensible_a_la_casse() {
        assert_eq!(parse_content_length(b"Content-Length: 42\r\n"), Some(42));
        assert_eq!(parse_content_length(b"content-length:7\r\n"), Some(7));
        assert_eq!(parse_content_length(b"Host: x\r\n"), None);
    }

    #[test]
    fn find_headers_end_repere_le_terminateur() {
        assert_eq!(find_headers_end(b"a\r\n\r\nbody"), Some(1));
        assert_eq!(find_headers_end(b"no terminator"), None);
    }

    #[test]
    fn count_occurrences_compte_les_evenements() {
        assert_eq!(count_occurrences(b"data: x\ndata: y\n", b"data:"), 2);
        assert_eq!(count_occurrences(b"rien", b"data:"), 0);
    }

    #[test]
    fn target_parse_scheme_et_defaut_de_port() {
        let t = Target::parse("http://127.0.0.1:3000");
        assert_eq!(&*t.addr, "127.0.0.1:3000");
        let t = Target::parse("localhost");
        assert_eq!(&*t.addr, "localhost:3000");
    }

    #[test]
    fn cli_parse_scenario_et_options() {
        let cli = Cli::parse(vec![
            "ramp".into(),
            "--connections".into(),
            "256".into(),
            "--report=out.json".into(),
        ]);
        assert_eq!(cli.scenario, "ramp");
        assert_eq!(cli.usize("connections", 0), 256);
        assert_eq!(cli.str("report", ""), "out.json");
    }

    #[test]
    fn rng_est_deterministe_et_borne() {
        let mut a = Rng::seeded(1);
        let mut b = Rng::seeded(1);
        assert_eq!(a.next(), b.next());
        for _ in 0..1000 {
            assert!(a.below(10) < 10);
        }
    }

    #[test]
    fn stages_par_defaut_si_vide() {
        assert_eq!(parse_stages(""), vec![8, 32, 64, 128, 256, 512]);
        assert_eq!(parse_stages("4,16,64"), vec![4, 16, 64]);
    }
}
