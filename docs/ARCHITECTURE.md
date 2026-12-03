# Architecture
Stack: .NET (SDK default), Generic Host, System.Threading.Channels, System.Text.Json, Npgsql (binary COPY), PostgreSQL (docker-compose), xUnit.

## Flow
alpha ws ─┐
beta  ws ─┼─ per-source task: receive → parse → dedup ─► Channel<Tick> (bounded) ─► BatchWriter ─► PostgreSQL (COPY)
gamma ws ─┘   (SourceRunner = reconnect + backoff)         backpressure
Side services: MetricsReporter (log every 5s), DedupEvictor (every 10s)

## Layout
src/Simulator   — ONE binary, run as 3 separate processes:
                   --format alpha --port 9001
                   --format beta  --port 9002
                   --format gamma --port 9003
                   (each process: one Kestrel listener, path /ws, its own chaos endpoints)
src/Aggregator
  Models/Tick.cs                 readonly record struct Tick(Source, Ticker, Price decimal, Volume decimal, Timestamp DateTimeOffset UTC)
  Exchanges/                     IExchangeParser + AlphaParser, BetaParser, GammaParser, ExchangeOptions
  Ingest/                        SourceRunner, WebSocketSession, IngestService
  Processing/Deduplicator.cs
  Storage/                       ITickStore, PgTickStore, BatchWriterService, schema.sql
  Monitoring/                    Metrics, MetricsReporter
  Program.cs, appsettings.json
scripts/                         run-sims.ps1 / run-sims.sh (+stop) — start/stop the 3 simulators
tests/Aggregator.Tests

## Extensibility
`interface IExchangeParser { bool TryParse(ReadOnlySpan<byte> json, string source, out Tick tick); }` — never throws, false on malformed.
New exchange = 1 parser class + 1 keyed DI line + 1 appsettings entry. Nothing else changes.
Config: Exchanges[{Name,Url,Parser}], Pipeline{ChannelCapacity=10000,BatchSize=1000,FlushIntervalMs=200,DedupWindowSec=60,IdleTimeoutSec=10,DbMaxRetries=5,DrainTimeoutSec=10}, ConnectionStrings:Postgres.

## Key decisions
- Normalization: ticker uppercased, separators removed (BTC-USD, BTC/USD -> BTCUSD); timestamp -> UTC.
- Dedup: key = (Source, Ticker, Timestamp, Price, Volume). ConcurrentDictionary<key, long insertedTimestamp>, TryAdd = accept. Window 60s (reconnect replays arrive within seconds). DedupEvictor removes older entries via TimeProvider. Memory bounded by rate*window.
- Each source task has its own SourceRunner: loop { connect+receive; on any exception or server close -> log, backoff 1s*2^n capped 30s with jitter; attempt resets after a session that received >=1 message }. One source failing never affects others. Runner takes a `Func<CancellationToken,Task>` session so it is testable without sockets.
- WebSocketSession: reassemble fragmented messages (until EndOfMessage) in a pooled buffer; idle timeout = CancelAfter(IdleTimeout) applied ONLY around ReceiveAsync (not around channel write, so backpressure is not mistaken for a hang). Idle timeout -> abort socket -> runner reconnects.
- Channel: bounded, FullMode.Wait. Full channel blocks producers -> TCP backpressure. Memory bounded.
- BatchWriter: single consumer. Flush at BatchSize or FlushInterval since first item. Insert via Npgsql binary COPY. Each attempt (including retries) opens a FRESH connection via NpgsqlDataSource and disposes it after the attempt — never reuse one connection across retries of a failed COPY. COPY is atomic per batch — no partial inserts on failure.
- DB failure policy: retry same batch with backoff (200ms*2^n, cap 5s) up to DbMaxRetries; total retry time ~6.2s, so an outage shorter than ~6s loses nothing. While retrying, keep consuming the channel: batches that exhaust retries are dropped immediately (Metrics.Dropped += count, LogError) so the consumer never stalls. Inflow minus drop-rate (~160 ticks/s at 900 in) fills the 10000-slot channel in ~13.5s, then sources block on TCP backpressure — bounded memory, nothing silent.
- Graceful shutdown: host stop -> IngestService cancels sources, awaits all, then completes the channel writer -> BatchWriterService drains remaining items and final-flushes, bounded by DrainTimeoutSec (own CTS, NOT the host stopping token). On drain timeout: remaining counted as dropped + logged. Register BatchWriterService BEFORE IngestService so it stops last. Set HostOptions.ShutdownTimeout > DrainTimeout.
- Metrics (Interlocked, lock-free): per source Received/Duplicates/ParseErrors/Reconnects/Connected; global Written/Dropped/BatchFailures; queue depth = Reader.Count/capacity. MetricsReporter logs one line every 5s. No Prometheus.
- DB: table ticks(source text, ticker text, price numeric, volume numeric, ts timestamptz); one index (ticker, ts). schema.sql applied at startup (CREATE IF NOT EXISTS).

## Simulator
One binary, three processes with args: --format alpha|beta|gamma --port 9001|9002|9003, optional --rate (default 300/s).
Formats (must differ clearly):
- alpha: {"symbol":"BTCUSD","price":"43210.50","qty":0.5,"ts":1735689600123}        price string, unix ms
- beta:  {"s":"BTC-USD","p":43210.5,"v":"0.5","t":"2026-11-30T10:00:00.123Z"}       ISO-8601, volume string
- gamma: {"e":"trade","data":{"pair":"BTC/USD","last":43210.5,"size":0.5,"time":1735689600.123}}  unix seconds double, nested
Tickers: BTCUSD, ETHUSD, EURUSD. Random-walk prices.
Chaos (HTTP, same port): POST /chaos/disconnect (abort all clients), POST /chaos/duplicates?on=true (random 10% double-send + replay last 20 ticks with their ORIGINAL timestamps to a newly connected client), POST /chaos/hang?on=true (keep socket open, stop sending).
Each feed keeps a ring buffer of the last 20 sent ticks for replay. Send text frames. The simulator MUST survive abrupt client disconnects without crashing (catch and dispose per-connection). Handle client disconnects cleanly.

## Tests (xUnit, ~8 total, no Testcontainers)
Parsers x3 (+malformed), Deduplicator basic + window expiry (FakeTimeProvider), Deduplicator concurrent (N threads same keys -> exactly one accept per key),
SourceRunner reconnects repeatedly after failures while a second runner keeps running, BatchWriter with fake ITickStore: retry-then-success, always-fail -> Dropped counted, drain on completion flushes everything.

## Known limitations (go to README)
Dedup state lost on restart; no idempotent insert (COPY has no ON CONFLICT); batch dropped after retries; dedup key includes the exchange timestamp, so a resent tick with a MODIFIED timestamp is not recognized as a duplicate (accepted trade-off — replayed originals ARE deduped); no metrics endpoint; no auth/TLS; DB integration not covered by automated tests.