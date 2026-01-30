# 3-Way Stream Benchmark: RabbitStream vs Yellowstone vs PumpPortal

This repository benchmarks **3 different Solana transaction streaming sources** for detecting PumpFun token creation events:

1. **Shyft RabbitStream** - Shyft's optimized transaction stream
2. **Yellowstone Geyser gRPC** - Direct Solana validator gRPC stream  
3. **PumpPortal WebSocket** - PumpPortal's specialized PumpFun event stream (via Unix socket)

## Key Features

- **Token-2022 Support** - Detects both legacy and Token-2022 mints (`create` and `create_v2`)
- **3-Way Latency Comparison** - Shows which stream detects tokens first
- **Proper Cleanup** - Kills Unix socket connections on exit (no zombie processes)
- **Real-time Detection** - Millisecond-level latency tracking

## Architecture

### Stream Sources

1. **RabbitStream/Yellowstone**: Connect via gRPC, parse transactions, extract PumpFun create instructions
2. **PumpPortal**: Reads from Unix socket `/tmp/pumpfun_events.sock`, filters `txtype:"create"` events

### Data Flow
## Included Examples

### 1. Stream Pump.fun New Minted Tokens

- Path: `PumpFun/Typescript/stream-pump-fun-new-minted-tokens`
- Features:
  - Connects to RabbitStream and Yellowstone Geyser.
  - Detects newly minted Pump.fun tokens in real-time.
  - Compares latency between endpoints.
  - Parses transaction instructions using `@shyft-to/solana-transaction-parser`.

Other utilities are included in `utils/` for transaction formatting, event parsing, and BN layout handling.

---