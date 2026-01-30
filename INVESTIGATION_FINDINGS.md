# PumpFun Token-2022 Stream Investigation Findings

## Problem Statement

When running Shyft RabbitStream or gRPC stream to detect PumpFun token creations:
- **Expected**: 130+ tokens in 10 minutes (matching PumpPortal websocket)
- **Actual**: Only 2-3 tokens in 10 minutes

The streams only captured tokens minted via the **Standard Token Program** (`TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA`), missing ~95% of mints that now use **Token-2022 Program** (`TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb`).

---

## Root Cause

### PumpFun Breaking Change (November 11, 2025)

PumpFun introduced a new instruction called **`create_v2`** that uses the Token-2022 program for token creation instead of the legacy Token program and Metaplex.

**Source**: [PumpFun Public Docs](https://github.com/pump-fun/pump-public-docs)

### Key Changes:
1. **New Instruction**: `create_v2` replaces `create` for new token mints
2. **Token Program**: Uses `TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb` (Token-2022) instead of `TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA` (legacy)
3. **Metadata**: Metadata is now stored on-chain via Token-2022 extensions, not Metaplex
4. **New Field**: `is_mayhem_mode` boolean parameter added to `create_v2`

---

## Technical Details

### Instruction Discriminators

| Instruction | Discriminator (bytes) | Hex | Token Program |
|-------------|----------------------|-----|---------------|
| `create` (legacy) | `[24, 30, 200, 40, 5, 28, 7, 119]` | `0x181EC828051C0777` | Standard Token |
| `create_v2` (new) | `[214, 144, 76, 236, 95, 139, 49, 180]` | `0xD6904CEC5F8B31B4` | Token-2022 |

### Program IDs

| Program | Address |
|---------|---------|
| PumpFun Bonding Curve | `6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P` |
| Standard Token Program | `TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA` |
| Token-2022 Program | `TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb` |
| Associated Token Program | `ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL` |

### `create_v2` Instruction Accounts

```
0. mint (Signer, Writable) - The new token mint address
1. mint_authority - PDA for mint authority
2. bonding_curve (Writable) - PDA for bonding curve
3. associated_bonding_curve (Writable) - Token account for bonding curve
4. global - Global state PDA
5. user (Signer, Writable) - Creator wallet
6. system_program - System program
7. token_program - Token-2022 program (TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb)
8. associated_token_program - ATA program
9. mayhem_program_id - Mayhem program
10. global_params - Global params PDA
11. sol_vault - SOL vault PDA
12. mayhem_state - Mayhem state PDA
13. mayhem_token_vault - Mayhem token vault
14. event_authority - Event authority PDA
15. program - PumpFun program
```

### `create_v2` Instruction Args

```typescript
{
  name: string,      // Token name
  symbol: string,    // Token symbol
  uri: string,       // Metadata URI
  creator: Pubkey,   // Creator address
  is_mayhem_mode: bool  // NEW: Mayhem mode flag
}
```

---

## Issues in Current Implementation

### TypeScript (`index.ts`)

1. **Line 114-118**: Only checks for `name === "create"`, missing `create_v2`
2. **IDL**: Uses outdated IDL without `create_v2` definition
3. **Token Program**: Only decodes legacy Token program instructions

### Rust (`main.rs`, `decoder.rs`)

1. **Line 34**: Only defines `TOKEN_PROGRAM_ID` for legacy token program
2. **decoder.rs Line 46**: Only decodes instructions from legacy token program
3. **instructions.rs**: Missing `CreateV2` enum variant and discriminator

---

## Required Fixes

### 1. Add Token-2022 Program ID

```rust
const TOKEN_2022_PROGRAM_ID: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
```

```typescript
const TOKEN_2022_PROGRAM_ID = new PublicKey("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb");
```

### 2. Add `create_v2` Discriminator

```rust
pub const CREATE_V2_IX_DISCM: [u8; 8] = [214, 144, 76, 236, 95, 139, 49, 180];
```

### 3. Update Instruction Detection

Check for both `create` AND `create_v2` instruction names:

```typescript
const requiredIx = pumpfunParsedTxn.meta.innerInstructions.find(
  (ix: any) => ix.programId === PUMP_FUN_PROGRAM_ID_STRING && 
               (ix.name === "create" || ix.name === "createV2")
);
```

### 4. Update IDL

Download the latest IDL from:
```
https://raw.githubusercontent.com/pump-fun/pump-public-docs/main/idl/pump.json
```

### 5. Decode Token-2022 Instructions

Add support for decoding Token-2022 program instructions in addition to legacy token program.

---

## Verification

After implementing fixes, run the stream for 10 minutes and verify:
- Token count should match PumpPortal websocket (~130+ in 10 min)
- Both `create` (legacy) and `createV2` (Token-2022) transactions are detected
- Token mint addresses are correctly extracted

---

## Changes Made

### TypeScript Implementation (`PumpFun/Typescript/stream-pump-fun-new-minted-tokens/`)

1. **`index.ts`** (Lines 25-31, 122-130):
   - Added `TOKEN_2022_PROGRAM_ID` constant
   - Added `CREATE_DISCRIMINATOR` and `CREATE_V2_DISCRIMINATOR` constants
   - Updated instruction detection to check for both `create` AND `createV2`

2. **`idls/pump_0.1.0.json`** (Lines 1602-1702):
   - Added `create_v2` instruction definition with Token-2022 accounts

### Rust Implementation (`PumpFun/Rust/stream-pump-fun-new-minted-tokens/`)

1. **`src/main.rs`** (Line 35):
   - Added `TOKEN_2022_PROGRAM_ID` constant

2. **`src/processor/core.rs`** (Lines 20, 30-31, 46):
   - Added `TOKEN_2022_PROGRAM_ID` import and field in `TransactionProcessor`

3. **`src/processor/decoder.rs`** (Lines 48-50):
   - Added Token-2022 instruction decoding (same format as legacy)

4. **`src/processor/parser.rs`** (Lines 62-66):
   - Updated `pump_amm_formatter` to detect both `create` and `createV2`

5. **`parsers/pump_interface/src/instructions.rs`** (Lines 26, 56, 102-105, 2301-2321):
   - Added `CreateV2` enum variant
   - Added `CREATE_V2_IX_DISCM` discriminator: `[214,144,76,236,95,139,49,180]`
   - Added `CreateV2IxArgs` struct with `is_mayhem_mode` field

6. **`idls/pump_0.1.0.json`** (Lines 2018-2118):
   - Added `create_v2` instruction definition

---

## References

- [PumpFun Public Docs](https://github.com/pump-fun/pump-public-docs)
- [PumpFun IDL (Latest)](https://github.com/pump-fun/pump-public-docs/blob/main/idl/pump.json)
- [Breaking Change Announcement](https://github.com/pump-fun/pump-public-docs#readme)
- [Token-2022 Program](https://spl.solana.com/token-2022)

---

## Timeline

- **October 17, 2025**: Initial upgrades to bonding curve and pump swap contracts
- **November 11, 2025 12:00 UTC**: `create_v2` enabled, Token-2022 becomes default
- **Future (TBD)**: Legacy `create` instruction will be deprecated
