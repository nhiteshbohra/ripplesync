# Data Models (`xrpl_ingest`)

## MongoDB Collections

| Collection | Default Name | Purpose |
|---|---|---|
| Ledgers | `block_number` | Ledger headers (`block_number` unique index); written last as commit marker. |
| Transactions | `transactions` | Normalized XRPL transactions (`hash` unique, `block_number` index). |
| Metadata / Memos | `internal_data` | Transaction metadata & memos (`transaction_hash` unique sparse, `block_number` index). |
| Failed Ledgers | `failed_transactions` | Permanent/retriable ledger failures (`block_number` unique, `reason`, `retry_count`). |
| Control & Progress | `last_processed_block_no` | Leases (`live_tail_owner`, `backfill_owner`), `last_processed_ledger`, `backfill_chunk:*`, `ledger_progress:*`, `recovery_range:*`, `reconciliation_range:*`, `rolling_reconciliation`. |

```mermaid
erDiagram
    BLOCK_NUMBER ||--o{ TRANSACTIONS : contains
    TRANSACTIONS ||--o| INTERNAL_DATA : has_meta
    BLOCK_NUMBER {
        int block_number PK
        string ledger_hash
        string parent_hash
        int close_time
    }
    TRANSACTIONS {
        string hash PK
        int block_number FK
        string TransactionType
        string Account
    }
    INTERNAL_DATA {
        string transaction_hash PK
        int block_number
        object meta
    }
    FAILED_TRANSACTIONS {
        int block_number PK
        string reason
        int retry_count
    }
```
