# internal/vertical

Recommends CPU and memory from high-percentile CPU, memory peak, throttling and OOM kills, and plans the resize once an operator approves it. Nothing is applied automatically. The measurements are in `internal/master/usagehistory.go`. The resize plan (`plan.go`) is not in use.

## Key files

- `recommend.go` — recommendation
- `plan.go` — resize plan
- `board.go` — recommendation board

## Test

```sh
go test ./internal/vertical
```
