# internal/enroll

Issues and redeems one-time worker enrollment tokens. They are in the control-plane state, with their secrets hashed. Redeeming is a compare-and-swap, so a token works once even with several masters.

## Key files

- `enroll.go` — token store

## Test

```sh
go test ./internal/enroll
```
