# internal/volume

Named persistent volumes on a worker, each a Btrfs subvolume with owner and generation metadata. Covers reservation, restore, Btrfs replication and moving volumes between nodes.

## Key files

- `volume.go` — volume model
- `reservation.go` — single-writer reservations
- `move.go, moveop.go` — moves between nodes
- `btrfsrepl.go` — Btrfs send/receive
- `standby.go` — a read-only copy on a second node, kept up to date with only the changes
- `restore.go` — a new volume from a backup (`internal/backup`)
- `reconcile.go` — reconcile on startup

## Test

```sh
go test ./internal/volume
```
