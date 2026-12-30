# Kontiner tasks

[Roadmap](ROADMAP.md) · [Design and priorities](PLAN.md)

## In progress · [CLAUDE] Kontiner · Keep Ingress traffic flowing during updates

A client should be able to send requests throughout a single-replica update.
The old instance must keep serving while Traefik still routes requests to it.
See the [rollout design](PLAN.md#updates-without-failed-requests).

### Reproduce the failure

- [x] Exercise a single replica with a readiness check and no volumes through HTTPS Ingress. Keep the [Traefik regression test](internal/agent/rollout_traefik_test.go) in the repository.

On 30 December 2026, all 24 baseline rollouts had failed requests. The gaps
lasted 0.14 to 4.9 seconds. Keeping the old instance alive for seven seconds
prevented failures in all 12 control runs. The control established the cause.
The fix should wait for route confirmation instead of sleeping for seven seconds.

### Implement the handoff

- [x] Once the replacement is ready, remove the old instance from the desired routes. Keep it reachable and record the route generation.
- [x] Stop the old instance as soon as Traefik confirms that generation or a newer one. An earlier confirmation must leave it running.
- [x] After 15 seconds without confirmation, continue the operation and record the timeout reason. Requests can still fail in this case.
- [x] Skip the wait when there is no Ingress. For a volume with a single writer, stop the old writer before starting its replacement.
- [x] Cover updates, restarts, rollbacks, drains, scale-downs and `kt delete instance`. When removing the last replica, verify route withdrawal before stopping it.

### Verify the fix

- [x] Run the master tests for route confirmation, timeout, reachability and workloads without Ingress.
- [x] Repeat the baseline scenario with Docker running. Confirm the smoke test runs, reaches the replacement and reports zero failed requests on every rollout.
- [x] Document the timeout and single-writer exception.
- [ ] Test on two nodes with real containers, and with requests that take long.
- [ ] Merge the fix with its tests and documentation.

On 30 December 2026, none of 24 rollouts with the fix had a failed request.
The old instance stopped within about 0.1 seconds after Traefik loaded the new route.

```sh
go test ./internal/master
KONTINER_TRAEFIK_SMOKE=1 go test ./internal/agent -run '^TestRolloutBehindTraefikSmoke$' -count=1 -v
```

The smoke test uses real Traefik and HTTP servers for the application.
It does not cover cross-node container traffic or long-lived requests.

## Follow-up decisions

`stopTimeout` sets the shutdown grace period per workload, and `kt apply`
warns when a workload behind an Ingress has no readiness check
([how](docs/deploy-box.md#how-a-rollout-works)). The grace period, 10 seconds
by default, is separate from the 15-second route confirmation timeout.

Before choosing defaults for [Box resource limits](PLAN.md#resource-limits-per-box),
measure snapshot overhead with Btrfs quotas enabled and disabled. Include
the proposed 30-second standby snapshot interval in that comparison.
