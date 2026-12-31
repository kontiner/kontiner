# Failure tests

What a cluster does when something breaks, tested on real machines. `go test ./internal/scenario` checks the same rules without hosts, but not runc, Traefik, etcd, and the network. Run these before a release that changes one of them. The last results are in the [plan](../PLAN.md#reliability).

Never run them on a cluster that someone depends on.

## Prepare

- Two workers (`w1`, `w2`) are enough. The master may share a host with `w1`.
- [Traefik on both](networking.md#an-entrance-that-survives-a-lost-node).
- `shop`: a workload without volumes, 4 replicas, an HTTP `readiness` check, and an Ingress. The application should answer with its host name, and let you make the readiness check fail.
- `st`: a workload with one replica and a volume on `w2`.
- A load generator outside the cluster that opens a new connection for each request, about 40 a second, and records the time, the status, and the host name of each answer.

## 1. Load balancing

1. Send load to each node. Every replica answers, also those on the other node.
2. Make the readiness check of one replica fail. Within 15 seconds it gets no more requests, and no request fails.
3. Make it pass again. The replica gets requests again.
4. Make it fail on all replicas. Traefik answers 503 at once, without a timeout.

## 2. A lost worker

1. With load on `w1`, take the network of `w2` down (`ip link set <interface> down` on its console). Do not power it off.
2. After 30 seconds `kt get nodes` shows `NotReady`, and the replicas of `shop` are replaced on `w1`. `st` is not: its instance still runs on `w2`. From then on no request fails.
3. Run `kt node fence w2`, and bring the network back. `w2` stops all its instances and gets no new ones. It has the routes to the other workers again (`ip route show proto 201`).
4. `kt node unfence w2 --method stop --instances none --volumes none` is refused, because it does not prove that `st` stopped.
5. `kt node unfence w2 --method stop --all`, then `kt node uncordon w2`. `st` comes back on `w2` as a new instance, and requests through `w2` reach the replicas on `w1`.

**Fails if** `st` ever runs twice, or if something needs a restart of the worker to recover.

### With a standby copy

1. Name `w1` as the standby of the volume of `st`, write a file, and wait until `kt get vol` shows a newer copy.
2. Take the network of `w2` down, and write to the file on `w2`.
3. After 30 seconds, `kt node failover w2` shows the age of the copy. With `--method stop`, `st` starts on `w1` with the file as it was in the copy.
4. Bring the network back. `w2` stops its old instance. After `kt node unfence w2 --method stop --all` and `kt node uncordon w2` it deletes its old volume, and `kt get vol` shows `w2` as the standby.

With `failover: automatic`, and `kt get vol` showing `automatic failover`:

1. Stop only the master for a minute: `st` keeps running.
2. Cut `w2` off from everything. After about 20 seconds its log says `guard: stopping`, and after about 90 seconds `st` is ready on `w1`. When the network is back, `w2` becomes the standby by itself.
3. Move `st` back to `w2`, then hang its agent with `systemctl kill -s STOP kontiner-worker`. The machine restarts within 15 seconds, and `st` starts on `w1`. **This restarts the machine:** use a test VM.

## 3. Disk pressure

1. Run a Box with an image from a registry on `w2`, and delete the Box. The image stays in the cache.
2. Fill the data filesystem of `w2` until less is free than the [limit](setup-worker.md#when-the-disk-fills-up): `fallocate -l <size> /var/lib/kontiner/fill`.
3. `kt get nodes` shows `diskPressure`. The unused image is removed, and those of running instances stay.
4. Scale `shop` up: no new replica on `w2`. Restart `st`: it comes back on `w2`, where its volume is.
5. Delete the file. The pressure ends within a minute, and `w2` gets new replicas.

## 4. A lost control plane

1. With load on both nodes, kill the master process. `kt` fails at once with a clear error, and requests are still answered.
2. With the master still down, take the network of `w2` down for two seconds. The routes between the workers come back without the master.
3. Start the master. Both nodes are `Ready` within seconds, and `kt get instances` shows the same instances as before.

To lose the master's host as well, follow [Rebuild the master](backup.md#rebuild-the-master).
