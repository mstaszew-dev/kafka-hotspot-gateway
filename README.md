# kafka-hotspot-gateway

A Linux laptop shares its internet as a Wi-Fi hotspot.
Every client packet goes through Apache Kafka.
Kafka is the queue. It is stock Apache Kafka, with no patch and no plugin.
A small Haskell relay does the speed limit and the repeat guard.

This is an experiment. It is not a product.

## Flow

```
client -> hotspot -> TUN pppin<N> -> relay -> Kafka topic -> relay -> TUN pppout<N> -> internet
internet -> TUN pppout<N> -> relay -> Kafka topic -> relay -> TUN pppin<N> -> hotspot -> client
```

- The kernel only hands packets to a TUN device and takes them back.
- One relay per client (Haskell). `<N>` is the last number of the client address.
- One topic per client, direction and protocol: `client<N>_<up|down>_<proto>`.
- One Kafka broker on `127.0.0.1`: the official native binary (no JVM at run time).

## What the relay does

- Speed limit per client: 32,000 bytes/s up, 64,000 bytes/s down.
  It waits before it writes a packet to Kafka.
  The two numbers are in `deploy/ap-relay@.service`.
- Ping and small packets (up to 200 bytes) have a fast lane.
  They still count against the client limit.
- Repeat guard: the relay does not write the same Kafka record to the network twice.
- A packet older than 1 second is dropped.
- Counters per topic in `/var/lib/ap-relay/stats-*.json`.

## Folders

| Folder | Content |
|---|---|
| `relay/` | packet relay (Haskell) |
| `dafny/` | proofs |
| `monitor/` | web page with charts per protocol |
| `deploy/` | example service files, broker config, network script |

## Proofs

```
dafny verify dafny/*.dfy
```

`TokenBucket.dfy`, `RepeatGuard.dfy` and `RelayFlow.dfy` are hand-written models of the relay.
They prove the design. They do not prove that the code matches the model.

## Build

You need: Linux, GHC with cabal, librdkafka.

```bash
cd relay && cabal build && cabal test
```

Kafka is not built. Copy the native binary out of the official image:

```bash
id=$(docker create apache/kafka-native:4.4.0)
docker cp "$id":/opt/kafka/kafka.Kafka .
docker rm "$id"
```

## Install

You need a working hotspot with NAT first. This repo does not set that up.

1. Put `kafka.Kafka` in `/opt/kafka-native/`.
   Put `deploy/server.properties` and `log4j2.yaml` (from the Kafka 4.4.0 download) in `/opt/kafka-native/config/`.
2. Make a `kafka` user. Format the data folder once with `kafka-storage.sh` from the Kafka download.
3. Put `ap-relay` in `/usr/local/bin/` and `deploy/ap-net.sh` in `/usr/local/sbin/`.
   Set `UP`, `AP` and `NET` at the top of the script.
4. Copy the service files to `/etc/systemd/system/`.
5. Run `ap-net.sh enable` at boot.
6. For each client, start `ap-relay@<N>`. Something of yours must do this when a client joins.
7. Charts: put `monitor/serve.py` and `monitor/index.html` in `/opt/ap-monitor/`,
   enable `ap-monitor.service`, open `http://127.0.0.1:8099/`.

## Measured

On one laptop, with test packets that went through the TUN devices (no Wi-Fi):

- upload 255 kbit/s, download 512 kbit/s (at the limit)
- small probe packets during the flood: all 48 arrived, median about 12 ms, worst 186 ms
- average time from Kafka record to network write, all packets: about 25 ms

With a real Wi-Fi client (real TCP):

- download 1.5 MB: 484 kbit/s (limit 512)
- upload 0.75 MB: 241 kbit/s (limit 256)

Repeat guard on the live system (test client, relay killed 3 times):

- 33 records came again after the last restart; all were skipped
- no packet was written twice

## Known limits

- The broker has no login. It must listen on `127.0.0.1` only.
- If the relay dies between a write and saving its mark, that packet can be sent again.
- The speed limit and the repeat guard are in the relay. Kafka itself limits nothing.
- Real TCP speed with many clients and a real reboot are not tested.

## License

MIT. See `LICENSE`.
