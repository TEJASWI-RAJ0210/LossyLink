# Week 3 experiment summary

Goodput averages exclude unverified runs. SD is the sample standard deviation.

Reno-like (UDP) is capped at 64 chunks, about 64 KiB per RTT.

| ARQ | CC | W | FEC | Loss % | RTT ms | Mbps | KiB queue | Bytes | Seeds | Verified | Success | Goodput MB/s | SD |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sr | fixed | 64 | 0 | 0.0 | 50.0 | 20.0 | 64 | 2097152 | 5 | 5 | 100.0% | 1.138129 | 0.000000 |
| sr | fixed | 64 | 0 | 1.0 | 50.0 | 20.0 | 64 | 2097152 | 5 | 5 | 100.0% | 0.837869 | 0.032935 |
| sr | fixed | 64 | 0 | 10.0 | 50.0 | 20.0 | 64 | 2097152 | 5 | 5 | 100.0% | 0.384583 | 0.200941 |
| sr | fixed | 64 | 0 | 5.0 | 50.0 | 20.0 | 64 | 2097152 | 5 | 5 | 100.0% | 0.416606 | 0.208701 |
| sr | Reno-like (UDP) | 64 | 0 | 0.0 | 50.0 | 20.0 | 64 | 2097152 | 5 | 5 | 100.0% | 0.598718 | 0.000000 |
| sr | Reno-like (UDP) | 64 | 0 | 1.0 | 50.0 | 20.0 | 64 | 2097152 | 5 | 5 | 100.0% | 0.172727 | 0.009026 |
| sr | Reno-like (UDP) | 64 | 0 | 10.0 | 50.0 | 20.0 | 64 | 2097152 | 5 | 5 | 100.0% | 0.054065 | 0.001827 |
| sr | Reno-like (UDP) | 64 | 0 | 5.0 | 50.0 | 20.0 | 64 | 2097152 | 5 | 5 | 100.0% | 0.086428 | 0.003271 |
