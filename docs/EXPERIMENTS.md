# Week 2 ARQ experiments

## Reproduce

Install the project and development requirements, then run from the repository root.

```text
python -m pip install -e .
python -m pip install -r requirements-dev.txt
python -m experiments.week2_arq_compare
python -m experiments.week2_realtime
python -m experiments.week2_queue_check
python -m experiments.week2_timing_check
```

The virtual grid is resumable. Existing parameter combinations in the output CSV are skipped. Delete or choose a different `--out` path to repeat them. The real-time check uses local UDP sockets and takes considerably longer. The virtual grid can also be split with `--arq` and separate `--out` paths, then combined with `--merge`.

## Method

The virtual grid uses a 10 MiB file, 20 Mbps per direction, a 64 KiB queue, RTTs of 20, 50 and 200 ms, independent packet loss of 0, 1, 2, 5, 10 and 20%, and seeds 1 through 5. The file contents, session ID and directional link randomness are seeded. GBN and SR use a 64-chunk window. Each transfer verifies the received SHA-256 digest. The real-time subset uses 2 MiB, RTT 50 ms, loss 0, 2 and 5%, and seeds 1 and 2 through the local UDP proxy.

Elapsed time spans HELLO through FIN_ACK. Goodput is file bytes divided by elapsed seconds, expressed in decimal MB/s. Retransmission ratio is data retransmissions divided by unique chunks. Wire overhead is forward plus reverse protocol bytes divided by file bytes, including headers and control packets. Virtual wire counts include attempted packets dropped by the emulator. A real sender can only count reverse datagrams it receives. SRTT and RTO means use valid RTT samples, excluding retransmitted chunks. Trace CSVs sample the current state every 50 ms.

Virtual time omits CPU, OS scheduling and physical I/O cost. Real-time proxy measurements include these costs and timer granularity. The emulator is a model of a single transfer and does not represent competing traffic. Results are local measurements, not hardware Wi-Fi benchmarks.

## Virtual results

The CSV contains 270 runs, of which 267 verified. Three Stop-and-Wait runs at 20% loss, seed 2, reached the retry limit at the same chunk for all three RTTs. Failed runs are retained and excluded from plotted goodput means.

At RTT 50 ms, mean verified goodput in MB/s was

| Loss | Stop-and-Wait | Go-Back-N | Selective Repeat |
|---|---:|---:|---:|
| 5% | 0.017677 | 0.003692 | 0.551797 |
| 10% | 0.013674 | 0.001837 | 0.341039 |
| 20% | 0.003959 | 0.000815 | 0.096374 |

The expected GBN-over-Stop-and-Wait ordering did not hold. A 64-chunk burst contains 66,688 protocol bytes, exceeding the 65,536-byte queue. GBN discards later chunks after a gap and retransmits the outstanding window. The separate queue check measures tail drops and compares smaller windows and larger queues. Even without random loss, the 64-chunk GBN window incurred queue drops in that check. At 5% loss, increasing the queue alone still leaves GBN vulnerable to random gaps. See `experiments/results/week2_queue_check.csv`.

The zero-loss sanity bounds held across verified runs. The largest observed goodput divided by `min(bandwidth, window × chunk_size / RTT)` was 0.998 for Stop-and-Wait and 0.973 for Selective Repeat. At 50 ms and zero loss, Stop-and-Wait averaged 0.0203 MB/s against a 0.02048 MB/s chunk/RTT estimate.

## Real-time proxy comparison

Means of the two measured seeds, in decimal MB/s

| ARQ | Loss | Virtual | Real-time proxy |
|---|---:|---:|---:|
| SAW | 0% | 0.0203 | 0.0157 |
| SAW | 2% | 0.0193 | 0.0143 |
| SAW | 5% | 0.0163 | 0.0118 |
| GBN | 0% | 0.0147 | 0.8037 |
| GBN | 2% | 0.0082 | 0.0099 |
| GBN | 5% | 0.0038 | 0.0030 |
| SR | 0% | 1.1381 | 0.8817 |
| SR | 2% | 0.7613 | 0.6475 |
| SR | 5% | 0.2828 | 0.4432 |

All 18 real-time transfers verified. Agreement within 20% was not consistently achieved. In particular, the virtual sender submits a whole window at one virtual instant, while the real sender reads chunks through the thread executor and the OS schedules socket operations. The timing check measured a 47 ms first GBN burst at zero loss in its 256 KiB real transfer, with zero proxy drops. The virtual queue check recorded 32 tail drops at zero loss for its 1 MiB transfer. These measurements explain the large zero-loss GBN discrepancy and show why the virtual grid should not be used to predict wall-clock throughput.

The short timing check also measured a 54.7 ms real SRTT for zero-loss Stop-and-Wait versus 50.4 ms virtually. The real-time subset has only two seeds, and packet arrival and loss decisions can diverge as scheduling changes. The SR 5% results varied substantially between seeds. Both environments ranked SR above SAW above GBN at 5% loss in this subset. See the individual rows in `week2_realtime.csv` and `week2_timing_check.csv`.

## Week 3 harness

Run the supported baseline grids from the repository root.

```text
python experiments/run_all.py --scenarios experiments/scenarios.yaml --out experiments/results/week3.csv
```

The command appends results sequentially, skips existing run IDs, and writes PNGs to `experiments/plots/week3` and the summary to `experiments/results/summary.md`. Each cell uses at least five seeds. Goodput means and sample standard deviations use verified runs only. Success rate includes all attempted runs in the denominator. An interrupted run can be resumed with the same command.

The default grids use the fixed window without FEC. Delay-based and FEC configurations require their respective later tasks. The harness records unavailable combinations with `completed=False`, `verified=False` and an error. Use a new output path when rerunning those combinations after implementation. The CSV includes the current Git HEAD, Python version and UTC timestamp. Uncommitted changes are not represented by the commit hash.

## Reno-like (UDP)

Reno-like (UDP) runs on Selective Repeat. Its window is capped at 64 chunks, about 64 KiB per RTT. It is a simplified congestion controller for the UDP protocol. The cap and the emulated 64 KiB queue affect the comparison.

```text
python experiments/run_all.py --scenarios experiments/reno_scenarios.yaml --out experiments/results/reno.csv --no-plots
python experiments/plot.py --csv experiments/results/reno.csv --plots experiments/plots/reno --summary experiments/results/reno_summary.md
python -m experiments.reno_trace
```

The 2 MiB, 20 Mbps, 50 ms RTT virtual sweep verified all 40 runs. Mean goodput across five seeds in MB/s was

| Loss | Fixed | Reno-like (UDP) |
|---|---:|---:|
| 0% | 1.1381 | 0.5987 |
| 1% | 0.8379 | 0.1727 |
| 5% | 0.4166 | 0.0864 |
| 10% | 0.3846 | 0.0541 |

The window trace uses 1% loss and 200 ms RTT. See `experiments/plots/reno/window.png` and its accompanying CSV.
