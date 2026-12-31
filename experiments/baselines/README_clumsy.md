# Real TCP and clumsy measurements

The TCP baseline uses operating-system TCP and verifies the received file with SHA-256. Run the server and client in separate terminals from the repository root.

```powershell
python experiments/baselines/tcp_real.py server --port 9100 --out recv_tcp
python experiments/baselines/tcp_real.py client sample.bin --to 127.0.0.1:9100
```

The server accepts one transfer by default. Use `--count 5` for five transfers. The client prints one CSV row containing file bytes, elapsed seconds, decimal MB/s and verification status. Timing includes connection establishment and the receiver's verification acknowledgement. The source hash is computed before timing starts. The server saves verified files under unique names.

## Windows impairment procedure

1. Install clumsy from the [project site](https://jagt.github.io/clumsy/) and review its [README](https://github.com/jagt/clumsy) and [command-line documentation](https://github.com/jagt/clumsy/wiki/Command-Line-Arguments) for the version you installed. Run it as Administrator so its WinDivert driver can start. Use a test machine and stop clumsy after measuring.
2. Restrict the filter to the test traffic. For loopback, a filter to check in your installed version is

   ```text
   (ip.SrcAddr == 127.0.0.1 or ip.DstAddr == 127.0.0.1) and ((tcp and (tcp.SrcPort == 9100 or tcp.DstPort == 9100)) or (udp and (udp.SrcPort == 9000 or udp.DstPort == 9000)))
   ```

   Confirm the installed version supports loopback impairment and that the filter matches the intended traffic. For LAN tests, use the test hosts' addresses instead.
3. Set Drop to the chosen loss percentage and Lag to the chosen delay in milliseconds. Enable the relevant directions consistently. If your build supports bandwidth throttling, record that setting too. Start with an unimpeded setting and verify the filter and settings before collecting data.
4. Run the TCP commands above five times per setting. Run LossyLink five times with the same file and unchanged clumsy settings. Start its receiver and sender in separate terminals.

   ```powershell
   python -m lossylink recv --port 9000 --out recv_udp
   python -m lossylink send sample.bin --to 127.0.0.1:9000 --arq sr --cc fixed --window 64
   ```

   Restart the one-transfer UDP receiver for each run. Record the protocol, settings, repeat number, bytes, elapsed time, goodput and verification outcome.
5. Record the Windows version using `winver` and the TCP congestion settings using `netsh int tcp show global`. Record the effective congestion algorithm if available on the test machine, along with the clumsy version and filter.
6. Write measured rows to `experiments/results/real_hardware.csv` with `mode=real_clumsy`. Keep TCP and LossyLink identified separately. Preserve failed verification results and exclude them from goodput averages. Keep these rows separate from virtual and proxy results.

The clumsy procedure requires a Windows machine with clumsy installed. No clumsy measurements are included here.
