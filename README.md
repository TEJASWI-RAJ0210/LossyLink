# LossyLink

LossyLink transfers files over UDP on unreliable local networks. The Week 1 CLI supports reliable Stop-and-Wait delivery with CRC-32 packet checks and SHA-256 file verification.

Install in a Python 3.11+ virtual environment with `python -m pip install -e .`.

Run the receiver, then send a file from another terminal:

```powershell
python -m lossylink recv --port 9000 --out received
python -m lossylink send sample.bin --to 127.0.0.1:9000 --drop 0.05 --seed 42
```
```Soumya Run This:
.\.venv\Scripts\python.exe -m lossylink recv --port 9000 --out received
.\.venv\Scripts\python.exe scripts\make_testfile.py --size 1MB --seed 42 --out sample.bin
.\.venv\Scripts\python.exe -m lossylink send sample.bin --to 127.0.0.1:9000 --drop 0.05 --seed 42
``` 

## Real-time UDP proxy

Start a receiver on port 9000, then run the proxy in another terminal:

```powershell
python -m lossylink emu --listen 9001 --target 127.0.0.1:9000 --profile bad_hotspot --seed 7
```

Send to the proxy's port 9001. The proxy applies the selected impairment profile in both directions and runs until interrupted with Ctrl+C.
