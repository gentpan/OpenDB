"""Interrupt real transactions with SIGKILL and verify acknowledged commit prefixes.

Usage: cargo build -p opendb --example crash_workload
       python3 tests/recovery/random_crash.py --rounds 20 --seed 20261111

The seed reproduces kill-delay choices, not exact OS scheduling or write cut points.
"""
import argparse
import pathlib
import random
import select
import signal
import subprocess
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument("--seed", type=int, default=20261111)
    parser.add_argument("--profile", choices=("debug", "release"), default="debug")
    args = parser.parse_args()
    if not 1 <= args.rounds <= 1000:
        parser.error("rounds must be 1..1000")
    workload = ROOT / "target" / args.profile / "examples" / "crash_workload"
    rng = random.Random(args.seed)
    recovered_unacknowledged = 0
    total_commits = 0
    killed = 0
    with tempfile.TemporaryDirectory(prefix="opendb-random-crash-") as folder:
        for number in range(args.rounds):
            path = pathlib.Path(folder) / f"round-{number}.odb"
            batch = rng.choice((8, 32, 64, 128))
            delay = rng.uniform(0.002, 0.065)
            child = subprocess.Popen([str(workload), "produce", str(path), str(batch)],
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                readable, _, _ = select.select([child.stdout], [], [], 30)
                if not readable:
                    raise TimeoutError("producer did not become ready within 30 seconds")
                ready = child.stdout.readline()
                if ready != "READY\n":
                    output, error = child.communicate(timeout=10)
                    raise AssertionError(("producer failed before READY", ready, output, error))
                time.sleep(delay)
                if child.poll() is None:
                    child.send_signal(signal.SIGKILL)
                    killed += 1
                output, error = child.communicate(timeout=10)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.communicate(timeout=10)
            assert child.returncode in (0, -signal.SIGKILL), (number, child.returncode, error)
            acknowledgments = []
            for line in output.splitlines(keepends=True):
                if line.endswith("\n"):
                    words = line.split()
                    assert len(words) == 2 and words[0] == "ACK", (number, line)
                    acknowledgments.append(int(words[1]))
            assert acknowledgments == list(range(1, len(acknowledgments) + 1))
            acknowledged = len(acknowledgments)
            verified = subprocess.run([str(workload), "verify", str(path), str(batch)],
                                      capture_output=True, text=True, timeout=30)
            assert verified.returncode == 0, (number, args.seed, delay, acknowledged, verified.stdout, verified.stderr)
            words = verified.stdout.split()
            assert len(words) == 3 and words[0] == "STATE", verified.stdout
            committed, events = map(int, words[1:])
            assert events == committed * batch
            # A commit may be durable before its ACK is emitted; never accept lost
            # acknowledgments or a partially committed transaction.
            assert acknowledged <= committed <= acknowledged + 1, (number, acknowledged, committed)
            recovered_unacknowledged += committed - acknowledged
            total_commits += committed
    print(f"PASS: {args.rounds} rounds; {killed} SIGKILLs; seed={args.seed}; "
          f"{total_commits} recovered commits; {recovered_unacknowledged} durable commits without ACK; "
          "heap/index/summary/column atomicity verified")

if __name__ == "__main__":
    main()
