"""Kill CAT5 updates, refreshes, commits and checkpoints; retain every ACK oracle.

Phase gates select a code region; scheduling may let it finish before SIGKILL.
This is process-interruption testing, not hardware power-loss simulation.
"""
import argparse
import hashlib
import json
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
    parser.add_argument('--profile', choices=['debug', 'release'], default='debug')
    parser.add_argument('--rounds', type=int, default=30)
    parser.add_argument('--seed', type=int, default=20261113)
    parser.add_argument('--output', type=pathlib.Path, required=True)
    args = parser.parse_args()
    if args.output.exists() or args.rounds < 5:
        parser.error('use a new output path and at least five rounds')
    binary = ROOT / 'target' / args.profile / 'examples/overlay_crash'
    report = {'seed': args.seed, 'profile': args.profile,
              'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
              'script_sha256': hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest(),
              'samples': [], 'passed': False}
    rng = random.Random(args.seed)
    phases = ['mutate', 'refresh', 'commit', 'after_ack', 'checkpoint']
    with tempfile.TemporaryDirectory(prefix='opendb-overlay-crash-') as folder:
        for number in range(args.rounds):
            path = pathlib.Path(folder) / f'{number}.odb'
            subprocess.run([binary, 'init', path], check=True, capture_output=True, timeout=30)
            target = phases[number % len(phases)]
            target_txn = 3 if target == 'refresh' else 4
            # Alternate exact phase-boundary kills with short randomized windows.
            delay = 0 if number % 2 == 0 else rng.uniform(0.0001, 0.004)
            child = subprocess.Popen([binary, 'produce', path], stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0)
            acknowledgments = []
            transcript = []
            try:
                while True:
                    readable, _, _ = select.select([child.stdout], [], [], 30)
                    if not readable:
                        raise TimeoutError('phase did not become ready')
                    line = child.stdout.readline().decode().strip()
                    transcript.append(line)
                    words = line.split()
                    if words[:1] == ['ACK']:
                        acknowledgments.append(int(words[1]))
                        continue
                    assert len(words) == 3 and words[0] == 'PHASE', (line, child.poll())
                    if words[1:] == [target, str(target_txn)]:
                        if delay:
                            child.stdin.write(b'go\n')
                            child.stdin.flush()
                            time.sleep(delay)
                        child.send_signal(signal.SIGKILL)
                        break
                    child.stdin.write(b'go\n')
                    child.stdin.flush()
                output, error = child.communicate(timeout=10)
                for line in output.decode().splitlines():
                    transcript.append(line)
                    if line.startswith('ACK '):
                        acknowledgments.append(int(line.split()[1]))
                assert child.returncode == -signal.SIGKILL, (child.returncode, error)
                assert acknowledgments == list(range(1, len(acknowledgments) + 1))
                verified = subprocess.run([binary, 'verify', path], capture_output=True, text=True, timeout=30)
                assert verified.returncode == 0, (number, target, verified.stdout, verified.stderr)
                state, count = verified.stdout.split()
                assert state == 'STATE'
                count = int(count)
                assert len(acknowledgments) <= count <= len(acknowledgments) + 1
                report['samples'].append({'round': number + 1, 'target': target, 'target_txn': target_txn,
                    'delay_seconds': delay, 'acknowledged': len(acknowledgments), 'recovered': count,
                    'transcript': transcript, 'passed': True})
                args.output.write_text(json.dumps(report, indent=2) + '\n')
            finally:
                if child.poll() is None:
                    child.kill()
                    child.communicate(timeout=10)
    report['passed'] = True
    args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(f'PASS: {args.rounds} SIGKILLs; all five phases; ACK/Heap/PK/CAT5/marker atomicity; two recovery opens')


if __name__ == '__main__':
    main()
