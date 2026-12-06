"""SIGKILL native SQL metadata/DDL/watermark commits; synthetic temporary files."""
import argparse
import pathlib
import random
import signal
import subprocess
import tempfile
import time


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('writer', type=pathlib.Path)
    p.add_argument('--rounds', type=int, default=10)
    args = p.parse_args()
    rng = random.Random(20261204)
    with tempfile.TemporaryDirectory(prefix='opendb-schema-crash-') as folder:
        for index in range(args.rounds):
            path = pathlib.Path(folder) / f'{index}.odb'
            child = subprocess.Popen([str(args.writer.resolve()), 'produce', str(path)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                assert child.stdout.readline().strip() == 'READY'
                target = rng.randrange(1, 15)
                ack = 0
                while ack < target:
                    line = child.stdout.readline().strip()
                    assert line.startswith('COMMIT '), (line, child.poll())
                    ack = int(line.split()[1])
                time.sleep(rng.randrange(7) / 1000)
                child.send_signal(signal.SIGKILL)
                _, error = child.communicate(timeout=30)
                assert child.returncode == -signal.SIGKILL, (child.returncode, error)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.communicate(timeout=30)
            result = subprocess.run([str(args.writer.resolve()), 'verify', str(path), str(ack)], capture_output=True, text=True, timeout=60, check=True)
            assert result.stdout.startswith('PASS '), result
            print('PASS round', index + 1, 'acknowledged', ack, 'recovered', result.stdout.strip().split()[1])
    print('PASS', args.rounds, 'SIGKILL SQL metadata/DDL/row/watermark/constraint recovery rounds; not a hardware power-loss test')


if __name__ == '__main__':
    main()
