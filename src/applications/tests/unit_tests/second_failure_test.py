#!/usr/bin/env python3
"""Make a second member fail at each step of a view change, on one host.

Usage: second_failure_test.py path/to/second_failure_test

Five members append to one persistent object. One is killed. Another is killed, or
frozen, when it reaches a chosen step of the view change that follows. The other
three must go on by themselves. They must agree on the order of all updates, and no
update that a survivor was told is durable may be missing.
"""
from pathlib import Path
import random
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest

STEPS = ["wedged", "terminating", "received", "promised", "proposing", "proposed", "echoed", "decided",
         "delivered", "finishing", "connected", "transferred", "rebuilt", "installed"]
LEADER_ONLY = {"promised", "proposing", "proposed"}
MEMBERS = 5
CONFIG = """[DERECHO]
local_id = {id}
local_ip = 127.0.0.1
contact_ip = 127.0.0.1
contact_port = {contact}
gms_port = {ports[0]}
state_transfer_port = {ports[1]}
sst_port = {ports[2]}
rdmc_port = {ports[3]}
external_port = {ports[4]}
heartbeat_ms = 50
disable_partitioning_safety = false
[SUBGROUP/DEFAULT]
max_payload_size = 8192
max_smc_payload_size = 1024
window_size = 16
[RDMA]
provider = tcp
domain = lo
[PERS]
file_path = .plog
max_log_entry = 65536
max_data_size = 134217728
reset = true
[LOGGER]
default_log_level = warn
"""


def free_ports(count):
    """Avoids the ports that the system gives to outgoing connections, which could take one first."""
    ports = []
    while len(ports) < count:
        port = random.randrange(10000, 32000)
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                continue
        if port not in ports:
            ports.append(port)
    return ports

class SecondFailure(unittest.TestCase):
    def fail_twice(self, victim, step, action):
        with tempfile.TemporaryDirectory() as root:
            self.paths = [Path(root) / str(i) for i in range(MEMBERS)]
            ports = free_ports(5 * MEMBERS)
            nodes = []
            for i, path in enumerate(self.paths):
                path.mkdir()
                (path / "derecho.cfg").write_text(CONFIG.format(id=i, contact=ports[0], ports=ports[5 * i:]))
                with (path / "output").open("w") as output:
                    nodes.append(subprocess.Popen([program], cwd=path, stdout=output, stderr=output))
                # Members are ranked in the order in which they join.
                time.sleep(.2)
            try:
                self.until(lambda: all(self.progress(i) >= 3 for i in range(MEMBERS)))
                (self.paths[victim] / "armed").write_text(f"{step}\n{action}\n")
                (self.paths[victim] / "armed").rename(self.paths[victim] / "fault")
                nodes[-1].kill()
                self.until((self.paths[victim] / "fault-reached").exists)
                live = [i for i in range(MEMBERS - 1) if i != victim]
                before = {i: self.progress(i) for i in live}
                self.until(lambda: all(self.progress(i) >= before[i] + 10 for i in live))
                for i in live:
                    (self.paths[i] / "finish").touch()
                self.until(lambda: all(nodes[i].poll() is not None for i in live))
                self.assertEqual([nodes[i].returncode for i in live], [0] * len(live), self.outputs())
                results = {(self.paths[i] / "result").read_text() for i in live}
                self.assertEqual(len(results), 1, "survivors disagree")
                applied = list(map(int, results.pop().split()))[2:]
                for i in range(MEMBERS):
                    self.assertGreaterEqual(applied[i], self.progress(i), f"a durable update from {i} was lost")
            finally:
                for node in nodes:
                    if node.poll() is None:
                        node.send_signal(signal.SIGKILL)
                    node.wait()

    def progress(self, member):
        try:
            text = (self.paths[member] / "acknowledged").read_text()
        except FileNotFoundError:
            return 0
        return int(text[:text.rfind("\n")].split("\n")[-1]) if "\n" in text else 0

    def outputs(self):
        return "\n".join(f"{path.name}: {(path / 'output').read_text()[-600:]}" for path in self.paths)

    def until(self, condition):
        deadline = time.monotonic() + 40
        while not condition():
            self.assertLess(time.monotonic(), deadline, self.outputs())
            time.sleep(.01)


def add(name, *arguments):
    setattr(SecondFailure, "test_" + name.replace(" ", "_"), lambda self: self.fail_twice(*arguments))


for step in STEPS:
    if step != "echoed":  # the leader's own proposal is its echo
        add(f"leader dies {step}", 0, step, "kill")
    if step not in LEADER_ONLY:
        add(f"follower dies {step}", 2, step, "kill")
for step in ("received", "decided", "rebuilt"):
    add(f"leader stops {step}", 0, step, "stop")

if __name__ == "__main__":
    program = str(Path(sys.argv.pop(1)).resolve())
    unittest.main()