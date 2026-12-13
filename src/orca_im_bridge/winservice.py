"""Windows Task Scheduler, interactive logon only, least privileges."""

import os
import subprocess
import sys
import time
from pathlib import Path
from xml.etree import ElementTree as ET

from .config import atomic
from .filelock import FileLock
from .launchd import label
from .orca import creation_flags
from .privacy import linked


def command(cfg):
    gui = Path(sys.executable).with_name("pythonw.exe")
    return [
        str(gui) if gui.is_file() else sys.executable,
        "-I",
        "-B",
        "-m",
        "orca_im_bridge",
        cfg["channel"],
        "run",
        "--config",
        str(Path(cfg["data_dir"]) / "config.json"),
    ]


def render(cfg, user):
    task = ET.Element("Task", xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task", version="1.2")

    def field(parent, key, value):
        ET.SubElement(parent, key).text = value

    field(ET.SubElement(task, "RegistrationInfo"), "Description", label(cfg))
    trigger = ET.SubElement(ET.SubElement(task, "Triggers"), "LogonTrigger")
    field(trigger, "UserId", user)
    owner = ET.SubElement(ET.SubElement(task, "Principals"), "Principal", id="Owner")
    for key, value in [("UserId", user), ("LogonType", "InteractiveToken"), ("RunLevel", "LeastPrivilege")]:
        field(owner, key, value)
    settings = ET.SubElement(task, "Settings")
    for key, value in [
        ("MultipleInstancesPolicy", "IgnoreNew"),
        ("DisallowStartIfOnBatteries", "false"),
        ("StopIfGoingOnBatteries", "false"),
        ("ExecutionTimeLimit", "PT0S"),
    ]:
        field(settings, key, value)
    restart = ET.SubElement(settings, "RestartOnFailure")
    field(restart, "Interval", "PT1M")
    field(restart, "Count", "3")
    action = ET.SubElement(ET.SubElement(task, "Actions", Context="Owner"), "Exec")
    exe, *args = command(cfg)
    field(action, "Command", exe)
    field(action, "Arguments", subprocess.list2cmdline(args))
    field(action, "WorkingDirectory", cfg["data_dir"])
    return ET.tostring(task, encoding="utf-16", xml_declaration=True)


def tool(name):
    return str(Path(os.environ["SystemRoot"]) / "System32" / (name + ".exe"))


def run(cfg, action, *args, probe=False):
    return subprocess.run(
        [tool("schtasks"), "/" + action, "/TN", label(cfg), *args],
        creationflags=creation_flags(),
        capture_output=probe,
        check=not probe,
        timeout=30,
    )


def inspect_service(cfg):
    query = run(cfg, "Query", "/XML", probe=True)
    if query.returncode:
        return False
    raw = query.stdout
    if not raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        raw = raw.decode("utf-16-le" if b"\x00" in raw[:12] else "mbcs")
    task = ET.fromstring(raw)
    actions = task.findall(".//{*}Actions/*")
    if (
        len(actions) != 1
        or task.findtext(".//{*}Description") != label(cfg)
        or task.findtext(".//{*}Arguments") != subprocess.list2cmdline(command(cfg)[1:])
        or Path(task.findtext(".//{*}Command") or "") != Path(command(cfg)[0])
    ):
        raise ValueError("Existing scheduled task is unmanaged or uses another directory")
    return True


def service(action, cfg):
    exists = inspect_service(cfg)
    root = Path(cfg["data_dir"])
    if not exists and action not in ("install", "uninstall"):
        raise RuntimeError("Service not installed. Run service install first")
    if action == "status":
        return run(cfg, "Query", "/V", "/FO", "LIST").returncode
    if exists and action in ("install", "stop", "restart", "uninstall"):
        run(cfg, "End", probe=True)
        state = root / "state"
        if state.is_dir():
            if linked(state.lstat()):
                raise ValueError("Refusing linked state directory")
            lock = FileLock(state / "bridge.lock")
            for _ in range(40):
                if lock.acquire():
                    try:
                        # Do not delete a newly started instance's endpoint.
                        (state / "bridge.endpoint.json").unlink(missing_ok=True)
                    finally:
                        lock.release()
                    break
                time.sleep(0.2)
            else:
                raise RuntimeError("Service still stopping")
    if action == "uninstall" and exists:
        run(cfg, "Delete", "/F")
    if action == "install":
        user = subprocess.check_output(
            [tool("whoami")], encoding="oem", creationflags=creation_flags()
        ).strip()
        path = root / "state/task.xml"
        atomic(path, render(cfg, user))
        try:
            run(cfg, "Create", "/XML", str(path), *(["/F"] if exists else []))
        finally:
            path.unlink(missing_ok=True)
    if action in ("install", "start", "restart"):
        run(cfg, "Run")
    return 0
