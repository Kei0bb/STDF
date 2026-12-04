"""Task Scheduler に共有 marimo サーバの常駐タスク (STDF Marimo) を登録する。

ログオン時に wscript.exe 経由で start_marimo_hidden.vbs (ウィンドウ無し) を起動し、
実行時間の上限 (既定 72 時間) は無効、失敗時は 1 分おきに最大 3 回再試行する。
Task Scheduler XML を生成して schtasks /Create に渡す (昇格は不要)。
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path
import xml.etree.ElementTree as ET


TASK_NS = "http://schemas.microsoft.com/windows/2004/02/mit/task"
DEFAULT_TASK_NAME = "STDF Marimo"


def _q(name: str) -> str:
    return f"{{{TASK_NS}}}{name}"


def build_task_xml(vbs_path: Path) -> bytes:
    ET.register_namespace("", TASK_NS)
    root = ET.Element(_q("Task"), {"version": "1.2"})

    registration = ET.SubElement(root, _q("RegistrationInfo"))
    ET.SubElement(registration, _q("Description")).text = (
        "STDF shared marimo server"
    )

    triggers = ET.SubElement(root, _q("Triggers"))
    logon = ET.SubElement(triggers, _q("LogonTrigger"))
    ET.SubElement(logon, _q("Enabled")).text = "true"

    settings = ET.SubElement(root, _q("Settings"))
    ET.SubElement(settings, _q("MultipleInstancesPolicy")).text = "IgnoreNew"
    ET.SubElement(settings, _q("DisallowStartIfOnBatteries")).text = "false"
    ET.SubElement(settings, _q("StopIfGoingOnBatteries")).text = "false"
    ET.SubElement(settings, _q("AllowHardTerminate")).text = "true"
    ET.SubElement(settings, _q("StartWhenAvailable")).text = "true"
    ET.SubElement(settings, _q("RunOnlyIfNetworkAvailable")).text = "false"
    ET.SubElement(settings, _q("AllowStartOnDemand")).text = "true"
    ET.SubElement(settings, _q("Enabled")).text = "true"
    ET.SubElement(settings, _q("Hidden")).text = "false"
    ET.SubElement(settings, _q("RunOnlyIfIdle")).text = "false"
    ET.SubElement(settings, _q("WakeToRun")).text = "false"
    ET.SubElement(settings, _q("ExecutionTimeLimit")).text = "PT0S"
    ET.SubElement(settings, _q("Priority")).text = "7"
    restart = ET.SubElement(settings, _q("RestartOnFailure"))
    ET.SubElement(restart, _q("Interval")).text = "PT1M"
    ET.SubElement(restart, _q("Count")).text = "3"

    actions = ET.SubElement(root, _q("Actions"), {"Context": "Author"})
    exec_action = ET.SubElement(actions, _q("Exec"))
    ET.SubElement(exec_action, _q("Command")).text = "wscript.exe"
    ET.SubElement(exec_action, _q("Arguments")).text = f'"{vbs_path}"'
    ET.SubElement(exec_action, _q("WorkingDirectory")).text = str(vbs_path.parent)

    ET.indent(root, space="  ")
    return ET.tostring(root, encoding="utf-16", xml_declaration=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task-name", default=DEFAULT_TASK_NAME)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    vbs_path = Path(__file__).with_name("start_marimo_hidden.vbs").resolve()
    xml = build_task_xml(vbs_path)

    if args.dry_run:
        print(xml.decode("utf-16"))
        return 0

    if os.name != "nt":
        print("register_marimo_task.py must run on Windows.", file=sys.stderr)
        return 1

    with tempfile.NamedTemporaryFile(prefix="STDF_Marimo_", suffix=".xml", delete=False) as f:
        f.write(xml)
        xml_path = Path(f.name)

    try:
        result = subprocess.run(
            [
                "schtasks",
                "/Create",
                "/TN",
                args.task_name,
                "/XML",
                str(xml_path),
                "/F",
            ],
            check=False,
        )
    finally:
        xml_path.unlink(missing_ok=True)

    if result.returncode != 0:
        print(f"Failed to register task '{args.task_name}'.", file=sys.stderr)
        return result.returncode

    print(f"Registered Task Scheduler task: {args.task_name}")
    print(f"Action: wscript.exe \"{vbs_path}\"")
    print("Run it now with: schtasks /Run /TN \"STDF Marimo\"")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
