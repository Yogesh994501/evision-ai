"""Generate self-contained Condense application bundles from shared.evision_core."""

from __future__ import annotations

import ast
import re
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CORE = ROOT / "shared" / "evision_core"
WHEELS_SRC = ROOT / "scripts" / "wheels"
OUT_ROOT = ROOT / "condense_apps"

MODULE_ORDER: tuple[str, ...] = (
    "config.py",
    "models.py",
    "generator.py",
    "streaming.py",
    "validation.py",
    "normalization.py",
    "monitoring.py",
    "intelligence.py",
    "assistant.py",
    "ui_template.py",
    "dashboard.py",
    "processor.py",
)

APPS: dict[str, tuple[str, int, str]] = {
    "evision-ev-simulator": ("run_simulator", 8081, "SIMULATOR_PORT"),
    "evision-telemetry-validator": ("run_validator", 8082, "VALIDATOR_PORT"),
    "evision-ui-probe": ("run_ui_probe", 8083, "UI_PORT"),
}


def _strip_internal_imports(source: str, module_name: str) -> str:
    """Drop internal relative imports (single and multi-line) and disambiguate loggers."""
    lines: list[str] = []
    skip_multiline = False
    for line in source.splitlines():
        s = line.strip()
        if skip_multiline:
            if ")" in s:
                skip_multiline = False
            continue
        if s == "from __future__ import annotations":
            continue
        if s.startswith("from shared.evision_core.") or s.startswith("import shared.evision_core"):
            if "(" in s and ")" not in s:
                skip_multiline = True
            continue
        lines.append(line)
    body = "\n".join(lines)
    logger_ident = f"log_{module_name[:-3]}"
    body = re.sub(r"(?<![A-Za-z0-9_])log(?=\s*=\s*logging\.getLogger|\.)", logger_ident, body)
    return body


def build_bundles() -> list[Path]:
    """Build standalone Condense deployable folders (main.py, requirements.txt, wheels, Dockerfile)."""
    sections = [
        '"""Self-contained Condense deployment bundle generated from shared/evision_core."""',
        "from __future__ import annotations",
    ]
    for mod in MODULE_ORDER:
        sections.append(f"\n# --- {mod} ---")
        sections.append(_strip_internal_imports((CORE / mod).read_text(encoding="utf-8"), mod))

    combined = "\n".join(sections) + "\n"
    wheel_files = sorted(WHEELS_SRC.glob("*.whl")) if WHEELS_SRC.is_dir() else []
    written: list[Path] = []
    for app_name, (entrypoint, port, port_env) in APPS.items():
        app_dir = OUT_ROOT / app_name
        app_dir.mkdir(parents=True, exist_ok=True)
        main_src = combined + f'\nif __name__ == "__main__":\n    {entrypoint}()\n'
        ast.parse(main_src, filename=str(app_dir / "main.py"))
        (app_dir / "main.py").write_text(main_src, encoding="utf-8")
        (app_dir / "requirements.txt").write_text("confluent-kafka>=2.5,<3\n", encoding="utf-8")

        if wheel_files:
            app_wheels = app_dir / "wheels"
            app_wheels.mkdir(parents=True, exist_ok=True)
            for whl in wheel_files:
                shutil.copy2(whl, app_wheels / whl.name)
            install_block = (
                "COPY wheels /app/wheels\n"
                "COPY requirements.txt /app/requirements.txt\n"
                "RUN pip install --no-cache-dir --no-index --find-links=/app/wheels -r /app/requirements.txt\n"
            )
        else:
            install_block = (
                "COPY requirements.txt /app/requirements.txt\n"
                "RUN pip install --no-cache-dir --default-timeout=180 --retries=10 -r /app/requirements.txt\n"
            )

        (app_dir / "Dockerfile").write_text(
            f"FROM python:3.11-slim\n"
            f"WORKDIR /app\n"
            f"{install_block}"
            f"COPY main.py /app/main.py\n"
            f"ENV PYTHONUNBUFFERED=1 {port_env}={port}\n"
            f"EXPOSE {port}\n"
            f'CMD ["python", "main.py"]\n',
            encoding="utf-8",
        )
        written.append(app_dir)
    return written


if __name__ == "__main__":
    for path in build_bundles():
        print(f"Bundled {path.name} -> {path}")
