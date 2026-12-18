"""Generate ``docs/reference/api.md`` from the public API (``__all__`` of each package).

    python tools/gen_api_reference.py            # write the file
    python tools/gen_api_reference.py --check    # exit 1 if the file is out of date (CI)

The reference is derived from signatures and docstrings, so it cannot drift
from the code: CI fails when someone changes the API without regenerating it.
"""

from __future__ import annotations

import argparse
import importlib
import inspect
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

OUT = ROOT / "docs" / "reference" / "api.md"
PACKAGES = {
    "datakern.contracts": "Contratos, validación y manifiestos (Capa 1)",
    "datakern.state": "Estado tipo Git para datasets",
    "datakern.core": "DAGs, motor, checkpoints, registros de ejecución y excepciones",
    "datakern.analytics": "Capa 2: expresiones, consultas perezosas y matrices",
    "datakern.analytics.metrics": "Capa 2: métricas declarativas versionadas",
    "datakern.analytics.features": "Capa 2: feature snapshots reproducibles",
    "datakern.ml": "Capa 3: tracking, validación, paquetes, registro y serving de modelos",
    "datakern.roles": "Gobernanza: roles, permisos, tokens y workspaces",
    "datakern.deploy": "Cómputo híbrido: proceso, contenedor, serverless",
    "datakern.telemetry": "Telemetría en tiempo real",
}


def _summary(obj: object) -> str:
    doc = inspect.getdoc(obj) or ""
    first = doc.strip().split("\n\n", 1)[0].replace("\n", " ").strip()
    return first


def _signature(obj: object) -> str:
    try:
        return str(inspect.signature(obj))  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return ""


def _public_methods(cls: type) -> list[tuple[str, object]]:
    out = []
    for name, member in cls.__dict__.items():
        if name.startswith("_"):
            continue
        func = member.__func__ if isinstance(member, (classmethod, staticmethod)) else member
        if inspect.isfunction(func):
            out.append((name, func))
        elif isinstance(member, property):
            out.append((name, member))
    return out


def _plain(value: object) -> str:
    return str(getattr(value, "value", value))


def _render_constant(obj: object) -> str:
    """Deterministic rendering (sets are sorted; enums shown by value)."""
    if isinstance(obj, dict):
        rows = ["| Clave | Valor |", "| :--- | :--- |"]
        for key in sorted(obj, key=_plain):
            value = obj[key]
            if isinstance(value, (set, frozenset)):
                shown = ", ".join(f"`{v}`" for v in sorted(map(_plain, value)))
            else:
                shown = f"`{_plain(value)}`"
            rows.append(f"| `{_plain(key)}` | {shown} |")
        return "\n".join(rows)
    if isinstance(obj, (set, frozenset)):
        return ", ".join(f"`{v}`" for v in sorted(map(_plain, obj)))
    return f"`{obj!r}`"


def _render_object(qualname: str, obj: object) -> list[str]:
    lines: list[str] = []
    if inspect.isclass(obj):
        kind = "excepción" if issubclass(obj, BaseException) else "clase"
        lines.append(f"### `{qualname}` ({kind})\n")
        if summary := _summary(obj):
            lines.append(f"{summary}\n")
        if issubclass(obj, BaseException):
            return lines
        methods = _public_methods(obj)
        if methods:
            for name, member in methods:
                if isinstance(member, property):
                    lines.append(
                        f"- `{name}` *(propiedad)*" + (f": {_summary(member)}" if _summary(member) else "")
                    )
                else:
                    doc = _summary(member)
                    lines.append(f"- `{name}{_signature(member)}`" + (f": {doc}" if doc else ""))
            lines.append("")
    elif callable(obj):
        lines.append(f"### `{qualname}{_signature(obj)}`\n")
        if summary := _summary(obj):
            lines.append(f"{summary}\n")
    else:
        lines.append(f"### `{qualname}` (constante)\n")
        lines.append(f"{_render_constant(obj)}\n")
    return lines


def render() -> str:
    lines = [
        "# Referencia de la API",
        "",
        "<!-- Generado por tools/gen_api_reference.py; no editar a mano. -->",
        "",
        "Superficie pública: lo exportado en `__all__` de cada paquete. Todo lo demás es interno",
        "y puede cambiar sin aviso. El paquete raíz `datakern` re-exporta lo más usado y añade",
        "atajos que operan sobre el repositorio activo (`dk.init`, `dk.commit`, `dk.read`, …).",
        "",
    ]
    root = importlib.import_module("datakern")
    shortcuts = sorted(n for n in root.__all__ if n[0].islower() and not n.startswith("_"))
    lines += ["## `datakern` (atajos)", ""]
    for name in shortcuts:
        lines += _render_object(f"datakern.{name}", getattr(root, name))
    for package, title in PACKAGES.items():
        module = importlib.import_module(package)
        lines += [f"## `{package}` — {title}", ""]
        if summary := _summary(module):
            lines += [summary, ""]
        for name in sorted(module.__all__):
            lines += _render_object(f"{package}.{name}", getattr(module, name))
    text = "\n".join(lines).rstrip() + "\n"
    return text.replace(str(ROOT), "<repo>")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail if the committed file is stale")
    args = parser.parse_args()
    text = render()
    if args.check:
        if not OUT.exists() or OUT.read_text(encoding="utf-8") != text:
            print(f"{OUT.relative_to(ROOT)} is out of date: run python tools/gen_api_reference.py")
            return 1
        print("API reference up to date")
        return 0
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(text, encoding="utf-8")
    print(f"wrote {OUT.relative_to(ROOT)} ({len(text.splitlines())} lines)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
