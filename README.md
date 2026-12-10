# datakern: The Modular Data Kernel & Meta-Framework

**datakern** es un meta-framework open-source de nivel industrial diseñado para
erradicar la fragmentación entre ingeniería de datos, analítica y machine
learning. A través de un contrato formal estricto, una máquina de estados
declarativa tipo Git y un orquestador híbrido agnóstico a la infraestructura,
datakern permite a los equipos orquestar, versionar, validar y servir flujos de
datos complejos bajo un único punto de entrada: `import datakern`.

> Estado: **pre-alpha** — Bloque 1 (núcleo, contratos, estado Git, manifiestos) en desarrollo.

## Instalación

```bash
pip install -e ".[dev]"
```

Requiere Python ≥ 3.10. El núcleo sólo depende de `pyyaml` y `websockets`.

## Ejemplo rápido

```python
import datakern as dk

contract = dk.Contract.load("configs/contracts.default.json")
rows = [
    {"user_id": "u1", "session_count": 3, "churn_probability": 0.10},
    {"user_id": "u2", "session_count": 0, "churn_probability": 0.85},
]

# 1. Validación estricta: tipos, nulabilidad, rangos, unicidad, NaN, UTF-8…
report = dk.validate(rows, contract)
print(report.summary())

# 2. Manifiesto criptográfico (SHA-256 de datos + linaje + entorno)
manifest = dk.build_manifest(rows, contract, upstream_sources=["raw_events_stream"])
manifest.save("user_retention.manifest.json")

# 3. Estado tipo Git para datasets
dk.init(".")
dk.commit("ingesta inicial", data={"users": rows}, contracts={"users": contract})
dk.branch("exp_feature_v2", checkout=True)
dk.commit("nueva feature", data={"users": rows[:1]})
print(dk.diff("main", "exp_feature_v2").summary())

# Reversión determinista y auditada (reflog) del puntero de la rama
dk.rollback("HEAD~1", branch="exp_feature_v2", reason="regresión detectada")
dk.checkout("main")
```

## Arquitectura

| Capa | Módulo | Estado |
| :--- | :--- | :--- |
| Capa 1 · Ingeniería & Contratos | `datakern.contracts` | ✅ Bloque 1 |
| Motor de estados Git | `datakern.state` | ✅ Bloque 1 |
| RBAC + interfaces por rol | `datakern.roles` | ✅ base (validación completa en Bloque 3) |
| Orquestador DAG + checkpoints + linaje de ejecución | `datakern.core` | ✅ Bloque 2 (delegación remota en Bloque 3) |
| CLI para CI (`validate`, `certify`, `verify`, `lint-contracts`, `fsck`) | `datakern.cli` | ✅ Bloque 2 |
| Telemetría WebSocket | `datakern.telemetry` | 🟡 ring buffer + framing (transporte en Bloque 3) |
| Infraestructura híbrida | `datakern.deploy` | 🟡 router de decisión (ejecución en Bloque 3) |

Más detalle en [`docs/architecture/system_design.md`](docs/architecture/system_design.md) y
[`docs/architecture/data_contracts_spec.md`](docs/architecture/data_contracts_spec.md).

## Pipelines con reanudación

```python
dag = dk.DAG("features")

@dag.node()
def raw():
    return dk.read("users")

@dag.node(depends_on=["raw"], version="v2")
def active(raw):
    return [r for r in raw if r["session_count"] > 0]

result = dk.run(dag)          # checkpoints y linaje en .datakern/
result = dk.run(dag)          # todo se restaura: result.cached == ["raw", "active"]
```

## CLI

```bash
datakern validate configs/contracts.default.json data.csv
datakern certify configs/contracts.default.json data.csv -o data.manifest.json
datakern verify data.manifest.json data.csv
datakern lint-contracts configs --strict
```

## Desarrollo

```bash
make check        # ruff + mypy --strict + lint de contratos + pytest
make dist-check   # build reproducible: dos builds, bytes idénticos
```

Guías: [primeros pasos](docs/guides/getting_started.md) ·
[desarrollo con Claude Code](docs/guides/dev_claude_code.md).

## Licencia

Apache License 2.0 — ver [LICENSE](LICENSE).
