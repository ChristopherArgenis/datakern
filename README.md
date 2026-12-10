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
| RBAC, tokens, ramas protegidas, promoción y auditoría | `datakern.roles` | ✅ Bloque 3 |
| Orquestador DAG + checkpoints + linaje de ejecución | `datakern.core` | ✅ Bloque 2 |
| CLI para CI (`validate`, `certify`, `verify`, `lint-contracts`, `fsck`) | `datakern.cli` | ✅ Bloque 2 |
| Telemetría WebSocket autenticada | `datakern.telemetry` | ✅ Bloque 3 |
| Infraestructura híbrida (proceso · Docker · serverless) | `datakern.deploy` | ✅ Bloque 3 |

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

## Ejecución híbrida y telemetría en vivo

```python
import my_pipeline_steps as steps            # funciones a nivel de módulo
from datakern.deploy import (ContainerTarget, HybridExecutor,
                             LocalServerlessProvider, ServerlessTarget)
from datakern.telemetry import TelemetryServer, TelemetryStream

dag.add("features", steps.features, depends_on=["raw"],
        resources={"invocations_per_hour": 120})     # matriz de decisión -> serverless
dag.add("model", steps.train, depends_on=["features"],
        resources={"gpu": True})                     # -> contenedor

executor = HybridExecutor(
    container=ContainerTarget("python:3.12-slim", gpus="all"),   # sin red, rootfs ro, no-root
    serverless=ServerlessTarget(LocalServerlessProvider(allowed_modules=["my_pipeline_steps"])),
)
server = TelemetryServer(port=8765, secret=secret)   # ws://…/streams/pipeline, token obligatorio
stream = server.register(TelemetryStream("pipeline"))
with server:
    dk.repo().engine(executor, telemetry=stream).run(dag)
```

Prototipo completo (ingesta certificada → pipeline híbrido → WebSocket → promoción a `main`
con auditoría): `PYTHONPATH=src python examples/prototype.py`.

## Gobierno

```python
admin = dk.PlatformAdminWorkspace(repo, dk.Principal("root", [dk.Role.PLATFORM_ADMIN]))
admin.promote("dev", "main", require_manifests=True, reason="release 1")  # sólo fast-forward
admin.audit_log(verify=True)            # cadena de hashes: detecta ediciones del log
```

`main` está protegida: escribir en ella exige un permiso de despliegue (`deploy:ingestion`,
`deploy:reporting` o `deploy:production`). Toda decisión de acceso queda auditada.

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
