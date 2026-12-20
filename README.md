# datakern: The Modular Data Kernel & Meta-Framework

**datakern** es un meta-framework open-source de nivel industrial diseñado para
erradicar la fragmentación entre ingeniería de datos, analítica y machine
learning. A través de un contrato formal estricto, una máquina de estados
declarativa tipo Git y un orquestador híbrido agnóstico a la infraestructura,
datakern permite a los equipos orquestar, versionar, validar y servir flujos de
datos complejos bajo un único punto de entrada: `import datakern`.

> Estado: **0.1.0 (alpha)**. El núcleo está completo: contratos, estado tipo Git, orquestación
> con checkpoints, cómputo híbrido, telemetría en vivo y gobierno, validado con suites
> adversarias y benchmarks. Las librerías de Capa 2 (consultas perezosas, métricas versionadas y
> *feature snapshots*) y Capa 3 (tracking de entrenamiento, validación con drift, paquetes de
> modelo, registro y serving batch/RPC/streaming) están implementadas en Python puro.

## Instalación

```bash
pip install datakern          # cuando 0.1.0 esté publicado en PyPI
pip install -e ".[dev]"       # desde el código fuente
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
| Capa 2 · Consultas perezosas, métricas versionadas, *feature snapshots* | `datakern.analytics` | ✅ Capa 2 |
| Capa 3 · Tracking, validación, paquetes, registro y *serving* | `datakern.ml` | ✅ Capa 3 |

Más detalle en [`docs/architecture/system_design.md`](https://github.com/ChristopherArgenis/datakern/blob/main/docs/architecture/system_design.md) y
[`docs/architecture/data_contracts_spec.md`](https://github.com/ChristopherArgenis/datakern/blob/main/docs/architecture/data_contracts_spec.md).

## Analítica (Capa 2)

```python
from datakern import col, count_rows

q = (
    dk.lazy("orders")                          # fijado al snapshot actual
    .join(dk.lazy("customers"), on="customer_id")
    .filter((col("status") == "paid") & (col("country") == "MX"))
    .group_by("day")
    .agg(col("amount").sum().alias("revenue"), count_rows().alias("orders"))
)
print(q.explain())     # filtros debajo de la unión, columnas podadas
q.collect()

reg = dk.MetricRegistry.load(["configs/metrics"])   # name@version: una sola definición
reg.compute("activation_rate", dk.repo()).value

fs = dk.FeatureSet(name="value", version="1.0.0", source="orders", entity="customer_id",
                   features={"spend": col("amount").sum(), "orders": count_rows()})
dk.DataAnalystWorkspace(dk.repo(), principal).snapshot_features(
    fs, split=dk.hash_split({"train": 0.8, "test": 0.2}, seed=1))
```

Guía completa: [docs/guides/capa2.md](https://github.com/ChristopherArgenis/datakern/blob/main/docs/guides/capa2.md).

## Ciencia de datos e inferencia (Capa 3)

```python
from datakern import ml

scientist.experiment("churn")
result = scientist.sweep("churn", train, ml.grid({"lr": [0.05, 0.3], "epochs": [40, 160]}),
                         objective="val_auc")            # un run con tracking por configuración
pkg = ml.ModelPackage.build("churn", "1.0.0", model, contract, run=result.best,
                            transform={"tenure_years": col("tenure") / 12}, passthrough=["customer_id"])
report = scientist.validate_model(pkg, ml.ValidationSuite("churned", [
    ml.MetricFloor("roc_auc", min=0.7), ml.NoDegradation("roc_auc", tolerance=0.01),
    ml.DataDrift(["tenure", "tickets"]), ml.LatencyBudget(p95_ms=25)]), holdout)
scientist.register_model(pkg, report)                     # staging, solo con reporte aprobado
admin.promote_model("churn", "1.0.0", source="exp/churn")  # producción en main; rollback_model()
ml.serve_models(ml.Predictor(analyst.load_model("churn")), secret=secret)  # RPC con tokens
```

Guía completa: [docs/guides/capa3.md](https://github.com/ChristopherArgenis/datakern/blob/main/docs/guides/capa3.md).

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
anchor = admin.audit_head()             # guárdalo fuera del repo...
admin.audit_log(anchor=anchor)          # ...y detecta truncados o reescrituras completas
```

`main` está protegida: escribir en ella exige un permiso de despliegue (`deploy:ingestion`,
`deploy:reporting` o `deploy:production`). Toda decisión de acceso queda auditada.

## Casos de uso

| Script | Qué muestra |
| :--- | :--- |
| [`certified_etl.py`](https://github.com/ChristopherArgenis/datakern/blob/main/examples/use_cases/certified_etl.py) | deriva de esquema rechazada, evolución del contrato, alertas estadísticas y rollback |
| [`ml_experiment.py`](https://github.com/ChristopherArgenis/datakern/blob/main/examples/use_cases/ml_experiment.py) | experimentos en ramas aisladas, `log_experiment`, contrato de inferencia y promoción gobernada |
| [`live_inference.py`](https://github.com/ChristopherArgenis/datakern/blob/main/examples/use_cases/live_inference.py) | telemetría binaria por predicción y alerta de deriva en vivo por WebSocket |
| [`ml_lifecycle.py`](https://github.com/ChristopherArgenis/datakern/blob/main/examples/use_cases/ml_lifecycle.py) | *sweep* con tracking, validación contra el campeón, regresión bloqueada, promoción, rollback y serving batch/RPC/streaming con alerta de drift |
| [`analytics_layer2.py`](https://github.com/ChristopherArgenis/datakern/blob/main/examples/use_cases/analytics_layer2.py) | consulta perezosa optimizada, métricas versionadas con conflicto rechazado y *feature snapshot* estable ante datos nuevos |

Explicación paso a paso en la [guía de casos de uso](https://github.com/ChristopherArgenis/datakern/blob/main/docs/guides/use_cases.md).

## Rendimiento y robustez

Medido en 4 vCPU (detalle y método en [docs/benchmarks.md](https://github.com/ChristopherArgenis/datakern/blob/main/docs/benchmarks.md)):

| Escenario | datakern | Alternativa tradicional |
| :--- | ---: | ---: |
| Emisión de telemetría | 273 650 ev/s | 42 100 ev/s (envío síncrono) |
| Latencia de entrega p50 | 0.8 ms (WebSocket) | 51.8 ms (sondeo) |
| Reanudar tras fallo en el último paso | 1.3 ms | 1 605 ms (recomputar todo) |
| Almacenamiento de 20 versiones | 6.3 MB | 109.4 MB (copias completas) |

Las suites de `tests/adversary/` (concurrencia con `SIGKILL`, fuzzing, caos de red, auditoría de
seguridad) encontraron y fijaron como regresión ocho fallos; ver [SECURITY.md](https://github.com/ChristopherArgenis/datakern/blob/main/SECURITY.md).

## CLI

```bash
datakern validate configs/contracts.default.json data.csv
datakern certify configs/contracts.default.json data.csv -o data.manifest.json
datakern verify data.manifest.json data.csv
datakern lint-contracts configs --strict
datakern lint-metrics configs
datakern inspect-model churn-1.0.0.dkpkg
```

## Desarrollo

```bash
make check        # ruff + mypy --strict + lint de contratos + pytest
make dist-check   # build reproducible: dos builds, bytes idénticos
```

Documentación: [primeros pasos](https://github.com/ChristopherArgenis/datakern/blob/main/docs/guides/getting_started.md) ·
[casos de uso](https://github.com/ChristopherArgenis/datakern/blob/main/docs/guides/use_cases.md) · [diseño del sistema](https://github.com/ChristopherArgenis/datakern/blob/main/docs/architecture/system_design.md) ·
[especificación de contratos](https://github.com/ChristopherArgenis/datakern/blob/main/docs/architecture/data_contracts_spec.md) ·
[referencia de la API](https://github.com/ChristopherArgenis/datakern/blob/main/docs/reference/api.md) · [benchmarks](https://github.com/ChristopherArgenis/datakern/blob/main/docs/benchmarks.md) ·
[desarrollo con Claude Code](https://github.com/ChristopherArgenis/datakern/blob/main/docs/guides/dev_claude_code.md) ·
[publicar una versión](https://github.com/ChristopherArgenis/datakern/blob/main/docs/guides/publicacion.md).

¿Quieres contribuir? Lee [CONTRIBUTING.md](https://github.com/ChristopherArgenis/datakern/blob/main/CONTRIBUTING.md) y el
[código de conducta](https://github.com/ChristopherArgenis/datakern/blob/main/CODE_OF_CONDUCT.md). Vulnerabilidades: [SECURITY.md](https://github.com/ChristopherArgenis/datakern/blob/main/SECURITY.md).

## Licencia

Apache License 2.0 — ver [LICENSE](https://github.com/ChristopherArgenis/datakern/blob/main/LICENSE).
