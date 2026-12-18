# Casos de uso

Cinco escenarios completos y ejecutables en `examples/use_cases/`. Cada uno es un script
autocontenido (sin datos externos) con una función `main()` que devuelve un resumen; la CI los
ejecuta como pruebas de integración (`tests/integration/test_use_cases.py`).

```bash
PYTHONPATH=src python examples/use_cases/certified_etl.py
PYTHONPATH=src python examples/use_cases/ml_experiment.py
PYTHONPATH=src python examples/use_cases/live_inference.py
PYTHONPATH=src python examples/use_cases/analytics_layer2.py
PYTHONPATH=src python examples/use_cases/ml_lifecycle.py
```

## 1. ETL certificado (`certified_etl.py`)

**Problema**: un sistema de origen cambia su formato sin avisar, o envía datos con forma
correcta pero valores absurdos, y el error llega a los reportes antes de que alguien lo note.

| Paso | Quién | API |
| :--- | :--- | :--- |
| Ingesta del día 1 bajo `cnt_orders@1.0.0` en `main` | ingeniería | `define_contract`, `ingest` |
| El origen renombra una columna y manda montos como texto: **rechazado**, `main` intacto | ingeniería | `ContractViolationError.report.counts_by_code()` |
| Se acuerda el cambio: contrato `1.1.0` con columna `channel` opcional | ingeniería | `evolve_contract` |
| Día 3 cumple el contrato pero los montos son 10× (bug de moneda): `diff` alerta | — | `repo.diff(a, b).alerts()` |
| Rollback determinista de `main` al día 2 (nada se borra; queda en reflog y auditoría) | admin | `PlatformAdminWorkspace.rollback` |

Salida típica:

```text
day 2 (drifted) rejected: {'unexpected_field': 300, 'missing_field': 300, 'type_mismatch': 300}
day 3 certified -> cda1743075be, but diff raised 2 alert(s):
  ! orders.amount: mean shifted +19.40 sigma
  ! orders.amount: variance ratio 75.37
admin rolled main back to 5a8adc84b6cb
```

**Qué llevarte**: el contrato atrapa cambios de *forma*; el diff estadístico atrapa cambios de
*contenido*. Ninguno de los dos sustituye al otro.

## 2. Experimentación de ML gobernada (`ml_experiment.py`)

**Problema**: los experimentos ensucian los datos de producción, los resultados viven en
notebooks y cualquiera puede "subir" un modelo.

| Paso | Quién | API |
| :--- | :--- | :--- |
| Set de entrenamiento certificado en `main` | ingeniería | `ingest` |
| Dos experimentos, cada uno en su rama `exp/<nombre>`, con parámetros y métricas versionados | ciencia | `experiment`, `training_data`, `log_experiment` |
| Contrato de inferencia: peticiones y predicciones fuera de contrato se rechazan | ciencia | `register_inference_contract`, `validate_input/output` |
| El científico intenta promover a `main`: **denegado** (`deploy:production`) | ciencia | — |
| Promoción estricta rechazada (los registros de experimento no son datasets certificados); el admin promueve con motivo auditado | admin | `promote(require_manifests=True)`, `promote(reason=...)` |

`log_experiment` sólo escribe en ramas no protegidas: un experimento nunca llega a producción
sin pasar por una promoción.

## 3. Monitoreo de inferencia en vivo (`live_inference.py`)

**Problema**: el monitoreo no puede frenar al modelo, y la deriva de los datos de entrada se
detecta días tarde.

- Cada petición se valida contra el contrato de inferencia, se puntúa y emite un frame
  **binario** de 16 bytes (latencia y score) al ring buffer: p99 de `emit` ≈ 10 µs, el camino
  caliente nunca toca el socket.
- Un monitor compara la media móvil de `support_tickets` (ventana de 100) con la referencia de
  entrenamiento; a mitad de la corrida el tráfico cambia y se emite el evento JSON `drift_alert`.
- Un dashboard (cliente WebSocket con token de analista) recibe frames binarios y eventos.

```text
request 321: drift alert on support_tickets (+4.1 sigma)
dashboard received 600 binary predictions, events: ['model_loaded', 'drift_alert']
emit p99: 9.5 us (hot path never touches the socket)
```

El monitor de deriva del ejemplo es deliberadamente simple (prueba z sobre la media de una
ventana). La Capa 3 ofrece el monitor completo: `ml.DriftMonitor` (PSI por ventana y
Page-Hinkley sobre los errores); ver el escenario 5.

## 4. Analítica gobernada (`analytics_layer2.py`)

**Problema**: cada equipo calcula "ingreso" a su manera, las consultas exploratorias leen datos
que cambian bajo sus pies y los conjuntos de entrenamiento no se pueden reconstruir.

| Paso | Rol | API |
| :--- | :--- | :--- |
| `orders` y `customers` certificados en `main` | ingeniería | `ingest` |
| Ingreso diario en MX con una consulta perezosa: ambos filtros bajan por debajo de la unión y se poda una columna | análisis | `lazy`, `explain`, `collect` |
| `revenue@1.0.0` (bruto) y `paid_orders` declarados; otra analista intenta redefinir `revenue@1.0.0` y se **rechaza**; el cambio entra como `revenue@1.1.0` (neto) y ambos siguen calculables | análisis | `define_metrics`, `compute_metric` |
| `aov = revenue@1.1.0 / paid_orders@1.0.0` por día, publicado con su linaje | análisis | `publish_metric` |
| *Feature snapshot* por cliente con *split* por hash; llegan pedidos del día 3: el *snapshot* anterior sigue verificable y ningún cliente cambia de partición | análisis | `snapshot_features`, `verify` |
| El científico carga la partición `train` como matriz en su rama de experimento | ciencia | `load`, `to_matrix` |

```text
conflicting definition refused: revenue@1.0.0 is already defined differently (…): publish a new version
revenue gross=18008.90 net=15707.38; aov by day published -> 5eac143c3c0d
new snapshot: 35 new customers, 0 moved partition
train matrix (129, 3)
```

Detalle de las tres piezas en la [guía de Capa 2](capa2.md).

## 5. Ciclo de vida de un modelo (`ml_lifecycle.py`)

**Problema**: los experimentos no son reproducibles, un modelo peor llega a producción sin que
nadie lo note y cada modo de serving reimplementa la validación de entradas.

| Paso | Rol | API |
| :--- | :--- | :--- |
| `customers` certificado en `main` | ingeniería | `ingest` |
| *Feature snapshot* en `exp/churn` y *sweep* de 8 configuraciones, cada una un run con parámetros, historial, entradas, entorno y código | ciencia | `snapshot_features`, `sweep` |
| Paquete con contrato, transformación en expresiones y dependencias; validación (mínimo, no degradación, drift de datos y de concepto, latencia) y registro en staging | ciencia | `ModelPackage.build`, `validate_model`, `register_model` |
| El científico intenta promover: **denegado**; el admin promueve `1.0.0` | admin | `promote_model` |
| `2.0.0` (línea base de mayoría) **bloqueado** por la validación contra el campeón | ciencia | `ValidationSuite` |
| `3.0.0` promovido y luego revertido por un incidente | admin | `rollback_model` |
| Scoring batch con linaje, RPC con tokens (y 422 ante una petición inválida), streaming con alerta de drift en `tickets` | análisis | `score_batch`, `serve_models`, `StreamScorer` |

```text
sweep: 8 tracked runs, best run-… {'epochs': 40, 'l2': 0.01, 'lr': 0.3} auc=0.873
churn@2.0.0 blocked by the gate: ['no_degradation_roc_auc', 'roc_auc_bound']
after rollback: {'1.0.0': 'production', '3.0.0': 'archived'}
stream: 600 predictions, alerts: ['tickets']
```

Detalle en la [guía de Capa 3](capa3.md).
