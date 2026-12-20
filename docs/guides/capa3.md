# Capa 3 — Ciencia de datos e inferencia

La Capa 3 de la especificación (§3) cubre el ciclo de vida de un modelo, desde el
entrenamiento hasta producción. Vive en `datakern.ml` (también accesible como `dk.ml`):

| Pieza de la especificación | Módulo | Qué resuelve |
| :--- | :--- | :--- |
| Pipelines de entrenamiento | `ml.tracking` | runs aislados con hiperparámetros, historial de métricas, entradas fijadas, entorno y código |
| Benchmarking y validación | `ml.evaluation` | métricas, drift de datos y de concepto, degradación estadística y latencia antes del registro |
| Packaging unificado | `ml.packaging`, `ml.inference` | modelo + contrato de inferencia + transformación de entrada + dependencias en un paquete verificable |
| Serving desacoplado | `ml.serving` | batch, RPC HTTP sincrónico y streaming sobre un mismo `Predictor` |
| Registro en staging y promoción | `ml.registry` | `staging → production → rollback`, versionado en el repositorio |

Todo funciona con el núcleo en Python puro. Los modelos incluidos (`LogisticRegression`,
`LinearRegression`, `MajorityClassifier`) existen para que el ciclo completo funcione sin
dependencias externas; cualquier modelo con `predict(rows)` se empaqueta igual.

El caso de uso [`examples/use_cases/ml_lifecycle.py`](../../examples/use_cases/ml_lifecycle.py)
recorre todo el ciclo.

## 1. Entrenamiento con seguimiento

Los runs se guardan en una rama de experimento, nunca en una protegida:

```python
from datakern import ml

scientist = dk.DataScientistWorkspace(repo, principal)
scientist.experiment("churn")                       # rama exp/churn

with scientist.start_run("churn", params={"lr": 0.3, "epochs": 100}, packages=["numpy"], seed=1) as run:
    rows = run.use_dataset("customers")            # registra customers@<snapshot>
    model = ml.LogisticRegression(["tenure", "tickets"], **run.params).fit(rows, "churned")
    run.log_metric("val_auc", 0.87)
    run.log_artifact("weights", model.to_state())
```

Qué queda registrado en `runs.<experimento>`, un commit por run:

- **Hiperparámetros**: son inmutables una vez registrados y se guardan con su huella. Solo
  aceptan datos JSON.
- **Métricas con historial por paso**: los pasos tienen que crecer y los valores tienen que ser
  finitos.
- **Entradas exactas**: `dataset@snapshot`, o un *feature snapshot* de la Capa 2 con su
  partición y su hash (`run.use_features(snap, "train")`).
- **Entorno**: Python, plataforma, versión de datakern y versiones instaladas de los paquetes
  declarados.
- **Huella del código de entrenamiento**: se guarda con `run.log_code(fn)`; `sweep` la registra
  sola.
- **Artefactos pequeños**: bytes o JSON, direccionados por SHA-256, en `artifacts.<experimento>`.

Si el bloque lanza una excepción, el run se guarda como `failed` con el error y la excepción
se propaga. El run se confirma en la rama donde empezó, aunque HEAD cambie mientras corre.

**Búsqueda de hiperparámetros.** `ml.grid(...)` y `ml.random_search(espacio, n, seed=)` (con
`Uniform`, `LogUniform`, `IntUniform` o listas) generan configuraciones deterministas.
`scientist.sweep(experimento, train, configs, objective="val_auc")` ejecuta cada una como un run
propio con semilla `seed + i`. Una configuración que falla queda como `failed` y la búsqueda
sigue. Requiere `model:tune`.

## 2. Validación antes del registro

```python
suite = ml.ValidationSuite("churned", [
    ml.MetricFloor("roc_auc", min=0.7),
    ml.NoDegradation("roc_auc", tolerance=0.01),      # contra el campeón en producción
    ml.DataDrift(["tenure", "tickets"], psi_max=0.2),
    ml.ConceptDrift(alpha=0.01),
    ml.LatencyBudget(p95_ms=25),
])
report = scientist.validate_model(package, suite, holdout, reference=train_rows, current=recent_rows)
print(report.summary())
```

| Check | Prueba | Falla cuando |
| :--- | :--- | :--- |
| `MetricFloor` | métrica absoluta en el holdout | queda fuera de `min`/`max` |
| `NoDegradation` | *bootstrap* pareado de la diferencia contra el campeón | todo el intervalo está bajo 0 **y** la caída supera `tolerance` |
| `DataDrift` | PSI por variable (numérica o categórica) y KS de dos muestras | PSI > `psi_max` (o KS con p < `ks_alpha`, si se pide) |
| `ConceptDrift` | z de dos proporciones (clasificación) o Welch (regresión) sobre los errores | el error sube de forma significativa y por más de `min_effect` |
| `LatencyBudget` | percentiles de `predict` por lote | p95 (o p99) excede el presupuesto |

El ruido por sí solo nunca bloquea un modelo: la degradación tiene que ser estadísticamente
significativa y mayor que la tolerancia. Los checks que no tienen datos se marcan como
omitidos y no bloquean.

La etiqueta nunca llega al modelo durante la validación, así que tampoco hay fuga de la
etiqueta y los contratos estrictos se respetan.

Con `champion="production"` (el valor por defecto), `validate_model` compara contra la versión
en producción del mismo modelo en `main`.

Las métricas disponibles son `accuracy`, `precision`, `recall`, `f1`, `roc_auc`, `log_loss`,
`brier`, `mse`, `rmse`, `mae` y `r2`.

## 3. Paquetes de modelo

```python
contract = scientist.register_inference_contract("churn", "1.0.0", input=request, output=response)
package = ml.ModelPackage.build(
    "churn", "1.0.0", model, contract,
    transform={"tenure_years": dk.col("tenure") / 12},   # expresiones, no código
    passthrough=["customer_id"],                          # columnas que viajan a la salida
    run=best_run, packages=["numpy"],
)
package.save("churn-1.0.0.dkpkg")
```

- **Contenido.** El paquete es un zip determinista: el mismo contenido produce los mismos
  bytes. Contiene el modelo, el contrato, la transformación, el entorno, el linaje del run y un
  manifiesto con el SHA-256 de cada archivo. La huella del paquete cubre todo eso.
- **Integridad.** Cargar un paquete verifica cada hash. Cualquier byte alterado o archivo de
  más da `PackageIntegrityError`; un *fuzzing* de 5000 corrupciones aleatorias lo comprueba.
- **Modelo sin pickle.** Por defecto el modelo se guarda como estado JSON más una referencia a
  su clase (`to_state`/`from_state`). Al cargar, la clase se resuelve contra una lista blanca de
  módulos: `datakern.ml.models` siempre está permitido y lo demás se pasa con
  `allowed_modules=[...]`. Un paquete no puede pedir que se importe código arbitrario.
- **Pickle, solo por elección.** El sabor `pickle` sirve para modelos de terceros, pero solo se
  carga con `allow_pickle=True`: la integridad prueba que nadie alteró el paquete, no que su
  autor sea de confianza. La promoción verifica los paquetes sin deserializarlos.
- **Orden de una predicción.** `package.predict(rows)` aplica, en este orden: contrato de
  entrada → transformación → modelo → contrato de salida.
- **Entorno.** `package.check_environment()` lista las diferencias de versiones con el
  intérprete actual.

## 4. Registro: staging, producción y rollback

```python
scientist.register_model(package, report)                    # staging, en exp/churn
admin = dk.PlatformAdminWorkspace(repo, admin_principal)
admin.promote_model("churn", "1.0.0", source="exp/churn", reason="primera versión")
admin.rollback_model("churn", reason="incidente")             # vuelve a la producción anterior
dk.DataAnalystWorkspace(repo, p).load_model("churn")          # producción en main
```

- **Dónde vive.** El registro está en el repositorio, por rama:
  - `models.registry` guarda una fila por `name@version` con su etapa e historial.
  - `models.<nombre>.<versión>` guarda el paquete y el reporte de validación que lo admitió.
- **Registro en staging.** Exige un reporte aprobado **para esa huella exacta de paquete**. Un
  `name@version` ya registrado con otro paquete se rechaza.
- **Promoción.** Solo copia a `main` el paquete y el registro, no el resto del experimento.
  La versión que estaba en producción pasa a `archived`.
- **Rollback.** Restaura la producción anterior, o la versión archivada que se indique. Los
  rollbacks seguidos retroceden en la historia (v3 → v2 → v1): una versión que ya fue revertida
  no vuelve sola a producción, solo si se pide con `to_version`.
- **Auditoría.** Todo queda en el log de auditoría encadenado y en los metadatos del commit.

| Acción | Permiso | Rol por defecto |
| :--- | :--- | :--- |
| `start_run`, `validate_model` | `model:train` | científico |
| `sweep` | `model:tune` | científico |
| `register_model` (staging) | `model:register_staging` | científico |
| `promote_model` | `deploy:production` | administrador |
| `rollback_model` | `deploy:rollback` | administrador |
| `load_model`, `score_batch`, invocar el servidor | `model:invoke` | todos |

## 5. Serving

Los tres modos comparten un `Predictor`, que añade contadores, percentiles de latencia,
telemetría y, opcionalmente, un monitor de drift en línea:

```python
predictor = ml.Predictor(package, stream=telemetry_stream,
                         monitor=ml.DriftMonitor(train_rows, ["tenure", "tickets"]))

# Batch: commit de predictions.churn con modelo@versión, huella y dataset@snapshot
analyst.score_batch(package, "to_score")

# RPC: POST /v1/models/churn:predict {"instances": [...]}
server = ml.serve_models(predictor, secret=secret)
client = ml.ModelClient(url, token=issue_token(p, secret, audience="datakern-serving"))
client.predict("churn", rows)

# Streaming: un evento a la vez (o micro-lotes), iterador o asyncio.Queue
for prediction in ml.StreamScorer(predictor, micro_batch=10).process(events):
    ...
```

- **RPC.**
  - Autenticación con tokens firmados (audiencia `datakern-serving`) y el permiso
    `model:invoke`.
  - Respuestas de error: 401 o 403 sin un token válido; 422 con el conteo de violaciones si la
    petición rompe el contrato; 400, 404 o 413 para peticiones mal formadas. Un 500 nunca
    filtra detalles.
  - `GET /healthz` no requiere token.
- **Streaming.** Un evento que viola el contrato se cuenta, se publica como evento `rejected`
  y se salta: un productor defectuoso no detiene el flujo.
- **Telemetría.** Cada predicción emite un frame binario: latencia, filas y primera salida
  numérica. Los eventos `model_loaded`, `drift_alert` y `rejected` viajan como JSON por el
  servidor WebSocket de la telemetría.
- **Drift en línea.** `DriftMonitor` calcula el PSI sobre una ventana deslizante y alerta una
  vez por variable; se rearma cuando el PSI baja de la mitad del umbral.
  `predictor.report_outcome(error)` alimenta un detector Page-Hinkley para el drift de
  concepto cuando llegan las etiquetas.

## CLI

```bash
datakern inspect-model churn-1.0.0.dkpkg          # verifica hashes y describe, sin cargar el modelo
datakern inspect-model churn-1.0.0.dkpkg --json
```

## Límites conocidos

- Los modelos incluidos son deliberadamente simples (descenso de gradiente por lotes,
  ecuaciones normales): sirven para el ciclo de vida, no para competir con scikit-learn.
- La prueba de Welch usa la aproximación normal: con menos de ~30 errores por muestra, el
  valor p es aproximado.
- El servidor RPC es un `ThreadingHTTPServer` sin TLS: va detrás de un proxy que termine TLS.
- Los paquetes se guardan dentro del repositorio: el límite práctico es de decenas de MB por
  versión.
