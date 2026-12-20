# Changelog

Formato basado en [Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/); versionado
[SemVer](https://semver.org/lang/es/).

## [Unreleased]

## [0.1.0] — sin publicar

Primera versión pública. Implementa los cuatro bloques del cronograma de la especificación
arquitectónica y las librerías de las tres capas: núcleo y contratos, analítica y
exploración, y ciencia de datos e inferencia.

### Núcleo y contratos (Bloque 1)
- Contratos de datos versionados (`Contract`, `Schema`, `Field`) con validación estricta: tipos,
  nulabilidad, rangos, unicidad, valores permitidos, patrones, NaN y UTF-8.
- Manifiestos criptográficos (SHA-256 sobre datos, esquema, linaje y entorno) con `verify`.
- Repositorio tipo Git para datasets: object store direccionado por contenido, ramas, commits,
  diff estructural y estadístico con alertas, rollback determinista y reflog.
- Workspaces por rol: ingeniería, análisis, ciencia de datos y administración de plataforma.

### Orquestación y CI (Bloque 2)
- `DAG` y `Engine` con checkpoints por nodo (códecs `json` y `pickle`) y reanudación selectiva.
- Registros de ejecución con linaje y huella del código.
- CLI: `validate`, `certify`, `verify`, `lint-contracts`, `fsck`, `log`, `runs`.
- Empaquetado reproducible byte a byte (`tools/reproducible_build.py`).

### Cómputo híbrido, telemetría y gobierno (Bloque 3)
- `ProcessTarget`, `ContainerTarget` (Docker endurecido) y `ServerlessTarget` con emulador y
  gateway HTTP; `HybridExecutor` con matriz de decisión de ubicación.
- Telemetría en tiempo real: ring buffer no bloqueante y servidor WebSocket autenticado.
- Tokens HMAC con audiencia, ramas protegidas, promoción *fast-forward* y bitácora de auditoría
  encadenada por hash.

### Validación adversaria, benchmarks y documentación (Bloque 4)
- Suites adversarias: concurrencia (hilos, procesos, `SIGKILL`), fuzzing de datos y de la
  serialización canónica, caos de red sobre telemetría y auditoría de seguridad.
- Benchmarks comparativos (`benchmarks/run.py`, `docs/benchmarks.md`).
- Casos de uso ejecutables (`examples/use_cases/`).
- `DataScientistWorkspace.log_experiment` / `experiment_results`.
- `Repository.audit_head()` y `audit_log(anchor=...)` para anclar la bitácora fuera del repo.
- Documentación: referencia de API generada, guía de casos de uso, `CONTRIBUTING.md`,
  `SECURITY.md`, código de conducta, plantillas de issues y PR; flujo de release.

### Capa 2 — Analítica y exploración
- `datakern.analytics`: expresiones (`col`, `lit`, `when`, `coalesce`, `count_rows`) con nulos
  estilo SQL, serialización canónica y huella.
- `LazyFrame` con plan lógico validado, ejecución en streaming y optimizador (*predicate
  pushdown* por prefijos y a ambos lados de uniones `inner`, poda de columnas, Top-K estable);
  `explain()`, `fingerprint` y `sources()`; `dk.lazy(nombre)` fijado a un *snapshot*.
- `Matrix` en Python puro con `to_numpy()` opcional.
- Métricas declarativas versionadas: `Metric`, `RatioMetric`, `MetricRegistry`; conflictos por
  `name@version` rechazados, dimensiones declaradas, linaje en los resultados.
- *Feature snapshots*: `FeatureSet`, `hash_split`, `range_split`, muestreo determinista,
  metadatos de muestreo, certificación opcional por contrato, `load` y `verify`.
- Workspaces: `lazy`, `metrics`, `define_metrics`, `compute_metric`, `publish_metric` (analista)
  y `snapshot_features`; permisos `metric:define` y `feature:snapshot`.
- CLI `datakern lint-metrics`; métricas de referencia en `configs/metrics/`.
- Fuzzing del optimizador (`tests/adversary/test_optimizer_fuzz.py`) y caso de uso
  `examples/use_cases/analytics_layer2.py`.

### Capa 3 — Ciencia de datos e inferencia
- `datakern.ml.tracking`: runs con parámetros inmutables, historial de métricas por paso,
  entradas fijadas a *snapshots* o *feature snapshots*, entorno, huella de código y artefactos;
  `grid`, `random_search` y `sweep` con semillas deterministas.
- `datakern.ml.evaluation`: métricas de clasificación y regresión; PSI, KS, z de proporciones,
  Welch, *bootstrap* pareado y Page-Hinkley; `ValidationSuite` con `MetricFloor`,
  `NoDegradation`, `DataDrift`, `ConceptDrift` y `LatencyBudget`.
- `datakern.ml.packaging`: `ModelPackage` determinista y verificado por hash con contrato de
  inferencia, transformación de entrada (expresiones), dependencias y linaje; sabor `state`
  con lista blanca de clases y `pickle` solo con autorización explícita.
- `datakern.ml.registry`: staging → producción → rollback versionado en el repositorio;
  `register_model`, `promote_model`, `rollback_model`, `load_model`.
- `datakern.ml.serving`: `Predictor` con telemetría y `DriftMonitor`, `batch_predict` y
  `score_batch` con linaje, servidor HTTP autenticado (`serve_models`, `ModelClient`) y
  `StreamScorer` síncrono/asíncrono.
- Permiso `model:invoke`; `Repository.commit(branch=...)`; CLI `datakern inspect-model`.
- Suite adversaria de la Capa 3 (corrupción de paquetes, peticiones hostiles, concurrencia,
  referencias de clase maliciosas) y caso de uso `examples/use_cases/ml_lifecycle.py`.

### Seguridad (encontrado por las suites adversarias del Bloque 4)
- Un proceso muerto con el lock del repositorio lo bloqueaba hasta 300 s: ahora `flock(2)`.
- Un objeto corrupto o plantado sobrevivía a la deduplicación: ahora se verifica y se repara.
- Un worker comprometido podía forzar que el host deserializara pickle: el códec lo decide el host.
- Los manifiestos aceptaban claves no firmadas: ahora el parseo es estricto.
- El truncado de la cola de la bitácora de auditoría era indetectable: ancla `audit_head`.

### Corregido
- Los objetos guardados no se des-normalizaban al leerse (`$schema` volvía como `$$schema`).
- El servidor de telemetría re-codificaba cada frame por cliente y los clientes atascados
  consumían CPU hasta llenar el búfer del kernel.
- Un handler de telemetría con mucho atraso podía monopolizar el bucle de eventos: ahora cede
  cada 32 frames. Nuevo `TelemetryServer.stats()`.
- La lectura de un paquete de modelo con CRC o stream comprimido corrupto lanzaba
  `zipfile.BadZipFile` en lugar de `PackageIntegrityError`, y en Python 3.10/3.11 un bit de
  cifrado volteado lanzaba `RuntimeError` (ambos encontrados por *fuzzing*).
- Revisión de la Capa 3:
  - Dos `rollback_model` seguidos regresaban a la versión que se acababa de revertir; ahora
    retroceden en la historia y una versión revertida solo vuelve con `to_version`.
  - Un paquete `pickle` válido podía rechazarse al cargarlo porque volver a serializar el modelo
    no da los mismos bytes (p. ej. conjuntos con *hash randomization*). Ahora se conservan los
    bytes verificados del modelo.
  - Un paquete con hashes correctos pero contenido mal formado lanzaba `TypeError`/`KeyError`;
    ahora lanza `PackageIntegrityError`.
  - La validación fallaba si el candidato tenía una columna de entrada que el campeón no
    declara: cada modelo empaquetado recibe solo las columnas de su contrato de entrada.
  - `ConceptDrift` trata las etiquetas 0/1 enteras como clasificación (antes usaba Welch).
  - `Predictor` con monitor de drift fallaba con entradas columnares; un micro-batch rechazado
    en streaming se contaba dos veces; un `Content-Length` no numérico cerraba la conexión sin
    respuesta (ahora 400).
  - Un modelo que devolvía un generador o valores sueltos producía errores internos; ahora se
    acepta cualquier iterable de filas y lo demás es `ServingError`.
  - `sweep` ocultaba un fallo al guardar un run; ahora se propaga.
  - `run.rng()` devolvía un generador nuevo en cada llamada (repetía los mismos números).
  - La promoción comprueba además que el reporte guardado sea el mismo con el que se registró.

[Unreleased]: https://github.com/ChristopherArgenis/datakern/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/ChristopherArgenis/datakern/releases/tag/v0.1.0
