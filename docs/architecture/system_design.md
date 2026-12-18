# Diseño del sistema

Referencia formal: *datakern — Especificación Arquitectónica y Técnica del Meta-Framework*.
Este documento describe cómo está implementado el código hoy y qué falta por bloque.

## Capas y paquetes

```
import datakern                      -> API superior (src/datakern/__init__.py)
├── contracts/   Capa 1: tipos, esquemas, contratos, validador, manifiestos
├── state/       Motor de estados tipo Git (object store, commits, ramas, diff, rollback)
├── roles/       RBAC, tokens firmados, ramas protegidas, auditoría, workspaces por rol
├── core/        Orquestador DAG, checkpoints, registros de ejecución, scheduler, engine, excepciones
├── analytics/   Capa 2: expresiones, LazyFrame + optimizador, Matrix, métricas, feature snapshots
├── ml/          Capa 3: tracking, validación, paquetes de modelo, registro, serving
├── telemetry/   Ring buffer, framing binario/JSON, servidor WebSocket autenticado
└── deploy/      Router híbrido, worker, targets proceso/contenedor/serverless, HybridExecutor
```

Regla de dependencias (sin ciclos): `core.exceptions` ← `_canonical` ← `contracts` ← `state` ← `roles`.
`core.dag/engine/scheduler/checkpoint/runs` no dependen de `contracts` ni de `state`; `datakern.core`
carga sus submódulos de forma perezosa (PEP 562) para que `core.exceptions` sea importable desde
cualquier capa sin ciclos.

## Serialización canónica (`datakern/_canonical.py`)

Todo hash del sistema se calcula sobre una codificación JSON canónica:
claves ordenadas, sin espacios, UTF-8 estricto, `allow_nan=False`. Los valores sin
representación JSON se etiquetan (`{"$float": "nan"}`, `{"$datetime": ...}`, `{"$bytes": ...}`…)
y las claves de usuario que empiezan con `$` se escapan con `$$`, de modo que la
codificación es **inyectiva**: un dato de usuario nunca colisiona con una etiqueta.

La identidad de un dataset es `SHA-256(JSONL canónico de sus filas)`. Ese mismo valor es:

* `dataset.hash_sha256` del manifiesto, y
* el id del objeto `data` en el object store,

por lo que un manifiesto puede resolverse directamente contra el repositorio.

## Motor de estados (`datakern/state`)

Layout en disco (`<root>/.datakern/`):

| Ruta | Contenido |
| :--- | :--- |
| `HEAD` | `ref: refs/heads/<rama>` o un commit id (HEAD desacoplado) |
| `refs/heads/<rama>` | commit id de la punta de la rama |
| `logs/refs/heads/<rama>` | reflog JSONL: cada movimiento del puntero (auditoría) |
| `objects/ab/cdef…` | `zlib(tipo + NUL + payload)`, direccionado por `SHA-256(payload)` |
| `index.json` | área de staging: dataset → snapshot id (`null` = borrado) |
| `lock` | lock inter-proceso: `flock(2)` (lo libera el kernel si el proceso muere); `O_CREAT|O_EXCL` con ruptura de locks huérfanos donde no hay `fcntl` |
| `audit.log` | bitácora de autorización encadenada por hash (ver *Gobernanza*) |

Tipos de objeto: `data` (filas), `snapshot` (esquema inferido o del contrato, estadísticas,
referencia al contrato, manifiesto embebido) y `commit` (árbol nombre→snapshot, padres,
autor, mensaje, metadatos).

Garantías:

* **Inmutabilidad**: los objetos nunca se reescriben ni se borran; al leer se verifica que
  el contenido coincide con su hash (`ObjectIntegrityError` si no). La deduplicación tampoco
  confía a ciegas: si el objeto ya existe se verifica, y si está corrupto o fue plantado con
  otro contenido se repara al reescribirlo.
* **Atomicidad**: escrituras con archivo temporal + `fsync` + `os.replace`; la construcción
  del árbol y la actualización de la rama ocurren bajo un lock reentrante (hilos) + lock de
  archivo (procesos), con compare-and-swap del puntero.
* **Rollback determinista**: mover el puntero de la rama a un commit anterior; queda en el
  reflog y es reversible (roll-forward).
* **Diff estructural y estadístico**: columnas añadidas/eliminadas, cambios de tipo y de
  nulabilidad, delta de filas, desplazamiento de media en σ, ratio de varianza y de
  cardinalidad, con `alerts()` configurables.

Revisiones aceptadas: `HEAD`, nombre de rama, id completo o prefijo (≥ 4 hex), sufijos `~N` y `^`.

## Gobernanza (`datakern/roles`)

Denegación por defecto. Una política es un mapeo rol → permisos; roles o permisos
desconocidos hacen fallar la carga (un error tipográfico nunca amplía el acceso).
El principal activo vive en una `ContextVar`, así que no se filtra entre hilos ni tareas
asyncio. Los workspaces (`DataEngineerWorkspace`, `DataAnalystWorkspace`,
`DataScientistWorkspace`, `PlatformAdminWorkspace`) comprueban permisos antes de tocar el
repositorio.

* **Ramas protegidas** (`protected_branches`, por defecto `main`): escribir en ellas es un
  despliegue y exige, además de `state:commit`, un permiso de despliegue: `deploy:ingestion`
  (ingeniería), `deploy:reporting` (vistas analíticas) o `deploy:production`. El commit se hace
  con `expected_branch`: si HEAD cambió de rama entre la comprobación y la escritura, falla.
* **Promoción** (`PlatformAdminWorkspace.promote`): sólo *fast-forward* (nunca reescribe la
  historia de producción); con `require_manifests=True` exige que todo dataset nuevo o cambiado
  tenga manifiesto y que éste siga coincidiendo con los datos. `rollback` exige
  `deploy:rollback`.
* **Auditoría**: cada decisión (concedida o denegada) se añade a `.datakern/audit.log` (JSONL).
  Cada entrada lleva `prev` = SHA-256 de la línea anterior; `audit_log(verify=True)` detecta
  ediciones, borrados o reordenamientos, además de JSON inválido. Contra truncado de la cola o
  reescritura completa: `audit_head()` devuelve `(entradas, sha256 de la última línea)`; guardado
  fuera del repositorio (otro sistema, un ticket, un log WORM) y pasado como
  `audit_log(anchor=...)` detecta ambos casos. La cadena no está firmada: sin ancla externa,
  quien pueda reescribir el archivo entero puede regenerarla.
* **Tokens** (`roles/tokens.py`): `HMAC-SHA256` sobre un payload JSON (`sub`, `roles`, `iat`,
  `exp`, `aud`, `jti`) con secreto ≥ 32 bytes, comparación en tiempo constante, audiencia
  obligatoria por servicio (`datakern-telemetry`, `datakern-serverless`) y re-validación de roles.

## Orquestación (`datakern/core`)

`DAG` valida nombres, dependencias y ciclos (stdlib `graphlib`), calcula niveles paralelos,
ancestros/descendientes, subgrafos mínimos y el camino crítico (`critical_path`). `Engine.run`
ejecuta el plan por etapas sobre un `Executor` (`LocalExecutor`, `ThreadExecutor` o
`HybridExecutor`, ver *Infraestructura híbrida*). Con `telemetry=` (p. ej. un `TelemetryStream`)
emite eventos `run_started`, `node_started`, `node_cached`, `node_finished` (duración y target),
`node_failed` y `run_finished`; un fallo de telemetría nunca afecta a la ejecución.

### Checkpoints y reanudación selectiva (`core/checkpoint.py`)

La clave de checkpoint de un nodo describe *qué* calcula, no *cuándo*:

```
key = SHA-256(nombre, fingerprint del código, version, hashes de las salidas de sus dependencias)
```

* **Fingerprint del código**: fuente normalizada (o bytecode si no hay fuente) + valores capturados
  (argumentos por defecto y variables de closure serializables). Un valor capturado no serializable
  sólo aporta su tipo: para esos nodos se usa `version=`.
* **Invalidación automática**: si cambia un nodo, cambia su salida y por tanto las claves de todos
  sus descendientes. Lo que no cambió se restaura del almacén.
* **`force=[...]`** recalcula nodos concretos; si su salida resulta idéntica, los descendientes
  siguen en caché (direccionamiento por contenido).
* **`volatile=True`** para nodos que leen fuentes externas mutables (siempre se recalculan);
  **`checkpoint=False`** para no persistir una salida.
* **Fallos**: el resto de la etapa termina y se persiste, se guarda un registro `failed` y
  `NodeExecutionError.partial` lleva los resultados parciales. Re-ejecutar retoma desde ahí.
* **Códecs**: `json` (canónico, por defecto, seguro ante almacenes no confiables) o `pickle`
  (objetos arbitrarios; sólo con almacenes confiables). El códec lo decide el nodo, nunca el
  archivo almacenado, y al restaurar se verifica el hash del payload: un checkpoint alterado se
  descarta y el nodo se recalcula. El almacén garantiza **integridad** (corrupción); la
  **autenticidad** frente a quien puede escribir en él (firmas) no está cubierta todavía: con el
  códec `pickle`, el almacén debe ser tan confiable como el código.

Almacenes: `MemoryCheckpointStore` y `LocalCheckpointStore` (`.datakern/checkpoints/` cuando se
usa `repo.engine()` o `datakern.run(dag)`).

### Registros de ejecución y linaje (`core/runs.py`)

Cada ejecución escribe `.datakern/runs/<execution_id>.json` con, por nodo: estado
(`computed`/`cached`/`seeded`/`failed`), clave, hash del código, hashes de entrada y de salida y
duración, más un `record_sha256`. Encadenar hashes de salida con hashes de entrada da el linaje
completo (`RunRecord.lineage_of(nodo)`).

## Infraestructura híbrida (`datakern/deploy`)

Ubicación de cada nodo (`HybridExecutor.place`), por orden:

1. `resources={"target": "local" | "container" | "serverless"}` fuerza el destino.
2. Cualquier clave de `ResourceProfile` (`gpu`, `memory_mb`, `stateful`, `streaming`,
   `expected_duration_s`, `invocations_per_hour`, `latency_sensitive`) pasa por la matriz de
   decisión `route()`.
3. Si no, local (pool de hilos). Un nodo enviado a un target no configurado falla: un trabajo
   con GPU nunca cae silenciosamente en un portátil.

Las funciones remotas viajan **por referencia** (`modulo:qualname`, `callable_ref`), nunca como
pickle de código: deben estar definidas a nivel de módulo (lambdas y closures se rechazan). El
lado remoto sólo importa módulos de una **lista blanca** (prefijos), rechaza nombres privados
(`_x`) y exige que el objeto sea una función *definida* en ese módulo (`os.system` o un
`hybrid_nodes.os.system` re-exportado no pasan).

| Target | Aislamiento | Transporte | Códecs |
| :--- | :--- | :--- | :--- |
| `ProcessTarget` | intérprete nuevo, entorno mínimo | directorio de tarea | json, pickle |
| `ContainerTarget` | Docker/Podman: `--network none`, `--read-only`, `--cap-drop ALL`, `no-new-privileges`, usuario no-root (root → 65534), código montado `ro`; `docker kill` al expirar | directorio de tarea | json, pickle |
| `ServerlessTarget` | proveedor FaaS (`LocalServerlessProvider` emulado, `HttpServerlessProvider`, `lambda_handler`) | `datakern.invoke/1` (JSON) | sólo json |

*Protocolo de directorio* (`deploy/worker.py`): `task.json` + `inputs.bin` → `result.json` +
`output.bin`; el host verifica `output_sha256`. El códec del resultado lo decide **el host**
(el que pidió al encolar la tarea), nunca `result.json`: un contenedor comprometido no puede
forzar que el host deserialice pickle. `result.json` está limitado a 1 MiB y debe ser un objeto. Los errores remotos se re-lanzan como
`RemoteExecutionError` con tipo y traceback remotos; el tiempo límite como
`ComputeTimeoutError`.

*Emulador serverless*: arranques en frío (`cold_start_s`), instancias calientes reutilizables,
escala a cero tras `idle_timeout_s`, concurrencia máxima (`on_throttle="wait"|"error"`), timeout
por invocación y métricas (`invocations`, `cold_starts`, `throttles`, `timeouts`,
`peak_concurrency`). *Gateway HTTP* (`serve_gateway`): token con audiencia `datakern-serverless`
y permiso `compute:serverless`; 401/403/413/400 según el caso; cuerpo ≤ 16 MiB.

Los nodos remotos usan checkpoints y linaje igual que los locales; el `RunRecord` guarda además
`placement` (target, imagen/función, motivos de la decisión, arranque en frío).

`Dockerfile`: imagen del worker sobre `python:3.12-slim` fijada por digest, sin `pip install`,
usuario 65534. Para no montar código del host: imagen derivada con los módulos del pipeline y
`ContainerTarget(image=..., mount_code=False, allowed_modules=[...])`.

## Telemetría (`datakern/telemetry`)

Productores → `TelemetryStream.emit` (binario) / `emit_event` (JSON, `kind=1`) → `RingBuffer`
(O(1), nunca bloquea; si está lleno se sobrescribe lo más antiguo). `TelemetryServer` corre su
propio bucle asyncio en un hilo y sólo **lee** los buffers:

* `ws://host:port/streams/<nombre>`; eventos → mensajes de texto JSON (con `seq`), el resto →
  mensajes binarios con el frame datakern íntegro.
* Un cliente lento pierde los frames más viejos y recibe `{"event": "dropped", "count": n}`;
  el productor no se entera.
* Autenticación: `Authorization: Bearer <token>` o, para navegadores, primer mensaje
  `{"token": ...}` en `auth_timeout_s`. Audiencia `datakern-telemetry` + `telemetry:read`.
  Cierres: 4401 token inválido, 4403 sin permiso, 4404 stream desconocido, 4429 demasiados
  clientes. Sin secreto el servidor no arranca salvo `insecure_no_auth=True` explícito.
* Cada frame se convierte a su forma de red **una sola vez** y se comparte entre clientes
  (caché acotada a 2× la capacidad del buffer): el coste por cliente es sólo el envío.
* `send_buffer_bytes` (256 KiB por defecto) acota el búfer de envío del kernel por socket: un
  cliente que deja de leer satura pronto su socket, pasa a perder frames y deja de costar CPU.
* Equidad: un handler cede el bucle cada `FAIR_SHARE_FRAMES` (32) envíos, así un cliente con
  mucho atraso no monopoliza el servidor. `stats()` expone clientes conectados y frames
  enviados/perdidos acumulados (para monitoreo).

## Analítica (`datakern/analytics`, Capa 2)

Guía de uso: [`docs/guides/capa2.md`](../guides/capa2.md). Depende de `core.exceptions`,
`_canonical`, `contracts` y `state`; `roles` la importa de forma perezosa.

- **`expr.py`**: árbol de expresiones inmutable (`Col`, `Lit`, `BinOp`, `Unary`, `Func`, `Case`,
  `Alias`, `Agg`). Cada nodo se compila una vez a un *closure* y se cachea; los nulos se
  propagan como en SQL y los errores de tipo lanzan `ExpressionError`. `to_dict()` da una forma
  canónica, y de ahí la huella; `expr_from_dict` la reconstruye con una lista blanca de nodos,
  sin `eval` y con profundidad máxima de 256.
- **`lazy.py`**: plan lógico de nodos congelados (`Scan`, `Filter`, `Select`, `WithColumns`,
  `Aggregate`, `Sort`, `Limit`, `Distinct`, `Join`, `Rename`, `Concat`); cada nodo calcula su
  esquema al construirse. `optimize = pushdown → prune → topk`: el *pushdown* mueve solo un
  prefijo de la conjunción y reparte entre los dos lados de una unión `inner`; la poda propaga
  las columnas requeridas hasta el `Scan`; `Sort+Limit` pasa a `TopK` con montículo estable.
  La ejecución es un generador por nodo. Un `Scan` de repositorio guarda el id del *snapshot*,
  y la huella del plan incluye esa identidad.
- **`matrix.py`**: álgebra densa mínima en Python puro y `to_numpy()` opcional.
- **`metrics.py`**: `Metric` y `RatioMetric` con huella sobre la definición canónica (sin los
  campos de documentación). `MetricRegistry` rechaza un `name@version` repetido con otra huella;
  se persiste como dataset `metrics.registry` y la huella se verifica al cargar.
- **`features.py`**: `FeatureSet` → consulta perezosa; `freeze` valida la entidad, aplica
  muestreo y *split* por SHA-256 y calcula los metadatos. `FeatureSnapshot.materialize` escribe
  `features.<n>.<partición>` y `features.<n>.meta`, certificados si hay contrato. `verify`
  recalcula desde el *snapshot* fijado de la fuente.

Permisos nuevos: `metric:define` (ingeniero, analista, admin) y `feature:snapshot` (ingeniero,
analista, científico, admin).

## Ciencia de datos e inferencia (`datakern/ml`, Capa 3)

Guía de uso: [`docs/guides/capa3.md`](../guides/capa3.md). Depende de `core.exceptions`,
`contracts`, `analytics` y `state`; `roles` la usa, y `ml.serving` importa `roles.tokens` y
`roles.rbac` de forma perezosa (solo el servidor HTTP).

- **`inference.py`**: `InferenceContract` (contratos de entrada y salida de una versión de
  modelo). Antes vivía en `roles.scientist`, que lo sigue re-exportando.
- **`models.py`**: protocolo `predict(rows)` y sabor `state` (`to_state`/`from_state`). Las
  clases se resuelven por `módulo:qualname` contra una lista blanca, que siempre incluye
  `datakern.ml.models`, y deben ser clases públicas definidas en ese módulo. Modelos
  incluidos: logística por descenso de gradiente, ridge por ecuaciones normales y un
  clasificador de mayoría como línea base.
- **`tracking.py`**: `Run`, el context manager que confirma `completed` o `failed` en la rama
  donde empezó.
  - Registra parámetros inmutables, historial de métricas por paso, entradas fijadas
    (`dataset@snapshot` o *feature snapshot* + hash de partición), entorno, huella de código
    y artefactos por SHA-256.
  - El workspace le inyecta un `reader` que verifica permisos y un `committer` que hace el
    commit con `branch=`.
- **`evaluation.py`**: estadística en Python puro (PSI, KS asintótico, z de proporciones,
  Welch con aproximación normal, *bootstrap* pareado, Page-Hinkley) y métricas. Los `Check`
  producen `CheckResult`; `ValidationReport` lleva el `subject` (huella del paquete), su
  propia huella y una verificación de consistencia al deserializar.
- **`packaging.py`**: zip determinista (fecha fija, entradas ordenadas, permisos fijos) con
  `datakern-package.json` (formato, nombre, versión, sabor, SHA-256 por archivo y huella).
  `_read_verified` valida tamaños, conjunto exacto de archivos y hashes sin deserializar, y
  convierte cualquier error de zip o zlib en `PackageIntegrityError`. La transformación de
  entrada son expresiones de la Capa 2 serializadas.
- **`registry.py`**: funciones puras que calculan los datasets de un registro, promoción o
  rollback. La promoción reutiliza el *snapshot* del paquete de la rama origen (no copia
  bytes) y lo verifica con `verify_package`, sin deserializar.
- **`serving.py`**: `Predictor` (seguro entre hilos), `DriftMonitor`, `batch_predict`,
  `serve_models`/`ModelClient` (HTTP/JSON, `ThreadingHTTPServer`, tokens con audiencia
  `datakern-serving`) y `StreamScorer` (iterador y `asyncio`). Frames binarios
  `>fId` (latencia, filas, primera salida numérica) con *kind* 2.

`Repository.commit(..., branch=)` permite confirmar sobre otra rama sin hacer *checkout*. Lo
usan los runs y la promoción de modelos, y exige `include_staged=False`.

Permiso nuevo: `model:invoke` (todos los roles), necesario para cargar modelos, hacer scoring
batch e invocar el servidor.

## CLI, CI/CD y empaquetado

`datakern` (o `python -m datakern`) expone, con códigos de salida pensados para CI
(`0` ok, `1` chequeo fallido, `2` error de uso):

| Comando | Uso |
| :--- | :--- |
| `validate CONTRATO DATOS` | valida `.json`, `.jsonl`/`.ndjson` o `.csv` (con coerción de tipos por esquema) |
| `certify CONTRATO DATOS -o M` | valida y emite manifiesto |
| `verify MANIFIESTO DATOS` | comprueba datos contra un manifiesto |
| `lint-contracts RUTAS…` | contratos parseables; un mismo `id@versión` nunca con dos definiciones |
| `fsck` | integridad del object store + cada manifiesto embebido contra sus datos |
| `log`, `runs` | historial de commits y de ejecuciones (linaje) |

La CI (`.github/workflows/ci.yml`) tiene cinco jobs: tests en Python 3.10–3.13 (ruff, mypy
estricto, pytest), **contratos y linaje** (lint estricto, certify/verify del dataset de referencia,
suite adversaria, manifiestos como artefactos), **cómputo híbrido y telemetría** (imagen del
worker, integración con Docker, prototipo), **benchmarks** (`--quick --check`, resultados como
artefacto) y **paquete reproducible**. `release.yml` se dispara sólo con un tag `v*`: repite la
construcción reproducible, comprueba que el tag coincide con `__version__`, adjunta
`SHA256SUMS` y publica en PyPI por *trusted publishing* (OIDC, sin tokens guardados).

**Empaquetado determinista** (`tools/reproducible_build.py`): construye wheel y sdist desde una
copia limpia de los archivos versionados en git, en un virtualenv aislado con el backend fijado
y verificado por hash (`tools/build-requirements.txt`), y normaliza los archivos (orden de
entradas, timestamps = `SOURCE_DATE_EPOCH` del último commit, permisos, cabecera gzip). `--check`
construye dos veces y exige bytes idénticos. Emite `SHA256SUMS` y `build-manifest.json`.

## Pendiente por bloque

| Bloque | Fechas | Alcance |
| :--- | :--- | :--- |
| 1 | 10–24 dic | ✅ paquete base, contratos, manifiestos, estado Git, interfaces por rol |
| 2 | 26–31 dic | ✅ checkpoints por nodo y reanudación selectiva, registros de linaje, CLI, CI/CD de contratos y linaje, empaquetado determinista |
| 3 | 2–24 ene | ✅ ejecutores proceso/contenedor/serverless + `HybridExecutor`, transporte WebSocket autenticado, tokens, ramas protegidas, promoción y auditoría encadenada, prototipo integrado (`examples/prototype.py`) |
| 4 | febrero | ✅ validación adversaria (concurrencia, `SIGKILL`, fuzzing, caos de red, auditoría de seguridad), benchmarks comparativos, casos de uso ejecutables, documentación y guías de contribución, release 0.1.0 preparado |

| Capa 2 | — | ✅ evaluación perezosa con optimizador, métricas declarativas versionadas, *feature snapshots* reproducibles |

| Capa 3 | — | ✅ tracking de entrenamiento y *sweeps*, validación (degradación, drift de datos y de concepto, latencia), paquetes de modelo verificables, registro staging → producción → rollback, *serving* batch, RPC y streaming |

Fuera del cronograma del documento (siguiente trabajo): conectores de Capa 1 (parquet, bases de
datos, streaming) y aceleración opcional con motores columnares o librerías de ML externas.

## Validación adversaria (Bloque 4)

`tests/adversary/` (marcador `adversary`) ataca cada vector del §6 y fija como regresión los
fallos que encontró:

| Batería | Qué hace | Fallo encontrado y corregido |
| :--- | :--- | :--- |
| `test_state_concurrency.py` | 64 hilos con 2000 operaciones mezcladas; 6 procesos `spawn` con commits y auditoría; `SIGKILL` a escritores a mitad de commit; objeto con colisión plantado | un `SIGKILL` dejaba el lock huérfano 300 s → `flock`; un objeto plantado nunca se reparaba → verificación en deduplicación |
| `test_data_fuzz.py` | 40 semillas × 14 tipos de corrupción; 20 000 valores por la serialización canónica; 500 ingestas rechazadas | — (el estado queda byte a byte intacto y sin fugas de memoria) |
| `test_telemetry_chaos.py` | proxy TCP con latencia, *resets* y truncado; 40 clientes saturados | re-codificación JSON por cliente (40×) → caché compartida; clientes atascados costaban CPU hasta llenar 4 MB de búfer → `SO_SNDBUF` |
| `test_security_audit.py` | falsificación de tokens, escalada entre roles, TOCTOU de rama, manifiestos con claves inyectadas, bombas JSON, YAML con objetos Python, *path traversal*, worker comprometido, truncado de auditoría | contenedor podía forzar pickle en el host → códec decidido por el host; manifiestos aceptaban claves no firmadas → parseo estricto; objetos guardados no se des-normalizaban (`$$schema`); truncado de la auditoría indetectable → ancla `audit_head` |

