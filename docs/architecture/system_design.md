# Diseño del sistema

Referencia formal: *datakern — Especificación Arquitectónica y Técnica del Meta-Framework*.
Este documento describe cómo está implementado el código hoy y qué falta por bloque.

## Capas y paquetes

```
import datakern                      -> API superior (src/datakern/__init__.py)
├── contracts/   Capa 1: tipos, esquemas, contratos, validador, manifiestos
├── state/       Motor de estados tipo Git (object store, commits, ramas, diff, rollback)
├── roles/       RBAC + workspaces por rol (ingeniería, analítica, ciencia)
├── core/        Orquestador DAG, checkpoints, registros de ejecución, scheduler, engine, excepciones
├── telemetry/   Ring buffer, framing binario/JSON, servidor WebSocket (Bloque 3)
└── deploy/      Router híbrido contenedor/serverless y targets (Bloque 3)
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
| `lock` | lock inter-proceso (`O_CREAT|O_EXCL`) |

Tipos de objeto: `data` (filas), `snapshot` (esquema inferido o del contrato, estadísticas,
referencia al contrato, manifiesto embebido) y `commit` (árbol nombre→snapshot, padres,
autor, mensaje, metadatos).

Garantías:

* **Inmutabilidad**: los objetos nunca se reescriben ni se borran; al leer se verifica que
  el contenido coincide con su hash (`ObjectIntegrityError` si no).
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
`DataScientistWorkspace`) comprueban permisos antes de tocar el repositorio.

## Orquestación (`datakern/core`)

`DAG` valida nombres, dependencias y ciclos (stdlib `graphlib`), calcula niveles paralelos,
ancestros/descendientes, subgrafos mínimos y el camino crítico (`critical_path`). `Engine.run`
ejecuta el plan por etapas sobre un `Executor` (`LocalExecutor` o `ThreadExecutor`).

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
  **autenticidad** frente a quien puede escribir en él (firmas) llega con el RBAC del Bloque 3.

Almacenes: `MemoryCheckpointStore` y `LocalCheckpointStore` (`.datakern/checkpoints/` cuando se
usa `repo.engine()` o `datakern.run(dag)`).

### Registros de ejecución y linaje (`core/runs.py`)

Cada ejecución escribe `.datakern/runs/<execution_id>.json` con, por nodo: estado
(`computed`/`cached`/`seeded`/`failed`), clave, hash del código, hashes de entrada y de salida y
duración, más un `record_sha256`. Encadenar hashes de salida con hashes de entrada da el linaje
completo (`RunRecord.lineage_of(nodo)`).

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

La CI (`.github/workflows/ci.yml`) tiene tres jobs: tests en Python 3.10–3.13 (ruff, mypy
estricto, pytest), **contratos y linaje** (lint estricto, certify/verify del dataset de referencia,
suite adversaria, manifiestos como artefactos) y **paquete reproducible**.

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
| 3 | 2–24 ene | ejecutores contenedor/serverless, transporte WebSocket, RBAC completo y ramas protegidas, prototipo integrado |
| 4 | febrero | baterías de estrés y caos, benchmarks, documentación, lanzamiento |
