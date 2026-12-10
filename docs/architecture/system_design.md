# Diseño del sistema

Referencia formal: *datakern — Especificación Arquitectónica y Técnica del Meta-Framework*.
Este documento describe cómo está implementado el código hoy y qué falta por bloque.

## Capas y paquetes

```
import datakern                      -> API superior (src/datakern/__init__.py)
├── contracts/   Capa 1: tipos, esquemas, contratos, validador, manifiestos
├── state/       Motor de estados tipo Git (object store, commits, ramas, diff, rollback)
├── roles/       RBAC + workspaces por rol (ingeniería, analítica, ciencia)
├── core/        Orquestador DAG, scheduler, engine, jerarquía de excepciones
├── telemetry/   Ring buffer, framing binario/JSON, servidor WebSocket (Bloque 3)
└── deploy/      Router híbrido contenedor/serverless y targets (Bloque 3)
```

Regla de dependencias (sin ciclos): `core.exceptions` ← `_canonical` ← `contracts` ← `state` ← `roles`.
`core.dag/engine/scheduler` no dependen de `contracts` ni de `state`.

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
ancestros/descendientes y subgrafos mínimos. `Engine.run` ejecuta el plan por etapas sobre un
`Executor` (`LocalExecutor` o `ThreadExecutor`).

## Pendiente por bloque

| Bloque | Fechas | Alcance |
| :--- | :--- | :--- |
| 1 | 10–24 dic | ✅ paquete base, contratos, manifiestos, estado Git, interfaces por rol |
| 2 | 26–31 dic | checkpoints por nodo y reanudación selectiva, CI/CD de linaje, empaquetado determinista |
| 3 | 2–24 ene | ejecutores contenedor/serverless, transporte WebSocket, RBAC completo y ramas protegidas, prototipo integrado |
| 4 | febrero | baterías de estrés y caos, benchmarks, documentación, lanzamiento |
