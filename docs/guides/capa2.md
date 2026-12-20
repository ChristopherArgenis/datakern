# Capa 2 — Analítica y exploración

La Capa 2 de la especificación (§3) tiene tres piezas, todas en `datakern.analytics` y
expuestas también desde `import datakern as dk`:

| Pieza | Módulo | Qué resuelve |
| :--- | :--- | :--- |
| Transformación con evaluación perezosa | `analytics.expr`, `analytics.lazy`, `analytics.matrix` | consultas tabulares que se optimizan antes de ejecutarse y leen un *snapshot* fijo |
| Estandarización de métricas | `analytics.metrics` | un indicador = una definición versionada; nunca dos cálculos distintos con el mismo nombre |
| Preparación reproducible | `analytics.features` | particiones y vistas congeladas (*feature snapshots*) con metadatos de muestreo |

El núcleo sigue siendo Python puro: no hace falta pandas, polars ni numpy. `Matrix.to_numpy()`
usa numpy solo si está instalado.

El caso de uso [`examples/use_cases/analytics_layer2.py`](../../examples/use_cases/analytics_layer2.py)
recorre las tres piezas de principio a fin.

## 1. Consultas perezosas

```python
import datakern as dk
from datakern import col, count_rows

orders = dk.lazy("orders")            # fijado al snapshot actual de "orders"
customers = dk.lazy("customers")

q = (
    orders.join(customers, on="customer_id")
    .filter((col("status") == "paid") & (col("country") == "MX"))
    .group_by("day")
    .agg(col("amount").sum().alias("revenue"), count_rows().alias("orders"))
    .sort("day")
)
print(q.explain())                    # plan optimizado
rows = q.collect()                    # list[dict]
```

Nada se lee hasta `collect()`, `iter_rows()`, `first()`, `count()` o `to_matrix()`. El plan
lógico se valida al construirlo: una columna inexistente o un tipo incompatible falla en la
línea que lo introduce, no al ejecutar.

**Optimizador.** `explain()` muestra el plan después de tres reescrituras:

- *Predicate pushdown*: los filtros bajan por debajo de `with_columns`, `sort`, `rename`,
  `concat` y uniones. En una unión `inner` el filtro se reparte entre ambos lados; en una `left`
  los predicados sobre columnas de la derecha se quedan arriba, porque bajarlos cambiaría filas
  descartadas por filas completadas con nulos. Solo baja un **prefijo** de la conjunción, así
  que `(col("x") != "n/a") & (col("x").cast("int64") > 3)` nunca evalúa el `cast` antes de su
  guarda.
- *Projection pruning*: cada nodo pide a su entrada solo las columnas que usa; el `SCAN` indica
  cuántas columnas se podaron.
- *Top-K*: `sort(...).limit(k)` se ejecuta con un montículo de tamaño `k` y es estable.

Una batería de *fuzzing* (`tests/adversary/test_optimizer_fuzz.py`) genera planes aleatorios y
exige que el resultado optimizado sea idéntico al no optimizado; `DK_FUZZ_SEEDS=5000` amplía
la búsqueda.

**Semántica de nulos.** Como en SQL: un nulo se propaga por la aritmética y las comparaciones,
`&`, `|` y `~` usan lógica de tres valores, la división entre cero da nulo y `filter` descarta
las filas donde el predicado no es `True`. Las agregaciones ignoran nulos (`sum` de nada es 0;
`std` y `var` son muestrales). Usar `and`/`or`/`not` de Python sobre expresiones lanza un error
explicativo.

**Reproducibilidad.** `lf.fingerprint` resume el plan y la identidad de cada fuente
(`dataset@snapshot`); `lf.sources()` da esa lista para el linaje. Un `LazyFrame` construido
sobre el repositorio sigue leyendo el mismo *snapshot* aunque lleguen datos nuevos.

**Matrices.** `lf.to_matrix(["a", "b"], nulls="drop")` produce una `Matrix` con producto,
transpuesta, medias, desviaciones y estandarización, o `to_numpy()`.

## 2. Métricas declarativas y versionadas

Las métricas se declaran en YAML o JSON (ver [`configs/metrics/retention.yaml`](../../configs/metrics/retention.yaml)):

```yaml
metrics:
  - name: revenue
    version: 1.1.0
    dataset: orders
    measure: {sum: amount}
    filter: [[status, "==", paid]]
    dimensions: [day, country]
    unit: MXN
    description: Ingreso neto, sin reembolsos.

  - name: paid_orders
    version: 1.0.0
    dataset: orders
    measure: {count_rows: true}
    filter: [[status, "==", paid]]
    dimensions: [day, country]

  - name: aov
    version: 1.0.0
    ratio: {numerator: revenue@1.1.0, denominator: paid_orders@1.0.0}
    dimensions: [day, country]
```

Reglas:

- Una métrica se identifica por `name@version` y se resume en una huella SHA-256 de su
  definición canónica. `description`, `owner` y `tags` no forman parte de la huella.
- **Mismo identificador, misma definición.** Registrar `revenue@1.0.0` con otra medida u otro
  filtro se rechaza con `MetricDefinitionError`; el cambio se publica como versión nueva y ambas
  siguen siendo calculables.
- Solo se puede desglosar por las `dimensions` declaradas.
- Una razón fija las versiones de sus componentes y exige que estos admitan sus dimensiones.
- `measure` admite atajos (`sum`, `mean`, `min`, `max`, `count`, `n_unique`, `std`, `var`,
  `median`, `first`, `last`, `quantile` con `q`, `count_rows`) o una expresión serializada en `{"expr": ...}`.
  No hay `eval`: el deserializador usa una lista blanca de nodos.

```python
reg = dk.MetricRegistry.load(["configs/metrics"])
reg.compute("aov", dk.repo(), by=["day"]).rows
```

En el flujo gobernado lo hace el workspace de analista:

```python
analyst = dk.DataAnalystWorkspace(repo, principal)
analyst.define_metrics("configs/metrics")            # commit de "metrics.registry"
result = analyst.compute_metric("aov", by=["day"])
analyst.publish_metric(result)                       # dataset "metric.aov"
```

El commit publicado lleva en sus metadatos el linaje del resultado: `metric@version`, huella y
`dataset@snapshot` de cada fuente. `define_metrics` requiere el permiso `metric:define`
(ingeniero, analista y administrador); un científico puede calcular métricas pero no definirlas.

En CI, `datakern lint-metrics configs` carga todas las definiciones y falla si alguna es
inválida o si un `name@version` aparece con dos definiciones distintas.

## 3. *Feature snapshots*

```python
churn = dk.FeatureSet(
    name="customer_value",
    version="1.0.0",
    source="orders",
    entity="customer_id",
    filter=col("status") == "paid",
    features={
        "orders": count_rows(),
        "spend": col("amount").sum(),
        "last_day": col("day").max(),
    },
)
split = dk.hash_split({"train": 0.8, "test": 0.2}, seed=2026)
commit, snap = analyst.snapshot_features(churn, split=split, sample=0.5, sample_seed=7)
```

- Las *features* son todas agregadas por entidad (una fila por entidad) o todas por fila; la
  entidad debe ser única y no nula, o el *snapshot* falla.
- `hash_split` asigna cada entidad con SHA-256 de `(seed, entidad)`: el resultado no depende del
  orden de las filas, y una entidad ya asignada **no cambia de partición** cuando llegan datos
  nuevos. `range_split("last_day", {"early": (None, 50), "late": (50, None)})` parte por rangos
  (límite inferior inclusivo, superior exclusivo).
- `sample` toma una fracción determinista por hash de entidad, independiente del *split*.
- Se guardan como datasets `features.<nombre>.<partición>` más `features.<nombre>.meta`, con los
  metadatos: huella del *feature set* y del plan, `dataset@snapshot` de la fuente, método y
  semilla del *split*, fracción de muestreo, filas por partición, hash de datos y resumen de la
  etiqueta.
- Con `contract=...` cada partición se certifica con un manifiesto cuyo linaje apunta al
  *snapshot* de origen.
- `datakern.analytics.features.load(repo, nombre)` reconstruye el *snapshot*;
  `verify(repo, nombre)` lo recalcula desde la fuente fijada y falla si alguna partición no
  coincide con su hash registrado, aunque la fuente haya avanzado.

`snapshot_features` exige `feature:snapshot` y `data:read`, y respeta las ramas protegidas: un
científico no puede escribir en `main`, pero sí en su rama de experimento.

## Límites conocidos

- Ejecución en memoria y en Python puro: pensada para datasets de hasta algunos millones de
  filas, no para competir con motores columnares.
- Un `scan` del repositorio carga el *snapshot* completo antes de podar columnas; la poda ahorra
  memoria en los nodos intermedios, no en la lectura.
- Las razones se calculan con una unión izquierda sobre las dimensiones: un grupo sin
  denominador da nulo.
