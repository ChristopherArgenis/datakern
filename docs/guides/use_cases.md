# Casos de uso

Tres escenarios completos y ejecutables en `examples/use_cases/`. Cada uno es un script
autocontenido (sin datos externos) con una función `main()` que devuelve un resumen; la CI los
ejecuta como pruebas de integración (`tests/integration/test_use_cases.py`).

```bash
PYTHONPATH=src python examples/use_cases/certified_etl.py
PYTHONPATH=src python examples/use_cases/ml_experiment.py
PYTHONPATH=src python examples/use_cases/live_inference.py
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
ventana). Un módulo de deriva completo pertenece a la Capa 3, aún pendiente.
