# Desarrollo asistido con Claude Code

## Contexto mínimo para un agente

1. La especificación técnica es la referencia; `docs/architecture/system_design.md` describe
   el estado real del código y lo pendiente por bloque.
2. Código fuente en `src/datakern`, tests en `tests/{unit,integration,adversary}`.
3. Antes de entregar: `make check` (ruff, `mypy --strict`, pytest) debe pasar.

## Convenciones

* Python ≥ 3.10, `from __future__ import annotations` en cada módulo.
* El núcleo no añade dependencias sin justificarlo en `pyproject.toml`.
* Todo error intencional hereda de `datakern.core.exceptions.DatakernError`.
* Todo hash usa `datakern._canonical` (nunca `json.dumps` directo).
* Estricto por defecto: nada desconocido se ignora en silencio (claves, roles, permisos).
* Código y docstrings en inglés; documentación de usuario en español.
* Cada vector adversario de la sección 6 tiene su test en `tests/adversary/`.

## Plantillas de instrucciones por bloque

```bash
claude "Bloque 2: implementa checkpoints por nodo en src/datakern/core/engine.py \
persistidos en el repositorio de estado, con reanudación selectiva que no recompute \
nodos válidos. Añade tests en tests/unit/test_dag.py y actualiza system_design.md."
```

```bash
claude "Bloque 3: implementa TelemetryServer.serve con websockets, consumiendo \
Subscription.poll sin bloquear al productor. Quita el skip de \
tests/integration/test_telemetry_ws.py."
```
