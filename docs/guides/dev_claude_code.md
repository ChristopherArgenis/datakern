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

Antes de publicar cambios de empaquetado: `make dist-check` (necesita red para instalar el
backend fijado en un virtualenv aislado).

```bash
claude "Bloque 4: añade a tests/adversary una batería de caos para TelemetryServer \
(latencia y pérdida de paquetes con un proxy TCP) y mide p99 de entrega con \
1 000 clientes; no cambies la API pública."
```
