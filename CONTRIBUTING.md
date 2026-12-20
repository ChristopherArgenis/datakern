# Contribuir a datakern

¡Gracias por tu interés! datakern es un núcleo pequeño y estricto: preferimos pocas
funciones bien probadas a muchas a medias. Esta guía explica cómo preparar el entorno,
qué se espera de un cambio y cómo se revisa.

## Entorno

```bash
git clone https://github.com/ChristopherArgenis/datakern.git
cd datakern
python -m venv .venv && source .venv/bin/activate
make dev          # pip install -e ".[dev]"
make check        # ruff + mypy --strict + lint de contratos + pytest
```

Python ≥ 3.10. Docker es opcional: sin daemon, las pruebas de `ContainerTarget` se omiten y
el prototipo cae a `ProcessTarget`.

| Comando | Qué hace |
| :--- | :--- |
| `make unit` / `make integration` / `make adversary` | cada suite por separado |
| `make lint` / `make format` / `make typecheck` | estilo y tipos |
| `make bench` | benchmarks rápidos con umbrales (`--quick --check`) |
| `make api-docs` | regenera `docs/reference/api.md` desde el código |
| `make dist-check` | construye dos veces y exige artefactos idénticos byte a byte |

## Qué se espera de un cambio

1. **Una cosa por PR.** Un arreglo, una función o una refactorización, no las tres.
2. **Pruebas.** Todo cambio de comportamiento trae una prueba que falla sin él. Un bug de
   seguridad o de concurrencia va además a `tests/adversary/` como regresión.
3. **Tipos y estilo.** `mypy --strict` sin errores y `ruff` limpio (líneas de 110). Usa
   `from __future__ import annotations`.
4. **Dependencias.** El núcleo sólo depende de la biblioteca estándar, `PyYAML` y
   `websockets`. Una dependencia nueva necesita justificación en el PR y, de preferencia,
   un *extra* opcional.
5. **API pública.** Lo que está en `__all__` es contrato: no se rompe sin pasar por
   deprecación (ver *Versionado*). Si cambias la API, ejecuta `make api-docs` (la CI lo comprueba).
6. **Formatos en disco y en red.** `.datakern/`, manifiestos, frames de telemetría y
   `datakern.invoke/1` son formatos persistentes: cualquier cambio necesita versión nueva y
   lectura de la anterior.
7. **Documentación.** Código y docstrings en inglés; la documentación de usuario
   (`README.md`, `docs/`) en español. Actualiza `CHANGELOG.md` en la sección *Unreleased*.
8. **Benchmarks.** Si tocas una ruta caliente (telemetría, object store, validación),
   incluye el antes/después de `python benchmarks/run.py --only <nombre>`.

## Commits y revisión

- Mensajes en imperativo (`Add …`, `Fix …`), con el *por qué* en el cuerpo.
- La CI debe estar en verde: tests en 3.10–3.13, contratos y linaje, cómputo híbrido,
  benchmarks y paquete reproducible.
- Un mantenedor revisa; los cambios en `roles/`, `deploy/worker.py`, `state/repository.py`
  o `contracts/manifest.py` (superficie de seguridad) necesitan además una segunda revisión.

## Versionado

[SemVer](https://semver.org/lang/es/). Mientras estemos en `0.x`, una versión menor puede
romper la API, siempre anunciado en `CHANGELOG.md` con instrucciones de migración. Las
funciones que se van a quitar emiten `DeprecationWarning` al menos una versión menor antes.
Los pasos para publicar una versión están en [`docs/guides/publicacion.md`](docs/guides/publicacion.md).

## Reportar problemas

- Bugs y propuestas: usa las plantillas de *Issues*.
- **Vulnerabilidades: nunca en un issue público.** Sigue [SECURITY.md](SECURITY.md).

Al participar aceptas el [Código de conducta](CODE_OF_CONDUCT.md).

Las contribuciones se licencian bajo Apache-2.0 (la licencia del proyecto, ver `LICENSE`).
