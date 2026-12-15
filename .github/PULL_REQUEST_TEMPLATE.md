## Qué cambia y por qué

<!-- Una cosa por PR. Enlaza el issue si existe. -->

## Cómo se probó

- [ ] Prueba nueva que falla sin este cambio
- [ ] `make check` en verde
- [ ] Si toca una ruta caliente: antes/después de `python benchmarks/run.py --only …`

## Lista de verificación

- [ ] `CHANGELOG.md` (*Unreleased*) actualizado
- [ ] API pública cambiada → `make api-docs` y nota de migración
- [ ] Formato en disco/red cambiado → versión nueva y lectura de la anterior
- [ ] Superficie de seguridad (`roles/`, `deploy/worker.py`, `state/repository.py`, `contracts/manifest.py`) → regresión en `tests/adversary/`
