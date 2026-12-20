# Publicar una versión

`release.yml` se dispara solo con un tag `v*`. Vuelve a construir el paquete de forma
reproducible, comprueba que el tag coincide con `datakern.__version__` y que el `CHANGELOG.md`
tiene la entrada, crea el release de GitHub con `SHA256SUMS` y publica en PyPI por *trusted
publishing* (OIDC: no se guarda ningún token en el repositorio).

## Una sola vez: dar de alta el publicador en PyPI

1. En GitHub, *Settings → Environments*, crea el entorno `pypi`. Conviene añadir
   *Required reviewers* para que cada publicación necesite una aprobación manual.
2. En PyPI, *Your account → Publishing → Add a new pending publisher* (el proyecto aún no
   existe) con:
   - PyPI project name: `datakern`
   - Owner: `ChristopherArgenis`
   - Repository name: `datakern`
   - Workflow name: `release.yml`
   - Environment name: `pypi`

Sin este paso, el job `publish to PyPI` falla; el release de GitHub se crea igualmente.

## En cada versión

1. El código a publicar está en `main` y la CI de ese commit está en verde.
2. Comprobaciones locales:

   ```bash
   make check
   ```

   ```bash
   make dist-check
   ```

   ```bash
   python -m twine check --strict dist/*.whl dist/*.tar.gz
   ```

3. En `CHANGELOG.md`, cambia `## [X.Y.Z] — sin publicar` por `## [X.Y.Z] — AAAA-MM-DD`
   (y, para versiones posteriores, mueve lo de *Unreleased* a la nueva sección). Sube la
   versión en `src/datakern/__version__.py` si hace falta. Haz commit en `main`.
4. Crea y sube el tag anotado:

   ```bash
   git tag -a vX.Y.Z -m "datakern X.Y.Z"
   ```

   ```bash
   git push origin vX.Y.Z
   ```

5. Revisa el workflow `release` en *Actions*. Al terminar:
   - el release de GitHub tiene el wheel, el sdist, `SHA256SUMS` y `build-manifest.json`;
   - `pip install datakern==X.Y.Z` en un entorno limpio instala la versión y
     `datakern --version` la muestra;
   - los hashes del release coinciden con los de `make dist-check` en el mismo commit.

Una versión publicada en PyPI no se puede reemplazar: si sale mal, se publica `X.Y.Z+1`
(o se marca como *yanked* en PyPI), nunca se reutiliza el número.
