# Especificación de contratos de datos (v1)

## Documento de contrato

```json
{
  "$schema": "https://specs.datakern.org/v1/contract.json",
  "contract_id": "cnt_features_user_retention",
  "version": "1.2.0",
  "description": "opcional",
  "dataset": { "name": "user_retention_metrics" },
  "schema": {
    "strict_mode": true,
    "fields": [
      { "name": "user_id", "type": "string", "nullable": false, "unique": true },
      { "name": "session_count", "type": "int32", "nullable": false, "min": 0 },
      { "name": "churn_probability", "type": "float32", "nullable": false, "min": 0.0, "max": 1.0 }
    ]
  }
}
```

* `contract_id`: `[A-Za-z][A-Za-z0-9_.-]{0,127}`.
* `version`: SemVer 2.0 (`MAJOR.MINOR.PATCH[-pre][+build]`). Cambiar la definición exige versión nueva (`Contract.evolve`).
* Claves desconocidas → `ContractDefinitionError` (nada se ignora en silencio).
* `fingerprint`: SHA-256 de la forma canónica del contrato.

## Atributos de campo

| Atributo | Default | Notas |
| :--- | :--- | :--- |
| `name` | — | identificador Python |
| `type` | — | ver tabla de tipos |
| `nullable` | `false` | estricto por defecto |
| `unique` | `false` | los nulos no cuentan para unicidad |
| `min` / `max` | — | sólo tipos numéricos, `date`, `timestamp` |
| `allowed_values` | — | lista cerrada de valores |
| `pattern` | — | regex (coincidencia completa), sólo `string` |
| `allow_nan` | `false` | sólo `float32`/`float64` |
| `description` | — | libre |

## Tipos

| Tipo | Valores Python aceptados |
| :--- | :--- |
| `string` | `str` codificable en UTF-8 (sin surrogates aislados) |
| `bool` | `bool` |
| `int8` … `int64`, `uint8` … `uint64` | `int` (no `bool`) dentro del rango del tipo |
| `float32`, `float64` | `int` o `float` (no `bool`); `float32` rechaza desbordes |
| `decimal` | `Decimal` o `int` |
| `date` | `datetime.date` (no `datetime`) |
| `timestamp` | `datetime.datetime` |
| `bytes` | `bytes` / `bytearray` |
| `json` | cualquier valor serializable canónicamente |

Los escalares NumPy/pandas se desenvuelven con `.item()`.

## Semántica de validación

`validate(data, contract)` nunca lanza por datos inválidos: devuelve un `ValidationReport`
con todas las violaciones (hasta `max_violations`). `enforce`, `build_manifest`,
`Repository.commit(..., contracts=...)` y `@validate_io` lanzan `ContractViolationError`.

| Código | Causa |
| :--- | :--- |
| `invalid_input` | el contenedor no es tabular |
| `missing_field` | columna ausente (modo estricto, o columna no nula) |
| `unexpected_field` | columna no declarada (modo estricto) |
| `null_value` | nulo en campo no nulable |
| `type_mismatch` | tipo incorrecto |
| `out_of_type_range` | entero fuera de rango / desborde `float32` |
| `invalid_utf8` | cadena no codificable en UTF-8 |
| `nan_value` | NaN sin `allow_nan` |
| `below_min` / `above_max` | fuera de límites |
| `incomparable_bound` | el valor no se puede comparar con los límites |
| `value_not_allowed` | fuera de `allowed_values` |
| `pattern_mismatch` | no coincide con `pattern` |
| `duplicate_value` | repetido en campo `unique` |

## Manifiesto

Un manifiesto es el contrato + certificación del dataset:

```json
{
  "$schema": "...", "contract_id": "...", "version": "...",
  "dataset": { "name": "...", "hash_sha256": "...", "row_count": 2, "byte_size": 132 },
  "schema": { "...": "..." },
  "lineage": { "upstream_sources": ["..."], "execution_id": "run_94a20b7a_81e3", "timestamp_utc": "2025-01-15T10:00:00Z" },
  "environment": { "datakern": "...", "python": "...", "implementation": "...", "platform": "..." },
  "manifest_sha256": "SHA-256 del cuerpo canónico sin este campo"
}
```

* `dataset.hash_sha256` = SHA-256 del JSONL canónico de las filas (igual al id del objeto `data` en el repositorio).
* `Manifest.load` verifica `manifest_sha256`; cualquier edición → `ManifestIntegrityError`.
* `Manifest.verify(data)` recalcula hash, filas y bytes y revalida el esquema.
