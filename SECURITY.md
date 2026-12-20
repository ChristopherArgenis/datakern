# Política de seguridad

## Versiones soportadas

| Versión | Soporte |
| :--- | :--- |
| 0.1.x | ✅ parches de seguridad |
| < 0.1 | ❌ (prelanzamientos de desarrollo) |

## Reportar una vulnerabilidad

**No abras un issue público.** Usa un *security advisory* privado:
<https://github.com/ChristopherArgenis/datakern/security/advisories/new>.

Incluye versión, pasos o prueba de concepto mínima e impacto. Compromisos:

- acuse de recibo en **3 días hábiles**;
- evaluación y plan en **10 días hábiles**;
- divulgación coordinada: publicamos el parche y el advisory juntos, con crédito a quien
  reporta (si lo desea). Pedimos 90 días como máximo antes de la divulgación pública.

## Modelo de amenazas

datakern es una **biblioteca** que corre con los privilegios de quien la importa. Protege la
integridad de los datos y las decisiones de gobierno frente a errores y frente a actores con
acceso *parcial*; no es una frontera contra quien ya controla la máquina o el proceso.

### Dentro del alcance (y cómo se mitiga)

| Amenaza | Mitigación | Prueba |
| :--- | :--- | :--- |
| Datos que violan el contrato entran a producción | validación estricta antes de escribir; nada se escribe si falla | `tests/adversary/test_data_fuzz.py` |
| Datos alterados después de certificarse | manifiesto SHA-256 sobre datos + esquema + linaje; `fsck`, `verify` | `test_schema_corruption.py` |
| Manifiesto con claves no firmadas inyectadas | parseo estricto: claves desconocidas o `$schema` no soportado se rechazan | `test_security_audit.py` |
| Objetos corruptos o plantados en `.datakern/objects` | verificación del hash al leer y al deduplicar (auto-reparación) | `test_state_concurrency.py` |
| Escritores concurrentes, procesos que mueren a mitad de commit | `flock(2)`, compare-and-swap de ramas, escrituras atómicas | `test_state_concurrency.py` |
| Escalada de privilegios entre roles | RBAC con denegación por defecto; ramas protegidas exigen permiso de despliegue; promoción sólo *fast-forward* | `test_security_audit.py` |
| Cambio de rama entre la comprobación y la escritura (TOCTOU) | commit con `expected_branch` | `test_security_audit.py` |
| Tokens falsificados, expirados o de otro servicio | HMAC-SHA256, comparación en tiempo constante, `exp`/`iat`, audiencia obligatoria, revalidación de roles | `test_security_audit.py` |
| Ejecución de código remoto vía referencias a funciones | `modulo:qualname` con lista blanca de módulos, sin nombres privados ni re-exportaciones | `tests/integration/test_hybrid_deploy.py` |
| Worker/contenedor comprometido intenta ejecutar código en el host | el códec del resultado lo decide el host (nunca pickle desde serverless); `result.json` ≤ 1 MiB; contenedor sin red, sólo lectura, sin capacidades, no-root | `test_security_audit.py` |
| YAML malicioso en políticas | `yaml.safe_load`; claves desconocidas son error | `test_security_audit.py` |
| Nombres de dataset/rama con *path traversal* | validación de nombres | `test_security_audit.py` |
| Cliente de telemetría lento o malicioso degrada al productor | ring buffer O(1) desacoplado; `SO_SNDBUF` acotado; límite de clientes; autenticación con cierre 4401/4403 | `test_telemetry_chaos.py`, `test_network_chaos.py` |
| Edición, borrado o reordenamiento de la bitácora de auditoría | cadena de hashes (`prev`) verificada en lectura | `test_security_audit.py` |
| Truncado o reescritura completa de la bitácora | ancla externa `audit_head()` → `audit_log(anchor=...)` | `test_security_audit.py` |

### Fuera del alcance / limitaciones conocidas

- **Quien puede escribir en `.datakern/` con los permisos del proceso** puede reescribir
  ramas y regenerar la cadena de auditoría. La cadena **no está firmada**: su valor
  probatorio depende de guardar `audit_head()` fuera del repositorio (otro sistema, un log
  WORM). Los permisos del sistema de archivos son la frontera real.
- **Checkpoints con códec `pickle`**: cargarlos ejecuta código. El almacén de checkpoints no
  tiene autenticidad (sólo integridad por hash); úsalo sólo en un directorio de confianza. El
  códec `json` (por defecto) es seguro frente a un almacén no confiable.
- **RBAC dentro del proceso**: el control de permisos protege contra errores y usos no
  autorizados *a través de la API*. Código que importa datakern puede saltárselo llamando a
  `Repository` directamente; para un aislamiento real, expón datakern detrás de un servicio.
- **`LocalServerlessProvider` es un emulador** en el mismo proceso, para desarrollo y pruebas;
  no aísla nada. El aislamiento serverless real lo da el proveedor (`HttpServerlessProvider`,
  `lambda_handler`).
- **`ProcessTarget`** aísla el intérprete, no el sistema: corre con el mismo usuario.
- **Secreto de tokens**: quien lo tenga puede emitir tokens de cualquier rol. Guárdalo en un
  gestor de secretos y rótalo (invalida todos los tokens vigentes). No hay lista de revocación.
- **Telemetría sin TLS propio**: termina TLS en un proxy (`wss://`) si sale de la máquina.
- **Deduplicación por dataset completo**: un cambio de una fila guarda una copia nueva del
  dataset (comprimida). No es una vulnerabilidad, pero un repositorio con escrituras
  frecuentes y grandes puede crecer rápido: dimensiona el disco.
