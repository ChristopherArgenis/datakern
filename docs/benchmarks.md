# Benchmarks

`benchmarks/run.py` compara cada mecanismo de datakern contra la solución simple que reemplaza
(«arquitectura tradicional»), implementada en el mismo script con la biblioteca estándar: mismo
equipo, mismo intérprete, mismos datos. No se compara contra Airflow, Spark u otros productos:
esas comparaciones dependen de despliegues y configuraciones que no caben en una prueba
reproducible de un solo comando.

```bash
PYTHONPATH=src python benchmarks/run.py --json benchmarks/results/mi_equipo.json   # ~30 s
PYTHONPATH=src python benchmarks/run.py --quick --check                            # humo para CI
```

`--check` falla si deja de cumplirse alguna de las afirmaciones cualitativas de este documento
(se ejecuta en CI con tamaños reducidos).

## Resultados de referencia

Equipo: 4 vCPU Intel Xeon 2.3 GHz, Linux x86_64, CPython 3.13, Docker 29. Datos crudos en
[`benchmarks/results/reference.json`](../benchmarks/results/reference.json).

### Telemetría: coste para el productor

El «bucle de inferencia» emite 200 000 eventos mientras un consumidor lento los lee
(~4 MB/s, pausa de 1 ms por lectura).

| | eventos/s | p50 por emisión | p99 por emisión | peor emisión |
| :--- | ---: | ---: | ---: | ---: |
| **datakern** (ring buffer) | **273 650** | 3.2 µs | **7.0 µs** | 2.3 ms |
| Envío síncrono al consumidor | 42 100 | 2.2 µs | 27.9 µs | 5.2 ms |

Con envío síncrono el productor queda atado a la velocidad del consumidor (6.5× menos
throughput). Con el ring buffer, su coste no depende de quién escuche: si el consumidor no da
abasto pierde los eventos más viejos (y se le informa cuántos), pero el cálculo no se frena.
El caso medio de un envío aislado es algo más barato (2.2 µs frente a 3.2 µs): la ventaja está
en la cola y en el throughput, no en una llamada suelta.

### Telemetría: latencia de entrega (emisión → cliente)

2 000 eventos a 1 000 eventos/s.

| | p50 | p99 |
| :--- | ---: | ---: |
| **datakern** (WebSocket push) | **0.8 ms** | **1.7 ms** |
| HTTP polling cada 100 ms | 51.8 ms | 101.6 ms |

El objetivo «sub-milisegundo» del spec se cumple en la mediana sobre loopback; el p99 queda en
~1.7 ms, dominado por el intervalo de sondeo del buffer (`poll_interval_s`, 1 ms en la prueba).

### Recuperación de un pipeline tras un fallo

DAG de 17 nodos (8 ramas extract → transform y un nodo final), 100 ms de trabajo por nodo. La
primera ejecución falla en el nodo final después de hacer todo el trabajo; la segunda se lanza
con el fallo corregido.

| | 1.ª ejecución | recuperación |
| :--- | ---: | ---: |
| **datakern** (checkpoints en disco) | 1 620 ms | **1.3 ms** |
| Recalcular todo | 1 611 ms | 1 605 ms |

Sobrecoste de guardar checkpoints en la primera ejecución: **0.6 %**. La aceleración de la
recuperación (~1 200× aquí) es simplemente el trabajo que no se repite: crece con el coste de
los nodos ya calculados.

### Versionado de datasets

5 tablas × 20 000 filas, 20 versiones; cada versión modifica el 1 % de las filas de una tabla.

| | disco | tiempo total de escritura | leer una versión antigua |
| :--- | ---: | ---: | ---: |
| **datakern** (direccionado por contenido + zlib) | **6.3 MB** | 5.2 s | 37 ms |
| Copiar todas las tablas por versión (JSONL) | 109.4 MB | 3.2 s | — |

17× menos disco: lo que no cambia no se vuelve a guardar. A cambio, escribir es más lento
(validación, hashing canónico, compresión): datakern optimiza la reproducibilidad y el espacio,
no la latencia de escritura. Hoy la deduplicación es por dataset completo; una tabla con un solo
cambio se guarda entera (comprimida).

### Validación de contratos (absoluto)

200 000 filas, contrato de referencia (3 campos, unicidad, rangos).

| validar | certificar (validar + manifiesto SHA-256) | verificar un manifiesto |
| ---: | ---: | ---: |
| 334 000 filas/s | 159 000 filas/s | 148 000 filas/s |

Python puro, un hilo.

### Sobrecoste por llamada de cada target de cómputo

| target | mediana por llamada |
| :--- | ---: |
| llamada en proceso (referencia) | 0.08 µs |
| serverless (emulador, instancia caliente) | 0.13 ms |
| serverless (emulador, primera llamada) | 0.57 ms |
| proceso aislado (`ProcessTarget`) | 102 ms |
| contenedor Docker endurecido (`ContainerTarget`) | 575 ms |

Las cifras confirman la matriz de decisión: los contenedores sólo compensan para trabajo largo o
con estado (GPU, ETL pesada), y los nodos cortos y frecuentes van a serverless o se quedan locales.
El emulador serverless no incluye la latencia de red ni los arranques en frío de un proveedor real.

## Limitaciones de método

* Todo corre en una sola máquina y por loopback: no hay latencia de red real.
* Los «nodos» del pipeline duermen en vez de calcular, para que el resultado sea determinista.
* Los baselines son las versiones sencillas de cada enfoque, no productos optimizados.
* Los números varían entre ejecuciones (±10–20 % en las medidas de latencia); compare órdenes de
  magnitud, no decimales.
