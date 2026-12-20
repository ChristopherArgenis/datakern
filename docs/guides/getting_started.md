# Primeros pasos

## 1. Instalar

```bash
git clone https://github.com/ChristopherArgenis/datakern.git
cd datakern
pip install -e ".[dev]"
```

## 2. Definir un contrato

```python
import datakern as dk

contract = dk.Contract.define(
    "cnt_orders", "1.0.0",
    [
        {"name": "order_id", "type": "string", "unique": True, "pattern": r"ORD-\d+"},
        {"name": "amount", "type": "float64", "min": 0},
        {"name": "status", "type": "string", "allowed_values": ["paid", "refunded"]},
        {"name": "coupon", "type": "string", "nullable": True},
    ],
    dataset_name="orders",
)
contract.save("orders.contract.json")
```

## 3. Validar y certificar

```python
rows = [{"order_id": "ORD-1", "amount": 10.5, "status": "paid", "coupon": None}]
print(dk.validate(rows, contract).summary())
manifest = dk.build_manifest(rows, contract, upstream_sources=["shop_db.orders"])
manifest.save("orders.manifest.json")

# más tarde, en otro proceso
dk.Manifest.load("orders.manifest.json").verify(rows)
```

## 4. Versionar el estado

```python
repo = dk.init(".")
dk.commit("orders v1", data={"orders": rows}, contracts={"orders": contract})

dk.branch("exp_discount", checkout=True)
dk.commit("probar descuento", data={"orders": [dict(r, amount=r["amount"] * 0.9) for r in rows]})
diff = dk.diff("main", "exp_discount")
print(diff.summary())
print(diff.alerts())

dk.checkout("main")
for c in dk.log():
    print(c)
```

## 5. Trabajar por roles

```python
from datakern import DataEngineerWorkspace, DataAnalystWorkspace, Principal, Role

eng = DataEngineerWorkspace(repo, Principal("ada", [Role.DATA_ENGINEER]))
result = eng.ingest("orders", rows, contract, upstream_sources=["shop_db.orders"])

analyst = DataAnalystWorkspace(repo, Principal("bob", [Role.DATA_ANALYST]))
summary = analyst.derive_view("orders", group_by=["status"], aggregations={"total": ("amount", "sum")})
```

## 6. Orquestar un DAG

```python
dag = dk.DAG("orders_pipeline")

@dag.node()
def load():
    return dk.read("orders")

@dag.node(depends_on=["load"])
def revenue(load):
    return sum(r["amount"] for r in load)

print(dk.Engine().run(dag)["revenue"])
```

## 7. Reanudar pipelines con checkpoints

```python
dag = dk.DAG("orders_features")

@dag.node(volatile=True)          # lee una fuente externa: siempre se recalcula
def load():
    return dk.read("orders")

@dag.node(depends_on=["load"], version="2")
def paid(load):
    return [r for r in load if r["status"] == "paid"]

@dag.node(depends_on=["paid"])
def revenue(paid):
    return sum(r["amount"] for r in paid)

first = dk.run(dag)
again = dk.run(dag)
print(again.cached)               # ['paid', 'revenue']: 'load' es volátil pero su salida no cambió
print(dk.repo().runs()[-1].lineage_of("revenue"))
```

Si un nodo falla, se lanza `NodeExecutionError` con `exc.partial`; al volver a ejecutar sólo se
recalcula lo que no terminó.

## 8. Validar en CI

```bash
datakern lint-contracts configs --strict
datakern certify orders.contract.json orders.csv -o orders.manifest.json --upstream shop_db.orders
datakern verify orders.manifest.json orders.csv
datakern fsck
```

## 9. Ejecutar nodos en contenedores y serverless

Las funciones que se ejecutan fuera del proceso se envían por referencia, así que deben vivir a
nivel de módulo en un módulo importable (por ejemplo `orders_steps.py`):

```python
# orders_steps.py
def revenue_by_status(paid):
    out = {}
    for r in paid:
        out[r["status"]] = out.get(r["status"], 0) + r["amount"]
    return out
```

```python
import orders_steps
from datakern.deploy import (ContainerTarget, HybridExecutor, LocalServerlessProvider,
                             ProcessTarget, ServerlessTarget)

dag.add("by_status", orders_steps.revenue_by_status, depends_on=["paid"],
        resources={"target": "serverless"})

container = ContainerTarget() if ContainerTarget.available() else ProcessTarget()
executor = HybridExecutor(
    container=container,
    serverless=ServerlessTarget(LocalServerlessProvider(allowed_modules=["orders_steps"])),
)
result = dk.repo().engine(executor).run(dag)
print(result.record.nodes["by_status"].placement)   # {'target': 'serverless', ...}
```

## 10. Telemetría en vivo

```python
from datakern.roles import generate_secret, issue_token
from datakern.telemetry import TELEMETRY_AUDIENCE, TelemetryServer, TelemetryStream

secret = generate_secret()
server = TelemetryServer(port=8765, secret=secret)
stream = server.register(TelemetryStream("pipeline"))
token = issue_token(dk.Principal("bob", [dk.Role.DATA_ANALYST]), secret, audience=TELEMETRY_AUDIENCE)

with server:                                  # ws://127.0.0.1:8765/streams/pipeline
    dk.repo().engine(telemetry=stream).run(dag)
```

Un cliente envía `Authorization: Bearer <token>` (o, desde un navegador, el primer mensaje
`{"token": "..."}`) y recibe eventos JSON (`run_started`, `node_finished`, …) y frames binarios.

## 11. Promover a producción

```python
dk.branch("release_2", start="main", checkout=True)
more = rows + [{"order_id": "ORD-2", "amount": 20.0, "status": "paid", "coupon": "WELCOME"}]
eng.ingest("orders", more, contract, upstream_sources=["shop_db.orders"])   # certificado

admin = dk.PlatformAdminWorkspace(repo, dk.Principal("root", [dk.Role.PLATFORM_ADMIN]))
admin.promote("release_2", "main", require_manifests=True, reason="pedidos de diciembre")
for entry in admin.audit_log():
    print(entry["principal"], entry["action"], entry["decision"])
```

`promote` sólo avanza `main` si la rama de origen la contiene (fast-forward): una rama que
divergió de producción se rechaza en lugar de sobrescribir su historia.
