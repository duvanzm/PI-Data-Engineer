# Data Platform — Versión Local 🚀

Plataforma de orquestación de pipelines de datos basada en **Apache Airflow 3 + CeleryExecutor**, adaptada para correr **100% en tu máquina local con Docker Compose** (sin AWS, sin servidores externos, sin S3).

Este repo es una adaptación del proyecto original `Done-data-platform`, que estaba pensado para desplegarse en múltiples instancias EC2 de AWS (un master, uno o más workers, Postgres y RabbitMQ en servidores aparte, logs en S3, Nginx Proxy Manager con dominio público, etc). Para desarrollo local todo eso se simplificó a **un solo `docker-compose.yml`** que levanta todo en tu computadora.

---

## 🧠 ¿Qué cambió respecto al proyecto original?

| Original (AWS) | Local (este repo) |
|---|---|
| Postgres en una EC2 externa (IP pública) | Contenedor `postgres` local |
| RabbitMQ en otra EC2 externa | Contenedor `rabbitmq` local |
| `master/` y `worker/` con `docker-compose.yml` separados (para correr en distintas máquinas) | Todo unificado en **un solo `docker-compose.yml`** en la raíz |
| Logs remotos en S3 (`AIRFLOW__LOGGING__REMOTE_LOGGING=true`) | Logs locales en un volumen Docker (`REMOTE_LOGGING=false`) |
| URLs públicas (`https://orion-airflow.coderhivex.com`) | `http://localhost:8080` |
| `.env` con credenciales reales de producción | `.env.example` con valores de ejemplo / placeholders, sin secretos reales |
| Spark worker con `network_mode: host` apuntando a una IP de Spark master en otra EC2 (VPC peering) | No incluido en este setup local (ver sección "Qué no se incluye") |
| Nginx Proxy Manager para exponer Airflow con dominio + HTTPS | No necesario en local (se accede directo por `localhost`) |

La lógica de los pipelines (`pipelines/dags` y `pipelines/tasks`) corre desde archivos locales montados en Airflow como `/opt/pipelines`. El pipeline principal de Olist lee los CSV de `data/`, que se montan como `/opt/data`.

### Qué no se incluye en este setup local

- **Spark** (`spark/`, `spark_orion/`): estaba diseñado para correr con `network_mode: host` contra IPs privadas de AWS (VPC peering), lo cual no tiene sentido en un entorno local. Si lo necesitás, te ayudo a armar un `docker-compose` de Spark aparte en modo bridge.
- **Nginx Proxy Manager**: solo es necesario si vas a exponer Airflow públicamente con dominio propio (no aplica para `localhost`).
- **Logging remoto a S3**: queda desactivado por defecto (logs van a un volumen local). Se puede reactivar editando el `.env`.

---

## 🧱 Estructura del proyecto

```
local-platform/
├── docker-compose.yml      # Todo el stack: Postgres, RabbitMQ, Airflow (master+worker), Flower
├── Dockerfile               # Imagen de Airflow con las dependencias del proyecto
├── .env.example              # Plantilla de variables de entorno (copiar a .env)
├── .gitignore
├── generate_keys.sh         # Genera FERNET_KEY y SECRET_KEY para el .env
├── data/
│   ├── olist_customers_dataset.csv
│   ├── olist_orders_dataset.csv
│   ├── olist_order_items_dataset.csv
│   └── olist_products_dataset.csv
└── pipelines/
    ├── dags/                 # Definición del workflow
    │   └── olist_orders_etl.py
    └── tasks/                # Lógica reutilizable del ETL
        └── olist_orders_etl/etl_tasks.py
```

---

## 🏗️ Arquitectura (local)

```
                    docker-compose.yml (una sola red "data-platform")

   +------------+      +------------+
   | Postgres   |      | RabbitMQ   |
   | (metadata) |      | (broker)   |
   +-----+------+      +------+-----+
         ^                    ^
         |                    |
   +-----+--------------------+-----+
   |        Airflow Init             |  (corre migraciones + crea usuario admin, luego termina)
   +----------------------------------+
         |
         v
   +------------------+   +------------------+   +------------------+   +------------------+
   | api-server :8080 |   | scheduler        |   | dag-processor     |   | triggerer        |
   +------------------+   +------------------+   +------------------+   +------------------+
                                   |
                                   v
                       +------------------------+
                       | airflow-worker (Celery)|
                       +------------------------+
                                   |
                       +------------------------+
                       | flower :5555 (opcional)|
                       +------------------------+
```

Todos los servicios de Airflow comparten el mismo `Dockerfile`/imagen y montan la misma carpeta `pipelines/` como `/opt/pipelines`, igual que en el proyecto original.

---

## ⚙️ Requisitos

- Docker
- Docker Compose v2 (`docker compose ...`)
- ~4 GB de RAM libres para Docker (Postgres + RabbitMQ + 6 contenedores de Airflow)

---

## 🚀 Cómo correrlo localmente

### 1. Clonar / ubicarse en la carpeta del proyecto

```bash
cd local-platform
```

### 2. Crear el archivo `.env`

```bash
cp .env.example .env
```

### 3. Generar claves de seguridad (recomendado)

Airflow necesita una `FERNET_KEY` (para encriptar credenciales) y un `SECRET_KEY` (para el API server). El `.env.example` trae placeholders (`CHANGE_ME_...`); generá los tuyos así:

```bash
chmod +x generate_keys.sh
./generate_keys.sh
```

Esto imprime dos líneas tipo:

```
AIRFLOW__CORE__FERNET_KEY=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
AIRFLOW__API__SECRET_KEY=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
```

Copiá esos valores dentro de tu `.env`, reemplazando los `CHANGE_ME_...`.

> Si no generás claves propias, el proyecto igual va a levantar (no son inválidas), pero **no las uses nunca en producción**, son solo para desarrollo local.

### 4. Levantar todo el stack

```bash
docker compose up -d --build
```

Esto levanta, en orden:

1. `postgres` y `rabbitmq` (infraestructura base)
2. `airflow-init` (corre migraciones de la base y crea el usuario admin, después se apaga solo — es normal que aparezca como "Exited (0)")
3. `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-triggerer`, `airflow-worker`, `flower`

### 5. Verificar que todo esté arriba

```bash
docker compose ps
```

Deberías ver todos los servicios en estado `running` (o `healthy`), excepto `airflow-init` que aparece como `Exited (0)` (es esperado, solo corre una vez).

### 6. Acceder a las interfaces

| Servicio | URL | Usuario / Clave |
|---|---|---|
| Airflow UI | http://localhost:8080 | `admin` / `admin` (definido en `.env`) |
| Flower (monitoreo Celery) | http://localhost:5555 | — |
| RabbitMQ Management | http://localhost:15672 | `airflow` / `airflow` |
| Postgres | `localhost:5432` | `airflow` / `airflow` / db `airflow` |

### 7. Probar el ETL de Olist

En la UI de Airflow (http://localhost:8080), activá el DAG `olist_orders_local_etl` y disparalo manualmente. Deberías ver las tareas de extracción, transformación y carga ejecutarse en el worker y terminar como `success`.

---

## 👷 Workers: nombres y colas manuales

A diferencia de `docker compose up --scale`, este setup define **un servicio por worker** (`airflow-worker-1`, `airflow-worker-2`, ...) para que cada uno tenga su propio nombre (hostname Celery) y sus propias colas, en vez de clones idénticos.

### Configurar un worker existente

En tu `.env`:

```bash
WORKER1_NAME=worker1
WORKER1_QUEUES=default

WORKER2_NAME=worker2
WORKER2_QUEUES=test1
```

- `WORKERX_NAME` es el nombre con el que ese worker aparece en Flower / Celery (`celery@<nombre>`).
- `WORKERX_QUEUES` son las colas que ese worker escucha (separadas por coma si son varias, ej. `default,reportes`). Solo procesa tareas de DAGs que estén asignadas a esas colas con `queue="..."` en el `@task`.

Después de cambiar el `.env`:

```bash
docker compose up -d
```

### Agregar un worker nuevo (ej. worker3)

1. En `.env`, agregá:
   ```bash
   WORKER3_NAME=worker3
   WORKER3_QUEUES=reportes
   ```
2. En `docker-compose.yml`, copiá el bloque `airflow-worker-2` completo, pegalo debajo, y renombralo:
   - `airflow-worker-2:` → `airflow-worker-3:`
   - `container_name: dp_airflow_worker_2` → `dp_airflow_worker_3`
   - `${WORKER2_NAME:-worker2}` → `${WORKER3_NAME:-worker3}`
   - `${WORKER2_QUEUES:-test1}` → `${WORKER3_QUEUES:-reportes}`
3. Levantalo:
   ```bash
   docker compose up -d --build
   ```

### Verificar

```bash
docker compose ps
```

o en Flower (`http://localhost:5555` → pestaña *Workers*) vas a ver cada worker con su nombre propio y, al entrar al detalle, las colas que tiene asignadas.

> Nota: si en vez de esto preferís varios workers idénticos escuchando las mismas colas (para repartir carga sin diferenciarlos), se puede volver al modelo con `--scale`; avisame y te lo dejo así en vez del modelo por nombre.

---

## 🛑 Apagar / limpiar el entorno

Apagar manteniendo los datos (Postgres, logs):

```bash
docker compose down
```

Apagar y borrar también los volúmenes (reset completo, pierde el historial de Airflow y la base):

```bash
docker compose down -v
```

---

## ⚠️ Consideraciones importantes

### Migraciones de base de datos
Solo `airflow-init` ejecuta `airflow db migrate`. Los demás servicios dependen de que ese contenedor termine exitosamente (`service_completed_successfully`) antes de arrancar.

### Variables compartidas
Todos los contenedores de Airflow leen el mismo `.env`, así que `FERNET_KEY`, conexión a la base y broker quedan consistentes automáticamente (a diferencia del setup AWS original, donde había que copiar el `.env` a mano entre máquinas).

### Recursos
El worker tiene `mem_limit: 1g` y `--autoscale 4,1`. Si tu máquina tiene poca RAM, bajá el autoscale en el `command` del servicio `airflow-worker` en `docker-compose.yml` (por ejemplo `--autoscale 2,1`).

---

## 🧪 Troubleshooting

| Síntoma | Causa probable | Solución |
|---|---|---|
| `airflow-apiserver` reinicia en loop | `airflow-init` falló (revisar con `docker compose logs airflow-init`) | Asegurate que Postgres esté `healthy` antes; correr `docker compose up -d --build` de nuevo |
| Worker no aparece en Flower / `celery@worker1` no responde | RabbitMQ no está `healthy` o credenciales no coinciden | `docker compose logs rabbitmq` y revisar `RABBITMQ_USER`/`PASSWORD` en `.env` |
| `exit code 137` en algún contenedor | Docker se quedó sin memoria | Aumentar la RAM asignada a Docker Desktop o bajar el `--autoscale` del worker |
| Puerto 8080/5432/5672 ocupado | Ya tenés otro servicio usando ese puerto | Cambiar el mapeo de puertos en `docker-compose.yml` (ej `"8081:8080"`) |
| Los DAGs no aparecen en la UI | La carpeta `pipelines/dags` no se montó bien | Verificar que estés ejecutando `docker compose` desde la raíz del proyecto |

---

## 🔐 Seguridad

- **Nunca subas tu `.env` real a git** (ya está en `.gitignore`).
- Las claves de `.env.example` son placeholders — generá las tuyas con `generate_keys.sh`.
- El usuario admin (`admin`/`admin`) es solo para desarrollo local; cambialo si vas a exponer esto fuera de tu máquina.

---

## 📂 Pipelines

```
pipelines/
├── dags/     # Definición de workflows (qué se ejecuta y cuándo)
└── tasks/    # Lógica reutilizable que los DAGs importan
```

Para agregar un nuevo pipeline: creá un archivo en `pipelines/dags/`, definí tu `@dag`, y si necesitás lógica separada, ponela en `pipelines/tasks/<nombre>/`. No hace falta reconstruir la imagen ni reiniciar nada — el `dag-processor` lo detecta automáticamente (según `AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL`).

---

## 🎯 Objetivo de esta versión

Dar una forma rápida y reproducible de levantar la plataforma de datos **en tu máquina**, para desarrollar y probar DAGs sin depender de infraestructura AWS, manteniendo la misma arquitectura lógica (Airflow + CeleryExecutor + RabbitMQ + Postgres) que se usa en producción.
## DB 1: Airflow Metadata
```
Host: localhost
Port: 5432
Database: airflow
Username: airflow
Password: airflow
```
## DB 2: Warehouse / postgres-data
```
Host: localhost
Port: 5433
Database: pi_data
Username: duvan_pi
Password: duavan123*
```