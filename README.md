# Weather ELT Pipeline

Pipeline de datos end-to-end que extrae datos del clima en tiempo real desde la API pública de Open-Meteo, los almacena en AWS S3 como data lake y los carga en Snowflake como data warehouse. Orquestado con Apache Airflow corriendo en Docker.

---

## Arquitectura

```
Open-Meteo API (5 ciudades)
          │
          ▼
┌─────────────────────┐
│  Extract            │  Python + requests
│  · Datos del clima  │  Temperatura, viento,
│  · 5 ciudades       │  código meteorológico
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│  Load → S3          │  boto3
│  · Data lake        │  Formato JSON
│  · Particionado     │  Por fecha de ejecución
│    por fecha        │
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│  Load → Snowflake   │  snowflake-connector
│  · Data warehouse   │  Key pair authentication
│  · Schema raw       │  Reintentos automáticos
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│  Snowsight          │  Dashboards nativos
│  · 3 visualizaciones│  de Snowflake
└─────────────────────┘
```

Todo orquestado con **Apache Airflow** — cada step es una task independiente con reintentos automáticos y logs centralizados.

---

## Stack tecnológico

| Herramienta | Uso |
|---|---|
| Python + requests | Consumo de la API de Open-Meteo |
| Apache Airflow 2.9 | Orquestación con DAGs |
| AWS S3 | Data lake (archivos JSON particionados por fecha) |
| Snowflake | Data warehouse cloud |
| boto3 | SDK de Python para interactuar con S3 |
| snowflake-connector-python | Conexión Python → Snowflake |
| Docker + Docker Compose | Airflow containerizado |

---

## DAG — weather_pipeline

El pipeline corre diariamente con 3 tasks en secuencia:

```
extract_weather → load_to_s3 → load_to_snowflake
```

| Task | Descripción |
|---|---|
| `extract_weather` | Llama a la API de Open-Meteo para cada ciudad y guarda los datos en XCom |
| `load_to_s3` | Serializa los datos a JSON y los sube a S3 bajo `weather/raw/{fecha}/weather.json` |
| `load_to_snowflake` | Lee los datos de XCom e inserta una fila por ciudad en `weather_db.raw.weather_data` |

Configuración del DAG:
- **Schedule**: `@daily`
- **Retries**: 2 intentos con 5 minutos de espera entre cada uno
- **Catchup**: desactivado

---

## Ciudades monitoreadas

| Ciudad | País |
|---|---|
| Bogotá | Colombia |
| Medellín | Colombia |
| São Paulo | Brasil |
| Buenos Aires | Argentina |
| Lima | Perú |

---

## Modelo de datos en Snowflake

```sql
TABLE weather_db.raw.weather_data (
    city          VARCHAR,
    latitude      FLOAT,
    longitude     FLOAT,
    temperature   FLOAT,    -- °C
    windspeed     FLOAT,    -- km/h
    weathercode   INT,      -- código WMO de condición meteorológica
    timestamp     TIMESTAMP,
    loaded_at     TIMESTAMP -- fecha de inserción en Snowflake
)
```

---

## Estructura del proyecto

```
weather-pipeline/
├── dags/
│   └── weather_pipeline.py    # DAG principal de Airflow
├── keys/                      # claves RSA (no incluidas en el repo)
├── logs/                      # logs de Airflow (no incluidos en el repo)
├── plugins/
├── .env.example               # plantilla de variables de entorno
├── .gitignore
├── docker-compose.yaml        # Airflow + PostgreSQL containerizados
└── requirements.txt           # dependencias Python del DAG
```

---

## Requisitos previos

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- Cuenta de [AWS](https://aws.amazon.com) con un bucket S3 creado
- Cuenta de [Snowflake](https://snowflake.com) (trial gratuito de 30 días)
- Usuario IAM en AWS con permisos `AmazonS3FullAccess`

---

## Cómo ejecutar el proyecto

### 1. Clonar el repositorio

```bash
git clone https://github.com/tu-usuario/weather-pipeline.git
cd weather-pipeline
```

### 2. Configurar variables de entorno

```bash
cp .env.example .env
```

Llena el `.env` con tus credenciales de AWS y Snowflake.

### 3. Configurar autenticación con Snowflake (Key Pair)

Genera las claves RSA:

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out keys/rsa_key.p8 -nocrypt
openssl rsa -in keys/rsa_key.p8 -pubout -out keys/rsa_key.pub
```

Registra la clave pública en Snowflake:

```sql
ALTER USER tu_usuario SET RSA_PUBLIC_KEY='contenido_de_rsa_key.pub';
```

### 4. Configurar la integración S3 → Snowflake

```sql
CREATE STORAGE INTEGRATION s3_weather_integration
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::TU_ACCOUNT_ID:role/snowflake-s3-role'
    STORAGE_ALLOWED_LOCATIONS = ('s3://TU_BUCKET/');
```

### 5. Levantar Airflow

```bash
docker compose up airflow-init
docker compose up -d
```

### 6. Crear el usuario de Airflow

```bash
docker exec -it weather-pipeline-airflow-webserver-1 airflow users create \
    --username airflow \
    --password airflow \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com
```

### 7. Ejecutar el pipeline

Entra a `http://localhost:8080`, activa el DAG `weather_pipeline` y ejecútalo con **Trigger DAG**.

---

## Diferencias clave con un pipeline tradicional ETL

Este proyecto implementa el patrón **ELT** — los datos se cargan primero en S3 y Snowflake en su forma cruda, y las transformaciones ocurren dentro del warehouse. Además introduce conceptos cloud que no están presentes en pipelines locales:

- **Data lake en S3** — almacenamiento de datos crudos particionado por fecha, independiente del warehouse
- **Key pair authentication** — autenticación segura con Snowflake sin exponer contraseñas
- **Storage integration** — conexión segura entre S3 y Snowflake usando roles IAM
- **XCom de Airflow** — mecanismo para pasar datos entre tasks que corren en procesos separados

---

## API utilizada

[Open-Meteo](https://open-meteo.com/) — API de clima open source, gratuita y sin necesidad de API key. Provee datos de clima actual e histórico con cobertura global.