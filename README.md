# nyc-taxi-trip-consumer

Microserviço Java 21 que consome o tópico Kafka `taxi-trips`, aplica filtros (data + bounding box NYC) e escreve em uma tabela **Apache Iceberg** particionada por dia em S3 (LocalStack ou AWS).

## 🏗️ Arquitetura
```
Kafka(taxi-trips) → TripFilter → IcebergWriter → s3://.../warehouse/trips/
                                                  particionada por day(pickup_datetime)
```

## 🚀 Rodar isolado
```bash
docker compose up   # sobe Kafka + LocalStack + este service
```

## 🔗 Rodar integrado
Use [nyc-taxi-platform-infra](#).

## ⚙️ Variáveis principais
| Var | Default |
|-----|---------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `S3_ENDPOINT` | `http://localhost:4566` |
| `S3_BUCKET` | `nyc-taxi-datalake` |
| `ICEBERG_WAREHOUSE` | `s3://nyc-taxi-datalake/warehouse` |
| `TRIP_FILTER_DATE_START` | `2009-01-01` |
| `TRIP_FILTER_BBOX` | `-74.05,40.63,-73.75,40.85` |

## 🧪 Testes
```bash
./mvnw test     # usa testcontainers para Kafka + LocalStack
```
