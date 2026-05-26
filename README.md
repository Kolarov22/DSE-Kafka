## Repository for DSE project: Apache Kafka

This repo contains the required files for setting up the Kafka cluster, and its requirements for testing integration with Kafka Connect.
Benchmarks could be tested using the provided python script.

Requests for registering connectors:

```bash
curl --request POST \
  --url http://localhost:8083/connectors \
  --header 'Content-Type: application/json' \
  --data '{
  "name": "file-source",
  "config": {
    "connector.class": "FileStreamSource",
    "tasks.max": "1",
    "file": "/input/input.txt",
    "topic": "file-topic",
    "key.ignore": "true",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "true",
    "transforms": "CastJson",
"transforms.CastJson.type": "org.apache.kafka.connect.transforms.HoistField$Value",
"transforms.CastJson.field": "message"
  }
}'
```

```bash
curl --request POST \
  --url http://localhost:8083/connectors \
  --header 'Content-Type: application/json' \
  --data '{
  "name": "mongo-sink",
  "config": {
    "connector.class": "com.mongodb.kafka.connect.MongoSinkConnector",
    "connection.uri": "mongodb://kafka:kafka@mongodb_sink/",
    "tasks.max": "1",
    "topics": "file-topic",
    "key.ignore": "true",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "database": "kafka-sink",
    "collection": "messages"
  }
}'
```
