
| service | Port | External Port |  Allocated Resource<br> Core/RAM |
| ------ | ------ |  ----- |    ---------   |
|zookeeper     |  2181      |   NA |  1/2Gi   |
|Kafka         | 9092       |   NA |  1/2Gi  |
|cassandra         | 9042       | NA |  NA |
|user_service         | 8001       |    32082  |   4/10Gi    |
|project_service         | 8002       | 32081 |    NA     |
|sbdd_service         | 8003       |    32083 |   NA  |
|Minio         | 9000,9001       |  NA |    NA    |
|sbdd_generation_service_api         | 8009       | NA  |    NA   |
|sbdd_generation_service_worker         | 8003       |  NA  |   NA    |
|locust         | 8089       |  NA  |   NA    |

## File Structure:
```
├── cassandra-4.yaml
├── kafka
│   ├── kafka-3.yaml
│   ├── kustomization.yaml
│   └── pvc-kafka.yaml
├── kustomization.yaml
├── locust
│   ├── kustomization.yaml
│   ├── locust-11.yaml
│   └── locust-configmap-11-1.yaml
├── minio
│   ├── kustomization.yaml
│   ├── minio-5.yaml
│   └── pvc-minio-5-1.yaml
├── namespace-1.yaml
├── project-service-7.yaml
├── sbdd-generation-api-9.yaml
├── sbdd-generation-worker-10.yaml
├── sbdd-service-8.yaml
├── user-service-6.yaml
└── zookeeper
    ├── kustomization.yaml
    ├── pvc-zookeeper.yaml
    └── zookeeper-2.yaml
```


## To apply changes:
```
kubectl apply -k .
```