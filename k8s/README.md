
| service | Port | External Port |
| ------ | ------ |  ----- |
|zookeeper     |  2181      |   NA |
|Kafka         | 9092       |   NA | 
|cassandra         | 9042       | NA | 
|user_service         | 8001       |    32082  |
|project_service         | 8002       | 32081 | 
|sbdd_service         | 8003       |    32083 |
|Minio         | 9021,9001       |  NA | 
|sbdd_generation_service_api         | 8009       | NA  |
|sbdd_generation_service_worker         | 8003       |  NA  |
|locust         | 8099       |  NA  |




## To apply changes:
```
kubectl apply -k .
```