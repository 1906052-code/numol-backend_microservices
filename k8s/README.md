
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




## To apply changes:
```
kubectl apply -k .
```