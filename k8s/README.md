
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

## Phase 1 : 
### phase 1 contains deployment of below things.
- Pod Deployments.
- service
- PVC 
- Resource limits.

### Testing by sending requests:
```
curl --location 'http://10.10.110.25:32082/user/register' \
--header 'Content-Type: application/json' \
--data-raw '{"name":"akankshu","email":"akankshu@gmail.com", "password":"akankshu1112"}'

curl --location 'http://10.10.110.25:32082/user/login' \
--header 'Content-Type: application/json' \
--data-raw '{
"email": "akankshu@gmail.com",
"password": "akankshu1112"
}'

curl --location 'http://10.10.110.25:32082/user/request-otp' \
--header 'Content-Type: application/json' \
--data-raw '{
"email": "akankshu@gmail.com"
}'

curl --location 'http://10.10.110.25:32082/user/verify-otp' \
--header 'Content-Type: application/json' \
--data-raw '{
"email": "akankshu@gmail.com",
"otp": "373749"
}'

curl --location 'http://10.10.110.25:32081/project/create-project?owner_id=userABC12345' \
--header 'Content-Type: application/json' \
--data '{
"name": "testin 1.31",
"description": "testing 1.31"
}'

curl --location
'http://10.10.110.25:32081/experiment/75a44a5d-0cab-4434-8427-90e3d4b29ca4/create-experiment
s?owner_id=userABC12345' \
--header 'Content-Type: application/json' \
--data '{
"name": "Experiment_Alpha 1.11",
"description": "second test run for the project."
}'

curl --location
'http://10.10.110.25:32083/sbdd/7a0900d8-546b-475f-86a5-47eeaeadbed9/sbdd/upload-pdb' \
--header 'accept: application/json' \
--form 'pdb_file=@"/home/purval/Downloads/ligand.pdb"'

curl --location 'http://10.10.110.25:32083/train/sbdd/train' \
--form 'sbdd_id="806773d9-c4c6-4f4e-a8a3-073f33db9f82"' \
--form 'receptor_file=@"/home/purval/Downloads/ligand.pdb"' \
--form 'config="{\"receptor\": \"\",\"starting_smile\":
\"c1([*:1])c([*:2])ccc([*:3])c1\",\"num_sub_proc\": 12,\"n_conf\": 3,\"exhaustiveness\":
4,\"save_freq\": 30,\"epochs\": 50,\"box_center\": \"28.994,14.42,25.608\",\"box_size\":
\"18.851,22.482,22.4\",\"seed\": 150,\"name\": \"kafka-capture-monitoiring\",\"device\":
\"auto\"}";type=application/json'

curl --location
'http://10.10.110.25:32083/train/experiment/d9f8bb92-1f52-4db0-86c8-41e50221e4e2/sbddID/806773d9-c4c6-4f4e-a8a3-073f33db9f82/jobs/3fa822dd-c713-49bb-a82c-2f502463d70c/checkpoints'
```

## Phase 2:
### Phase 2 contains Autoscaling

## Phase 3:
### Phase 3 contains Observability.


## ArgoCD Deployment:
1. Login ArgoCD -> **New App**
2. Add below details: <br>
**Application Name**: Name of application <br>
**Project Name**: Select Project <br>
**SYNC Policy**: Manual <br>
**Repository URL**: Project Git URL <br>
**Revision**: Branch Name. e.g. master <br>
**Cluster URL** : Select Cluster <br>
**Namespace**: Enter Namespace <br>

Click on **Create** button. <br>

### Manual Sync Command:
More ArgoCD commands follow this document: <br>
https://git.nuvoai.io/devops/documents/-/blob/main/ArgoCD.md?ref_type=heads

project sync: <br>
```
argocd app sync sbdd-backend
```
Sync with specific Resources:
```
      argocd app sync sbdd-backend \
            --resource "apps:Deployment:project-service" \
            --resource "apps:Deployment:user-service" \
            --resource "apps:Deployment:sbdd-service" \
            --resource "apps:Deployment:sbdd-generation-api" \
            --resource "apps:Deployment:sbdd-generation-worker" \
            --async \
            --prune=false \
            --timeout 300
```

### Get HPA status
```
kubectl get hpa 
```

