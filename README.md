# numol-microservices


docker compose up --build -d

http://localhost:8089/  --- locust


        ============================= curls ===========================


Register

curl --location 'http://127.0.0.1:8001/user/register' \
--header 'Content-Type: application/json' \
--data-raw '{"name":"akankshu","email":"akankshu@gmail.com", "password":"akankshu1112"}'



Login

curl --location 'http://localhost:8001/user/login' \
--header 'Content-Type: application/json' \
--data-raw '{
  "email": "grewal@example.com",
  "password": "mySecurePassword123"
}'


Otp request

curl --location 'http://localhost:8001/user/request-otp' \
--header 'Content-Type: application/json' \
--data-raw '{
  "email": "akankshu@gmail.com"
}'

8003
Verify OTP

curl --location 'http://localhost:8001/user/verify-otp' \
--header 'Content-Type: application/json' \
--data-raw '{
  "email": "akankshu@gmail.com",
  "otp": "773375" 
}'


Create-project

curl --location 'http://127.0.0.1:8002/project/create-project?owner_id=userABC12345' \
--header 'Content-Type: application/json' \
--data '{
    "name": "testin 1.3",
    "description": "testing 1.3"
}'


Create-experiments

curl --location 'http://127.0.0.1:8002/experiment/92db94be-9ec2-4544-ad1c-ae30d872fd07/create-experiments?owner_id=userABC12345' \
--header 'Content-Type: application/json' \
--data '{
    "name": "Experiment_Alpha 1.11",
    "description": "second test run for the project."
}'



upload-PDB and the saikat’s prediction API requests

curl --location 'http://localhost:8003/sbdd/2a677494-635a-494e-a063-e64f298a87df/sbdd/upload-pdb' \
--header 'accept: application/json' \
--form 'pdb_file=@"/home/akankshunagi/Downloads/parp1.pdb"'



