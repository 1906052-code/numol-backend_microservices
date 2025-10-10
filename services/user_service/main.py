from fastapi import FastAPI
from routes import register

app = FastAPI(title="User Service")

app.include_router(register.router, prefix="/user", tags=["User Registration"])

@app.get("/")
def root():
    return {"message": "User Service is running!"}
