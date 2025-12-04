from fastapi import FastAPI
from routes import register, login

app = FastAPI(title="User Service")

app.include_router(register.router, prefix="/user", tags=["User Registration"])
app.include_router(login.router, prefix="/user", tags=["authentication"])


@app.get("/")
def root():
    return {"message": "User Service is running!"}

@app.get("/health")
def health():
    return {"status": "ok"}