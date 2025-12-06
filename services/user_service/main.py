from fastapi import FastAPI
from routes import register, login
from fastapi.middleware.cors import CORSMiddleware


app = FastAPI(title="User Service")

# -----------------------------
# 🔥 Add CORS middleware here
# -----------------------------
origins = ["*"]   # Or restrict to frontend IP/domain later

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],  # <-- enables OPTIONS
    allow_headers=["*"],
)

app.include_router(register.router, prefix="/user", tags=["User Registration"])
app.include_router(login.router, prefix="/user", tags=["authentication"])


@app.get("/")
def root():
    return {"message": "User Service is running!"}

@app.get("/health")
def health():
    return {"status": "ok"}