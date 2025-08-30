import fastapi
fastapi_app = fastapi.FastAPI()

@fastapi_app.get("/")
def read_root():
    return {"Hello": "World"}
'''Will need to add the agents here.'''