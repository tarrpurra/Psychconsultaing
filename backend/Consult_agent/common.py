import asyncio
import json
import base64
import logging
import websockets
import traceback
from websockets.exceptions import ConnectionClosed


logging.basicConfig(level=logging.INFO,format='%(asctime)s - %(levelname)s - %(message)s')
logger=logging.getLogger(__name__)

PROJECT_ID = "Dr.Psyc"
LOCATION="us-central1"
MODEL ="gemini-live-2.5-flash-preview"
VOICE_NAME ="en-US-Standard-B"

RECEIVE_SAMPLE_RATE =24000
SEND_SAMPLE_RATE =16000

with open("C:\\Users\\mandg\\OneDrive\\Desktop\\psychoHead\\backend\\Consult_agent\\system_instruction.json") as f:
    SYSTEM_INSTRUCTION = json.load(f)

class BaseWebSocketServer:
    def __init__(self,host='0.0.0.0',port=8000):
        self.host=host
        self.port=port
        self.active_client ={}

    async def start(self):
        logger.info(f"Starting the Websocket Server on {self.host}:{self.port}")
        async with websockets.serve(self.handle_client,self.host,self.port):
            await asyncio.Future()

    
    async def handle_client(self,websocket):
        # Handle a new WebSocket client connection
        client_id=id(websocket)
        logger.info(f"New client connected:{client_id}")

        await websocket.send(json.dumps({type:"ready"}))

        try:
            #start the audio processing for this client
            await self.process_audio(websocket,client_id)
        except ConnectionClosed:
            logger.info(f"Client disconneted: {client_id}")
        except Exception as e:
            logger.error(f"Error in handling the client {client_id}:{e}")
            logger.error(traceback.format_exc())
        finally:
            if client_id in self.active_client:
                del self.active_client[client_id]
            
async def process_audio(self, websocket, client_id):
    """
    Process audio from the client. This is an abstract method that
    subclasses must implement with their specific LLM integration.
    """
    raise NotImplementedError("Subclasses must implement process_audio")
