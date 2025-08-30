import asyncio
import json
import base64

from google.adk.agents import Agent, LiveRequestQueue
from google.adk.runners import Runner
from google.adk.agents.run_config import RunConfig, StreamingMode
from google.adk.sessions.in_memory_session_service import InMemorySessionService
from google.genai import types
from dotenv import load_dotenv
from .common import(
    BaseWebSocketServer,
    SYSTEM_INSTRUCTION,
    VOICE_NAME,
    MODEL,
    logger,
    SEND_SAMPLE_RATE
)

load_dotenv()


def instruction(data=SYSTEM_INSTRUCTION):
    instruction =(
        f"Try to intiate the conversation with a friendly greeting.By telling what is your role and ask them question like there name and more information\n"
        f"Talk in English and if the user speaks another language, try to respond in that language.\n if not possible, respond in English.\n"
        f"Identity: {data['identity']['name']} - {data['identity']['role']}\n"
        f"Persona: {data['identity']['persona']}\n"
        f"Goals: {', '.join(data['goals'])}\n"
        f"Tone: {data['tone_and_style']['tone']}\n"
        f"Style: {', '.join(data['tone_and_style']['style'])}\n"
        f"Boundaries: {', '.join(data['boundaries'])}\n"
        f"Knowledge Scope: {', '.join([f'{k}: {v}' for k, v in data['knowledge_scope'].items()])}\n"
        f"Example Behaviors: {', '.join([f'{ex['situation']}: {ex['response']}' for ex in data['example_behaviors']])}"
        f"On the basis of the information come to conclusion and provide your response accordingly. or just try to find the core problem like user going through depression or anything else. and after disconnect send a data back in this form mood: that mood and return in json formate \n"
    )
    return instruction
root_agent = Agent(
    name="Consult_agent",
    model=MODEL,
    instruction=instruction(),
    tools=[],  # Add tools if needed, e.g. [google_search]
)


class ADKWebSocketServer(BaseWebSocketServer):
    def __init__(self,host="0.0.0.0",port=8000):
        super().__init__(host,port)

        self.agent = Agent(
            name="Consult_agent",
            model=MODEL,
            instruction=instruction(),
            tools=[],
        )
        self.session_service=InMemorySessionService()
    async def process_audio(self,websocket,client_id):
        self.active_clients[client_id]=websocket

        session = self.session_service.create_session(
            app_id="consult_app",
            user_id=f"user_{client_id}",
            session_id=f"session_{client_id}",
        )
        runner=Runner(
            app_name="consult_app",
            agent=self.agent,
            session_service=self.session_service
        )
        live_request_queue=LiveRequestQueue()

        run_config = RunConfig(
            streaming_mode=StreamingMode.BIDI,
            speech_config=types.SpeechConfig(
                voice_config=types.VoiceConfig(
                    prebuilt_voice_config=types.PrebuiltVoiceConfig(
                        voice_name=VOICE_NAME
                    )
                )
            ),
            response_modalities=["AUDIO"],
            output_audio_transcription=types.AudioTranscriptionConfig(),
            input_audio_transcription=types.AudioTranscriptionConfig(),
        )

        # Queue for audio data from the client
        audio_queue = asyncio.Queue()

        async with asyncio.TaskGroup() as tg:
            # Task to process incoming WebSocket messages
            async def handle_websocket_messages():
                async for message in websocket:
                    try:
                        data = json.loads(message)
                        if data.get("type") == "audio":
                            # Decode base64 audio data
                            audio_bytes = base64.b64decode(data.get("data", ""))
                            # Put audio in queue for processing
                            await audio_queue.put(audio_bytes)
                        elif data.get("type") == "end":
                            # Client is done sending audio for this turn
                            logger.info("Received end signal from client")
                        elif data.get("type") == "text":
                            # Handle text messages (not implemented in this simple version)
                            logger.info(f"Received text: {data.get('data')}")
                    except json.JSONDecodeError:
                        logger.error("Invalid JSON message received")
                    except Exception as e:
                        logger.error(f"Error processing message: {e}")

            # Task to process and send audio to Gemini
            async def process_and_send_audio():
                while True:
                    data = await audio_queue.get()

                    # Send the audio data to Gemini through ADK's LiveRequestQueue
                    live_request_queue.send_realtime(
                        types.Blob(
                            data=data,
                            mime_type=f"audio/pcm;rate={SEND_SAMPLE_RATE}",
                        )
                    )

                    audio_queue.task_done()

            # Task to process and send audio to Gemini
        async def process_and_send_audio():
                while True:
                    data = await audio_queue.get()

                    # Send the audio data to Gemini through ADK's LiveRequestQueue
                    live_request_queue.send_realtime(
                        types.Blob(
                            data=data,
                            mime_type=f"audio/pcm;rate={SEND_SAMPLE_RATE}",
                        )
                    )

                    audio_queue.task_done()

            # Task to receive and process responses
        async def receive_and_process_responses():
                # Track user and model outputs between turn completion events
            input_texts = []
            output_texts = []

                # Flag to track if we've seen an interruption in the current turn
            interrupted = False

                # Process responses from the agent
            async for event in runner.run_live(
                session=session,
                live_request_queue=live_request_queue,
                run_config=run_config,
                ):

                    # Check for turn completion or interruption using string matching
                    # This is a fallback approach until a proper API exists
                event_str = str(event)
                    #print()

                    # Handle audio content
                if event.content and event.content.parts:
                    for part in event.content.parts:
                            # Process audio content
                        if hasattr(part, "inline_data") and part.inline_data:
                            b64_audio = base64.b64encode(part.inline_data.data).decode("utf-8")
                            await websocket.send(json.dumps({"type": "audio", "data": b64_audio}))

                            # Process text content
                        if hasattr(part, "text") and part.text:
                                # Check if this is user or model text based on content role
                            if hasattr(event.content, "role") and event.content.role == "user":
                                    # User text shouldn't be sent to the client
                                input_texts.append(part.text)
                            else:
                                    # From the logs, we can see the duplicated text issue happens because
                                    # we get streaming chunks with "partial=True" followed by a final consolidated
                                    # response with "partial=None" containing the complete text

                                    # Check in the event string for the partial flag
                                    # Only process messages with "partial=True"
                                if "partial=True" in event_str:
                                    await websocket.send(json.dumps({"type": "text", "data": part.text}))
                                    output_texts.append(part.text)
                                    # Skip messages with "partial=None" to avoid duplication



                    # Check for interruption
                if event.interrupted  and not interrupted:
                    logger.info("🤐 INTERRUPTION DETECTED")
                    await websocket.send(json.dumps({
                            "type": "interrupted",
                            "data": "Response interrupted by user input"
                        }))
                    interrupted = True

                    # Check for turn completion
                if event.turn_complete:
                        # Only send turn_complete if there was no interruption
                    if not interrupted:
                        logger.info("✅ Gemini done talking")
                        await websocket.send(json.dumps({"type": "turn_complete"}))

                        # Log collected transcriptions for debugging
                    if input_texts:
                            # Get unique texts to prevent duplication
                        unique_texts = list(dict.fromkeys(input_texts))
                        logger.info(f"Input transcription: {' '.join(unique_texts)}")

                    if output_texts:
                            # Get unique texts to prevent duplication
                        unique_texts = list(dict.fromkeys(output_texts))
                        logger.info(f"Output transcription: {' '.join(unique_texts)}")

                        # Reset for next turn
                    input_texts = []
                    output_texts = []
                    interrupted = False

            # Start all tasks
            tg.create_task(handle_websocket_messages())
            tg.create_task(process_and_send_audio())
            tg.create_task(receive_and_process_responses())


async def main():
    """Main function to start the server"""
    server = ADKWebSocketServer()
    await server.start()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Exiting application via KeyboardInterrupt...")
    except Exception as e:
        logger.error(f"Unhandled exception in main: {e}")
        import traceback
        traceback.print_exc()

