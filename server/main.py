import asyncio
import json
import mimetypes
import secrets
import time
import uuid
from dataclasses import dataclass
from typing import Any, AsyncGenerator, Dict, Optional

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response, StreamingResponse
from pydantic import BaseModel, Field


MAX_FILE_SIZE_BYTES = 250 * 1024 * 1024  # Hard-coded server limit: 250 MiB
TOKEN_CLEANUP_INTERVAL_SECONDS = 5
DEFAULT_TOKEN_TTL_SECONDS = 10 * 60
MAX_TOKEN_TTL_SECONDS = 60 * 60


@dataclass
class TokenState:
    token: str
    expires_at_epoch_seconds: float
    websocket: Optional[WebSocket]
    websocket_lock: asyncio.Lock
    websocket_receive_lock: asyncio.Lock
    active_download_lock: asyncio.Lock
    last_hello: Optional[Dict[str, Any]]
    close_event: asyncio.Event


class CreateTokenRequest(BaseModel):
    ttl_seconds: int = Field(default=DEFAULT_TOKEN_TTL_SECONDS, ge=1, le=MAX_TOKEN_TTL_SECONDS)
    mime: Optional[str] = None


class CreateTokenResponse(BaseModel):
    token: str
    expires_at_epoch_seconds: float
    download_url: str
    websocket_url: str


class HelloMessage(BaseModel):
    type: str
    filename: str
    size: int
    mime: str


class MetaMessage(BaseModel):
    type: str
    request_id: str
    filename: str
    size: int
    mime: str


class EndMessage(BaseModel):
    type: str
    request_id: str


class ErrorMessage(BaseModel):
    type: str
    request_id: str
    message: str


app = FastAPI(title="WebSocket File Relay", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

token_to_state: Dict[str, TokenState] = {}
token_to_state_lock = asyncio.Lock()


def now_epoch_seconds() -> float:
    return time.time()


def is_expired(token_state: TokenState) -> bool:
    return now_epoch_seconds() >= token_state.expires_at_epoch_seconds


def extension_for_mime(mime: Optional[str]) -> str:
    if not mime:
        return "bin"

    clean_mime = mime.split(";", 1)[0].strip().lower()
    if not clean_mime:
        return "bin"

    if clean_mime == "application/octet-stream":
        return "bin"

    extension = mimetypes.guess_extension(clean_mime)
    if not extension:
        return "bin"

    return extension.lstrip(".")


def base_url_with_forwarded_proto(request: Request) -> str:
    base_url = str(request.base_url)
    if request.headers.get("x-forwarded-proto"):
        return base_url.replace("http", request.headers["x-forwarded-proto"], 1)
    return base_url


async def cleanup_expired_tokens_forever() -> None:
    while True:
        await asyncio.sleep(TOKEN_CLEANUP_INTERVAL_SECONDS)
        async with token_to_state_lock:
            tokens_to_delete = []
            for token, token_state in token_to_state.items():
                if is_expired(token_state):
                    tokens_to_delete.append(token)
            for token in tokens_to_delete:
                token_state = token_to_state.get(token)
                if token_state:
                    token_state.close_event.set()
                if token_state and token_state.websocket is not None:
                    try:
                        await token_state.websocket.close(code=1000)
                    except Exception:
                        pass
                token_to_state.pop(token, None)


@app.on_event("startup")
async def on_startup() -> None:
    asyncio.create_task(cleanup_expired_tokens_forever())


# Explicit OPTIONS handler to avoid 405s in environments where the request isn't
# recognized as a CORS preflight by the middleware (e.g. missing/altered headers).
@app.options("/{full_path:path}")
async def options_preflight(full_path: str) -> Response:
    return Response(status_code=204)


@app.get("/health")
async def health() -> Dict[str, str]:
    return {"status": "ok"}


@app.post("/tokens", response_model=CreateTokenResponse)
async def create_token(request: Request, create_request: CreateTokenRequest) -> CreateTokenResponse:
    token = secrets.token_urlsafe(24)
    expires_at_epoch_seconds = now_epoch_seconds() + float(create_request.ttl_seconds)

    token_state = TokenState(
        token=token,
        expires_at_epoch_seconds=expires_at_epoch_seconds,
        websocket=None,
        websocket_lock=asyncio.Lock(),
        websocket_receive_lock=asyncio.Lock(),
        active_download_lock=asyncio.Lock(),
        last_hello=None,
        close_event=asyncio.Event(),
    )

    async with token_to_state_lock:
        token_to_state[token] = token_state

    base_url = base_url_with_forwarded_proto(request)
    download_extension = extension_for_mime(create_request.mime)
    download_url = f"{base_url}download/{token}.{download_extension}"
    websocket_url = f"{base_url}ws/{token}".replace("http", "ws", 1)

    return CreateTokenResponse(
        token=token,
        expires_at_epoch_seconds=expires_at_epoch_seconds,
        download_url=download_url,
        websocket_url=websocket_url,
    )


async def get_token_state_or_404(token: str) -> TokenState:
    async with token_to_state_lock:
        token_state = token_to_state.get(token)
    if token_state is None:
        raise HTTPException(status_code=404, detail="Token not found")
    if is_expired(token_state):
        raise HTTPException(status_code=404, detail="Token expired")
    return token_state


@app.websocket("/ws/{token}")
async def websocket_sender(websocket: WebSocket, token: str) -> None:
    token_state = await get_token_state_or_404(token)
    await websocket.accept()

    async with token_state.websocket_lock:
        if token_state.websocket is not None:
            await websocket.close(code=1008)
            return
        token_state.websocket = websocket
        token_state.last_hello = None

    try:
        async with token_state.websocket_receive_lock:
            first_message = await websocket.receive_text()

        first_payload = json.loads(first_message)
        if not isinstance(first_payload, dict) or first_payload.get("type") != "hello":
            await websocket.close(code=1003)
            return

        hello_message = HelloMessage(**first_payload)
        if hello_message.size < 0:
            await websocket.close(code=1003)
            return
        if hello_message.size > MAX_FILE_SIZE_BYTES:
            await websocket.send_text(
                json.dumps(
                    {
                        "type": "reject",
                        "reason": f"File too large. Max allowed is {MAX_FILE_SIZE_BYTES} bytes.",
                    }
                )
            )
            await websocket.close(code=1009)
            return

        async with token_state.websocket_lock:
            token_state.last_hello = {
                "filename": hello_message.filename,
                "size": hello_message.size,
                "mime": hello_message.mime,
            }

        await token_state.close_event.wait()
    except WebSocketDisconnect:
        pass
    except Exception:
        try:
            await websocket.close(code=1011)
        except Exception:
            pass
    finally:
        async with token_state.websocket_lock:
            if token_state.websocket is websocket:
                token_state.websocket = None
                token_state.last_hello = None


async def stream_from_websocket_to_http(
    token_state: TokenState,
    request_id: str,
) -> AsyncGenerator[bytes, None]:
    async with token_state.websocket_lock:
        websocket = token_state.websocket
    if websocket is None:
        return

    async with token_state.websocket_lock:
        websocket = token_state.websocket
        if websocket is None:
            return
        await websocket.send_text(json.dumps({"type": "start", "request_id": request_id}))

    meta_payload: Optional[Dict[str, Any]] = None
    while True:
        async with token_state.websocket_lock:
            websocket = token_state.websocket
        if websocket is None:
            raise RuntimeError("Client disconnected")

        async with token_state.websocket_receive_lock:
            incoming = await websocket.receive()

        if "text" in incoming and incoming["text"] is not None:
            parsed = json.loads(incoming["text"])
            if isinstance(parsed, dict) and parsed.get("type") == "meta" and parsed.get("request_id") == request_id:
                meta_payload = parsed
                break
            if isinstance(parsed, dict) and parsed.get("type") == "error" and parsed.get("request_id") == request_id:
                error_message = ErrorMessage(**parsed)
                raise RuntimeError(f"Client error: {error_message.message}")
        if "bytes" in incoming and incoming["bytes"] is not None:
            continue

    meta_message = MetaMessage(**meta_payload)
    if meta_message.size > MAX_FILE_SIZE_BYTES:
        async with token_state.websocket_lock:
            websocket = token_state.websocket
            if websocket is not None:
                await websocket.send_text(
                    json.dumps(
                        {
                            "type": "cancel",
                            "request_id": request_id,
                            "reason": f"File too large. Max allowed is {MAX_FILE_SIZE_BYTES} bytes.",
                        }
                    )
                )
        raise RuntimeError("File too large")

    bytes_sent = 0
    while True:
        async with token_state.websocket_lock:
            websocket = token_state.websocket
        if websocket is None:
            raise RuntimeError("Client disconnected")

        async with token_state.websocket_receive_lock:
            incoming = await websocket.receive()

        if "bytes" in incoming and incoming["bytes"] is not None:
            chunk = incoming["bytes"]
            bytes_sent += len(chunk)
            if bytes_sent > meta_message.size:
                async with token_state.websocket_lock:
                    websocket = token_state.websocket
                    if websocket is not None:
                        await websocket.send_text(
                            json.dumps(
                                {
                                    "type": "cancel",
                                    "request_id": request_id,
                                    "reason": "Sent more bytes than declared size.",
                                }
                            )
                        )
                raise RuntimeError("Protocol violation: too many bytes")
            yield chunk
            continue

        if "text" in incoming and incoming["text"] is not None:
            parsed = json.loads(incoming["text"])
            if isinstance(parsed, dict) and parsed.get("type") == "end" and parsed.get("request_id") == request_id:
                end_message = EndMessage(**parsed)
                if end_message.request_id != request_id:
                    continue
                if bytes_sent != meta_message.size:
                    raise RuntimeError("Incomplete transfer")
                break
            if isinstance(parsed, dict) and parsed.get("type") == "error" and parsed.get("request_id") == request_id:
                error_message = ErrorMessage(**parsed)
                raise RuntimeError(f"Client error: {error_message.message}")

    return


@app.get("/download/{token}.{file_extension}")
async def download(token: str, file_extension: str) -> StreamingResponse:
    token_state = await get_token_state_or_404(token)

    async with token_state.websocket_lock:
        websocket = token_state.websocket
        last_hello = token_state.last_hello

    if websocket is None or last_hello is None:
        raise HTTPException(status_code=409, detail="No client connected for this token")

    if last_hello.get("size", 0) > MAX_FILE_SIZE_BYTES:
        raise HTTPException(status_code=413, detail="File too large")

    if token_state.active_download_lock.locked():
        raise HTTPException(status_code=409, detail="A download is already in progress for this token")

    await token_state.active_download_lock.acquire()
    request_id = str(uuid.uuid4())

    async def streaming_generator() -> AsyncGenerator[bytes, None]:
        try:
            async with token_state.websocket_lock:
                websocket_inner = token_state.websocket
            if websocket_inner is None:
                raise RuntimeError("Client disconnected")

            async for chunk in stream_from_websocket_to_http(token_state, request_id):
                yield chunk
        finally:
            token_state.active_download_lock.release()

    filename = str(last_hello.get("filename", "file"))
    mime = str(last_hello.get("mime", "application/octet-stream"))
    size = int(last_hello.get("size", 0))

    headers = {
        "Content-Disposition": f'attachment; filename="{filename}"',
    }

    return StreamingResponse(
        streaming_generator(),
        media_type=mime,
        headers=headers,
    )
