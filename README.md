# LLGate

A minimal Spring Boot gateway for local LLMs on [Ollama](https://ollama.com): list models, run prompts with thinking on/off, context size, and a hard timeout that unloads the model.

It has two APIs:

1. List the models you have installed.
2. Run any of them with three settings: thinking on/off, context size and a hard time limit.

## Run

```bash
mvn spring-boot:run          # or: mvn package && java -jar target/llgate-0.1.0.jar
```

- Port: `9434`. Ollama URL: `http://localhost:11434`. You can change both in `src/main/resources/application.properties`.

## Try it in an API tool

Import `llgate.collection.json` into Bruno, Postman, Insomnia, Hoppscotch or Thunder Client (Postman Collection v2.1 format). It has ready-made requests (thinking off, thinking on, image, image on a text-only model, stream, timeout) and variables `baseUrl`, `model`, `visionModel` and `context`.

## 1. List models: `GET /api/models`

```bash
curl localhost:9434/api/models
```

```json
{ "availableModels": [ { "name": "qwen3:1.7b", "thinkingModel": true, "visionModel": false, "maxContext": 40960 } ] }
```

- `thinkingModel`: `"thinking": true` works for this model.
- `visionModel`: the model reads images itself. If `false`, an image still works: `gemma3:4b` describes it first (set by `llgate.image-model`).
- `maxContext`: the largest `context` you can send.

## 2. Run a model: `POST /api/run`

All fields:

```json
{
  "model": "qwen3:1.7b",
  "prompt": "Explain recursion",
  "image": "<base64>",
  "thinking": false,
  "context": 8192,
  "timeoutSeconds": 30,
  "stream": false
}
```

Only `model` and `prompt` are required.

**Basic**

```bash
curl localhost:9434/api/run -H 'Content-Type: application/json' -d '{
  "model": "qwen3:1.7b",
  "prompt": "Explain recursion in one line",
  "thinking": false,
  "context": 8192,
  "timeoutSeconds": 30
}'
```

**With an image** (works with any model)

```bash
printf '{"model": "qwen3:1.7b", "prompt": "What is in this image?", "image": "%s"}' "$(base64 -i photo.png)" \
  | curl localhost:9434/api/run -H 'Content-Type: application/json' -d @-
```

**Streaming** (`-N` shows each piece as it arrives)

```bash
curl -N localhost:9434/api/run -H 'Content-Type: application/json' -d '{
  "model": "qwen3:1.7b",
  "prompt": "Explain recursion in one line",
  "stream": true
}'
```

| Field            | What it does |
|------------------|--------------|
| `model`          | Required. A name from `/api/models`. |
| `prompt`         | Required. Your question. |
| `image`          | Optional. One image as base64 (a `data:image/...;base64,` prefix is fine). Max 10 MB. Works with any model. |
| `thinking`       | `true` or `false`. Default `false`. |
| `context`        | Context size in tokens (256 up to the model's `maxContext`). Default `8192`. |
| `timeoutSeconds` | Hard time limit (1 to 1800). Default `60`. Covers everything, including the image step. |
| `stream`         | `true` sends the answer piece by piece (Server-Sent Events). Default `false`. |

### Response (200)

```json
{ "model": "qwen3:1.7b", "content": "...", "thinking": null, "ms": 4210 }
```

- `thinking` holds the model's reasoning, or `null` when thinking is off.

### Streaming (`"stream": true`)

```
event: thinking   data: {"text":"Let me look..."}
event: content    data: {"text":"The image is red."}
event: done       data: {"model":"qwen3:1.7b","ms":4120}
```

- `thinking` events appear only when thinking is on.
- Errors before the stream starts come back as normal JSON errors (400, 404, 502, 504).
- Errors during the stream arrive as a last `event: error`, e.g. `{"error":"...","timedOut":true,"modelStopped":true}`.
- Closing the connection early stops the model.

### Time limit (504)

If the model goes over `timeoutSeconds`, LLGate:

1. Closes the connection to Ollama.
2. Unloads the model (same as `ollama stop <model>`).
3. Waits up to 10s for Ollama to confirm the model is gone.

```json
{ "error": "Model 'qwen3:1.7b' went over the 30s time limit and was stopped.", "timedOut": true, "modelStopped": true }
```

- The next call to that model takes a few seconds longer, because it loads again.
- A timeout stops the model for every request using it at that moment.

## Logs

One summary line per request, written when it finishes:

```
00:15:30.793  INFO llgate : [243d81fb] GET  /api/models 200 models=5 59ms
00:15:30.827  INFO llgate : [2e0c113c] POST /api/run    400 error="prompt must not be blank" 27ms
00:15:32.070  INFO llgate : [4690f041] POST /api/run    200 model=qwen3:1.7b thinking=off context=8192 timeout=60s tokens=10 1236ms
00:15:50.095  WARN llgate : [7e533078] POST /api/run    504 model=qwen3:1.7b thinking=on context=8192 timeout=2s TIMED-OUT → model stopped 2072ms
```

| Level | When |
|-------|------|
| ERROR | Ollama down, other 5xx, or a model would not stop after a timeout |
| WARN  | Timeout (model stopped), answer cut off (context too small) |
| INFO  | Normal requests, and 4xx (caller's mistake) |
| DEBUG | Also prompt and answer previews. Off by default. |

- Logs go to the console and `logs/llgate.log` (rotates at 10MB, keeps 7 old files).
- The `[id]` also comes back in the `X-Request-Id` response header.
- To see previews, set `logging.level.com.gurinder.llgate=DEBUG` in `application.properties`.
