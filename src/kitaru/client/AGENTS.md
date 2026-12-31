# Client SDK rules

- One resource class per API resource under `resources/`, named `<X>sResource`. Register it as a lazy `_Resource` attribute on `KitaruAPIClient` with the same name as its module and import the class under `TYPE_CHECKING`.
- Methods mirror endpoints one to one. When a request DTO exists for the endpoint, the method takes it as a parameter instead of unpacked field arguments and sends `model_dump(mode="json", exclude_unset=True)`, so only fields the caller set reach the wire and partial updates stay partial. Endpoints without a request DTO, such as the form-encoded login, take plain parameters. Validate the response with `<X>Response.model_validate` (or `Page[<X>Response]` for lists).
- Named resources keep `get(uuid.UUID)` 1:1 with the endpoint and expose `resolve()` (and `resolve_version()` on versioned resources) for bounded UUID, exact-name, `PARENT@N`, and `PARENT@latest` lookup through `client/references.py`.
- List methods take the `XListParams` model, defaulting to a fresh instance, and send `model_dump(mode="json", exclude_unset=True)` as query params.
- Each resource also exposes `iter()` alongside `list()`, following `next_cursor` across pages until it is exhausted.
- The SDK reuses `api_models` DTOs and carries no business rules. The server re-validates everything.
- `KitaruAPIClient.request` sends through the client's `TokenAuth` flow, which attaches a bearer token and renews it once after an HTTP 401. Endpoints that carry their own credential, meaning everything on `AuthResource`, pass `authenticate=False` so the auth flow does not recurse into the login call it is making.
- Docstrings document `APIError` under `Raises` and name status codes worth knowing, such as 409 for duplicate names.
- The client package never imports server code.
