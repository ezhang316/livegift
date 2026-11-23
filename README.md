# livegift

A backend for live-stream gifting: users top up a coin wallet and send gifts to creators during a stream.

Built with Django + Django REST Framework.

## Running locally

Requires [uv](https://docs.astral.sh/uv/).

```bash
uv sync                               # create .venv and install locked deps
uv run python manage.py migrate
uv run python manage.py runserver
```

## Tests

```bash
uv run pytest
```
